"""Async guest client for public X profiles and timelines.

The client keeps one reusable HTTP session per "lane" (proxy/IP), rotates
guest tokens round-robin across lanes for phase-staggering, and falls back to a
local account-cookie session for public timelines that X hides from guests.

A lane = one proxy (one outbound IP) with its own session and token sub-pool.
Round-robin across lanes spreads load so each IP stays within its own quota,
and a lane that hits 429 / dies is cooled down while the others keep serving.
"""

import asyncio
import json
import random
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional

import aiohttp

from config import (
    ACCOUNT_COOKIE_PATH,
    GUEST_TOKEN_MAX_AGE,
    HTTP_RETRIES,
    HTTP_TIMEOUT,
    TOKEN_POOL_SIZE,
    TOKEN_REFRESH_INTERVAL,
    X_BEARER_TOKEN,
    X_USER_BY_SCREEN_NAME_OP,
    X_USER_TWEETS_OP,
)
from logger import setup_logger

log = setup_logger("client")

GQL_URL = "https://x.com/i/api/graphql"
GUEST_ACTIVATE_URL = "https://api.x.com/1.1/guest/activate.json"

COMMON_FEATURES = {
    "articles_preview_enabled": False,
    "c9s_tweet_anatomy_moderator_badge_enabled": True,
    "communities_web_enable_tweet_community_results_fetch": True,
    "creator_subscriptions_quote_tweet_preview_enabled": False,
    "creator_subscriptions_tweet_preview_api_enabled": True,
    "freedom_of_speech_not_reach_fetch_enabled": True,
    "graphql_is_translatable_rweb_tweet_is_translatable_enabled": True,
    "longform_notetweets_consumption_enabled": True,
    "longform_notetweets_inline_media_enabled": True,
    "longform_notetweets_rich_text_read_enabled": True,
    "premium_content_api_read_enabled": False,
    "profile_label_improvements_pcf_label_in_post_enabled": False,
    "responsive_web_edit_tweet_api_enabled": True,
    "responsive_web_enhance_cards_enabled": False,
    "responsive_web_graphql_exclude_directive_enabled": True,
    "responsive_web_graphql_skip_user_profile_image_extensions_enabled": False,
    "responsive_web_graphql_timeline_navigation_enabled": True,
    "responsive_web_grok_community_note_auto_translation_is_enabled": False,
    "responsive_web_media_download_video_enabled": False,
    "responsive_web_profile_redirect_enabled": True,
    "responsive_web_twitter_article_tweet_consumption_enabled": True,
    "rweb_tipjar_consumption_enabled": True,
    "rweb_video_timestamps_enabled": True,
    "standardized_nudges_misinfo": True,
    "tweet_awards_web_tipping_enabled": False,
    "tweet_with_visibility_results_prefer_gql_limited_actions_policy_enabled": True,
    "tweet_with_visibility_results_prefer_gql_media_interstitial_enabled": False,
    "tweetypie_unmention_optimization_enabled": True,
    "verified_phone_label_enabled": False,
    "view_counts_everywhere_api_enabled": True,
}

USER_FEATURES = {
    **COMMON_FEATURES,
    "highlights_tweets_tab_ui_enabled": True,
    "hidden_profile_likes_enabled": True,
    "hidden_profile_subscriptions_enabled": True,
    "responsive_web_twitter_article_notes_tab_enabled": False,
    "subscriptions_feature_can_gift_premium": False,
    "subscriptions_verification_info_is_identity_verified_enabled": False,
    "subscriptions_verification_info_verified_since_enabled": True,
}


# ─────────────────────────────────────────────────────────────────────────────
# Exceptions
# ─────────────────────────────────────────────────────────────────────────────

class TwitterAPIError(Exception):
    pass


class RateLimitError(Exception):
    def __init__(self, reset_ts: int = 0, retry_after: int = 0):
        self.reset_ts = reset_ts
        self.retry_after = retry_after
        super().__init__("X guest rate limit reached")

    def wait_seconds(self, fallback: int = 60) -> int:
        if self.retry_after > 0:
            return self.retry_after
        if self.reset_ts > 0:
            return max(self.reset_ts - int(time.time()) + 2, 2)
        return fallback


# ─────────────────────────────────────────────────────────────────────────────
# Single token wrapper
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class GuestToken:
    """One guest token with its own rate-limit state."""

    token: str
    created_at: float = field(default_factory=time.monotonic)

    # Per-endpoint rate limit tracking
    profile_remaining: Optional[int] = None
    profile_reset: Optional[int] = None
    timeline_remaining: Optional[int] = None
    timeline_reset: Optional[int] = None

    # Health
    consecutive_errors: int = 0
    exhausted_until: float = 0.0  # monotonic timestamp

    # Back-reference to the lane (proxy + session) this token belongs to.
    lane: object = field(default=None, repr=False, compare=False)

    @property
    def age(self) -> float:
        return time.monotonic() - self.created_at

    @property
    def is_expired(self) -> bool:
        return self.age >= GUEST_TOKEN_MAX_AGE

    @property
    def is_exhausted(self) -> bool:
        return time.monotonic() < self.exhausted_until

    def mark_exhausted(self, seconds: float) -> None:
        self.exhausted_until = time.monotonic() + seconds

    def update_rate_limit(self, endpoint: str, remaining: Optional[int],
                          reset: Optional[int]) -> None:
        if endpoint == "profile":
            self.profile_remaining = remaining
            self.profile_reset = reset
        else:
            self.timeline_remaining = remaining
            self.timeline_reset = reset

    def quota_for(self, endpoint: str) -> Optional[int]:
        if endpoint == "profile":
            return self.profile_remaining
        return self.timeline_remaining

    def reset_for(self, endpoint: str) -> Optional[int]:
        if endpoint == "profile":
            return self.profile_reset
        return self.timeline_reset


# ─────────────────────────────────────────────────────────────────────────────
# Lane = one proxy (outbound IP) with its own session + token sub-pool
# ─────────────────────────────────────────────────────────────────────────────

class Lane:
    """One outbound IP. Holds its own aiohttp session and guest tokens."""

    def __init__(self, proxy_url: Optional[str], session: aiohttp.ClientSession):
        self.proxy_url = proxy_url  # None = direct (no proxy)
        self.session = session
        self.tokens: List[GuestToken] = []
        self.token_index = 0
        self.cooling_until = 0.0  # monotonic timestamp
        self.consecutive_errors = 0

    @property
    def label(self) -> str:
        if not self.proxy_url:
            return "direct"
        # Hide credentials — show only host:port part after '@'.
        return self.proxy_url.rsplit("@", 1)[-1]

    @property
    def is_cooling(self) -> bool:
        return time.monotonic() < self.cooling_until

    def mark_cooling(self, seconds: float) -> None:
        self.cooling_until = max(
            self.cooling_until, time.monotonic() + max(seconds, 0)
        )


def _default_headers() -> dict:
    return {
        "authorization": f"Bearer {X_BEARER_TOKEN}",
        "content-type": "application/json",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/125.0.0.0 Safari/537.36"
        ),
        "x-twitter-active-user": "yes",
        "x-twitter-client-language": "en",
    }


def _build_session(proxy_url: Optional[str]) -> aiohttp.ClientSession:
    """Create a session. If proxy_url is set, route through it (SOCKS5/HTTP)."""
    if proxy_url:
        from aiohttp_socks import ProxyConnector

        connector = ProxyConnector.from_url(
            proxy_url, limit=16, ttl_dns_cache=300
        )
    else:
        connector = aiohttp.TCPConnector(
            limit=16, ttl_dns_cache=300, enable_cleanup_closed=True
        )
    return aiohttp.ClientSession(
        connector=connector,
        headers=_default_headers(),
        timeout=aiohttp.ClientTimeout(total=HTTP_TIMEOUT),
        trust_env=False,
    )


# ─────────────────────────────────────────────────────────────────────────────
# Token pool (multi-lane)
# ─────────────────────────────────────────────────────────────────────────────

class GuestTokenPool:
    """Manages lanes (proxies) and rotates round-robin across them.

    Round-robin across lanes phase-staggers requests: each tick hits a
    different IP, so the combined poll rate can be high while every single IP
    stays within its own quota. A lane that 429s or dies is cooled down and the
    others keep serving (failover).
    """

    def __init__(
        self,
        tokens_per_lane: int = TOKEN_POOL_SIZE,
        proxies: Optional[List[str]] = None,
    ):
        self.tokens_per_lane = max(tokens_per_lane, 1)
        self.proxies = list(proxies) if proxies else []
        self.lanes: List[Lane] = []
        self._lane_index = 0
        self._lock = asyncio.Lock()
        self._last_refresh = 0.0

    # ── properties ──────────────────────────────────────────────────────────
    @property
    def _tokens(self) -> List[GuestToken]:
        """Flattened view of every token across all lanes."""
        return [t for lane in self.lanes for t in lane.tokens]

    @property
    def size(self) -> int:
        return len(self._tokens)

    @property
    def alive_count(self) -> int:
        return sum(
            1 for t in self._tokens
            if not t.is_expired and not t.is_exhausted
        )

    # ── setup ───────────────────────────────────────────────────────────────
    async def initialize(self, session: Optional[aiohttp.ClientSession] = None) -> None:
        """Build lanes (one per proxy) and fill each with guest tokens."""
        proxy_list = self.proxies or [None]
        for proxy_url in proxy_list:
            self.lanes.append(Lane(proxy_url, _build_session(proxy_url)))

        target = len(self.lanes) * self.tokens_per_lane
        log.info(
            f"Tạo {len(self.lanes)} lane × {self.tokens_per_lane} token "
            f"(mục tiêu {target} token)..."
        )

        results = await asyncio.gather(
            *(self._fill_lane(lane, self.tokens_per_lane) for lane in self.lanes),
            return_exceptions=True,
        )

        created = 0
        for lane, res in zip(self.lanes, results):
            if isinstance(res, int):
                created += res
            else:
                log.warning(f"Lane {lane.label}: lỗi khởi tạo: {res}")

        if created == 0:
            raise TwitterAPIError(
                "Không tạo được token nào trên bất kỳ lane/proxy nào"
            )
        self._log_pool_ready(created)

    def _log_pool_ready(self, created: int) -> None:
        per_lane = " ".join(
            f"[{lane.label}:{len(lane.tokens)}]" for lane in self.lanes
        )
        log.info(
            f"Pool sẵn sàng: {created} token / {len(self.lanes)} lane | "
            f"{per_lane}"
        )

    async def _fill_lane(self, lane: Lane, target: int) -> int:
        created = 0
        for i in range(target):
            try:
                token = await self._activate_one(lane)
                token.lane = lane
                lane.tokens.append(token)
                created += 1
                await asyncio.sleep(random.uniform(0.2, 0.5))
            except RateLimitError:
                log.warning(
                    f"Lane {lane.label}: activate bị rate-limit tại "
                    f"{created}/{target} token — dùng số đã tạo được."
                )
                break
            except Exception as exc:
                lane.consecutive_errors += 1
                log.warning(f"Lane {lane.label}: token {created + 1} lỗi: {exc}")
                # If a fresh lane can't make any token, the proxy is likely
                # dead — stop hammering it.
                if created == 0 and i >= 2:
                    break
        return created

    async def _activate_one(self, lane: Lane) -> GuestToken:
        """Create a single guest token through this lane's session/IP."""
        if lane.session is None or lane.session.closed:
            raise TwitterAPIError("Lane session chưa khởi tạo")

        async with lane.session.post(GUEST_ACTIVATE_URL) as response:
            text = await response.text()
            if response.status == 429:
                raise _rate_limit_from_response(response)
            if response.status != 200:
                raise TwitterAPIError(
                    f"Guest activate HTTP {response.status}: {text[:160]}"
                )
            try:
                token_str = json.loads(text)["guest_token"]
            except (KeyError, json.JSONDecodeError) as exc:
                raise TwitterAPIError(
                    "Guest activate trả về JSON không hợp lệ"
                ) from exc

        return GuestToken(token=str(token_str))

    # ── selection ───────────────────────────────────────────────────────────
    def pick(self, endpoint: str = "profile") -> GuestToken:
        """Round-robin across lanes, then across tokens within a lane."""
        n = len(self.lanes)
        if n == 0:
            raise TwitterAPIError("Token pool rỗng")

        for _ in range(n):
            lane = self.lanes[self._lane_index % n]
            self._lane_index = (self._lane_index + 1) % n
            if lane.is_cooling:
                continue
            token = self._pick_token_in_lane(lane, endpoint)
            if token is not None:
                return token

        raise self._exhausted_error(endpoint)

    def _pick_token_in_lane(
        self, lane: Lane, endpoint: str
    ) -> Optional[GuestToken]:
        n = len(lane.tokens)
        if n == 0:
            return None
        for _ in range(n):
            token = lane.tokens[lane.token_index % n]
            lane.token_index = (lane.token_index + 1) % n
            if token.is_expired or token.is_exhausted:
                continue
            q = token.quota_for(endpoint)
            if q is not None and q <= 0:
                continue
            return token
        return None

    def _exhausted_error(self, endpoint: str) -> RateLimitError:
        """All lanes cooling/exhausted — find the earliest recovery time."""
        now = time.monotonic()
        now_ts = int(time.time())
        candidates: List[float] = []
        for lane in self.lanes:
            if lane.cooling_until > now:
                candidates.append(lane.cooling_until - now)
        for t in self._tokens:
            reset = t.reset_for(endpoint)
            if reset and reset > now_ts:
                candidates.append(float(reset - now_ts + 2))
        wait = max(min(candidates) if candidates else 5.0, 2.0)
        return RateLimitError(
            reset_ts=int(time.time() + wait),
            retry_after=int(wait),
        )

    async def refresh_stale(self) -> None:
        """Replace expired/unhealthy tokens and refill each lane to target."""
        now = time.monotonic()
        if now - self._last_refresh < 30:
            return

        async with self._lock:
            self._last_refresh = now
            replaced = 0
            for lane in self.lanes:
                for i, token in enumerate(lane.tokens):
                    if token.is_expired or token.consecutive_errors >= 5:
                        try:
                            new_token = await self._activate_one(lane)
                            new_token.lane = lane
                            lane.tokens[i] = new_token
                            replaced += 1
                            await asyncio.sleep(random.uniform(0.2, 0.4))
                        except Exception:
                            pass
                while len(lane.tokens) < self.tokens_per_lane:
                    try:
                        new_token = await self._activate_one(lane)
                        new_token.lane = lane
                        lane.tokens.append(new_token)
                        replaced += 1
                        await asyncio.sleep(random.uniform(0.2, 0.4))
                    except Exception:
                        break

            if replaced:
                log.info(
                    f"Pool refresh: thay/thêm {replaced} token | "
                    f"Active: {self.alive_count}/{self.size}"
                )

    def pool_status(self) -> dict:
        """Return a summary of pool health for heartbeat display."""
        alive = exhausted = expired = 0
        total_profile_quota = 0
        total_timeline_quota = 0
        lanes_alive = 0

        for lane in self.lanes:
            lane_has_alive = False
            for t in lane.tokens:
                if t.is_expired:
                    expired += 1
                elif t.is_exhausted:
                    exhausted += 1
                else:
                    alive += 1
                    lane_has_alive = True
                    total_profile_quota += (
                        t.profile_remaining
                        if t.profile_remaining is not None else 95
                    )
                    total_timeline_quota += (
                        t.timeline_remaining
                        if t.timeline_remaining is not None else 50
                    )
            if lane_has_alive and not lane.is_cooling:
                lanes_alive += 1

        return {
            "total": self.size,
            "alive": alive,
            "exhausted": exhausted,
            "expired": expired,
            "profile_quota": total_profile_quota,
            "timeline_quota": total_timeline_quota,
            "lanes": len(self.lanes),
            "lanes_alive": lanes_alive,
        }

    async def close(self) -> None:
        for lane in self.lanes:
            if lane.session and not lane.session.closed:
                await lane.session.close()


# ─────────────────────────────────────────────────────────────────────────────
# Main client (uses pool)
# ─────────────────────────────────────────────────────────────────────────────

class GuestTwitterClient:
    """Public X GraphQL client with automatic guest-token pool rotation."""

    def __init__(
        self,
        pool_size: int = TOKEN_POOL_SIZE,
        proxies: Optional[List[str]] = None,
        tokens_per_proxy: Optional[int] = None,
    ):
        # Direct session, used only for the account-cookie fallback.
        self._session: Optional[aiohttp.ClientSession] = None
        if proxies:
            per_lane = (
                tokens_per_proxy if tokens_per_proxy is not None else pool_size
            )
            self.pool = GuestTokenPool(tokens_per_lane=per_lane, proxies=proxies)
        else:
            self.pool = GuestTokenPool(tokens_per_lane=pool_size, proxies=None)
        self.auth_mode = "guest"
        self._account_cookies = _load_account_cookies(ACCOUNT_COOKIE_PATH)
        self._refresh_task: Optional[asyncio.Task] = None

    async def initialize(self) -> None:
        await self.pool.initialize()
        self._refresh_task = asyncio.create_task(self._auto_refresh_loop())

    async def close(self) -> None:
        if self._refresh_task and not self._refresh_task.done():
            self._refresh_task.cancel()
            try:
                await self._refresh_task
            except asyncio.CancelledError:
                pass
        await self.pool.close()
        if self._session and not self._session.closed:
            await self._session.close()

    async def _get_session(self) -> aiohttp.ClientSession:
        """Direct (no-proxy) session for account-cookie fallback requests."""
        if self._session is None or self._session.closed:
            connector = aiohttp.TCPConnector(
                limit=32,
                ttl_dns_cache=300,
                enable_cleanup_closed=True,
            )
            self._session = aiohttp.ClientSession(
                connector=connector,
                headers=_default_headers(),
                timeout=aiohttp.ClientTimeout(total=HTTP_TIMEOUT),
                trust_env=False,
            )
        return self._session

    async def _auto_refresh_loop(self) -> None:
        """Background task: periodically replace expired tokens."""
        while True:
            await asyncio.sleep(TOKEN_REFRESH_INTERVAL)
            try:
                await self.pool.refresh_stale()
            except Exception as exc:
                log.warning(f"Auto-refresh lỗi: {exc}")

    async def _get_json(
        self,
        operation: str,
        variables: dict,
        features: dict,
        endpoint_type: str = "profile",
        use_account: bool = False,
    ) -> dict:
        params = {
            "variables": json.dumps(variables, separators=(",", ":")),
            "features": json.dumps(features, separators=(",", ":")),
        }

        for attempt in range(HTTP_RETRIES + 1):
            account_request = bool(use_account and self._account_cookies)
            guest_token_obj: Optional[GuestToken] = None
            request_cookies = None

            if account_request:
                session = await self._get_session()
                request_headers = {
                    "x-csrf-token": self._account_cookies["ct0"],
                    "x-twitter-auth-type": "OAuth2Session",
                }
                request_cookies = self._account_cookies
            else:
                guest_token_obj = self.pool.pick(endpoint_type)
                session = guest_token_obj.lane.session
                request_headers = {"x-guest-token": guest_token_obj.token}

            try:
                async with session.get(
                    f"{GQL_URL}/{operation}",
                    params=params,
                    headers=request_headers,
                    cookies=request_cookies,
                ) as response:
                    text = await response.text()
                    remaining = _int_header(
                        response.headers.get("x-rate-limit-remaining")
                    )
                    reset = _int_header(
                        response.headers.get("x-rate-limit-reset")
                    )
                    if guest_token_obj is not None:
                        guest_token_obj.update_rate_limit(
                            endpoint_type, remaining, reset
                        )

                    if response.status == 200:
                        if guest_token_obj is not None:
                            guest_token_obj.consecutive_errors = 0
                            guest_token_obj.lane.consecutive_errors = 0
                        try:
                            payload = json.loads(text)
                        except json.JSONDecodeError as exc:
                            raise TwitterAPIError(
                                "X trả về JSON không hợp lệ"
                            ) from exc
                        if payload.get("errors") and not payload.get("data"):
                            message = payload["errors"][0].get(
                                "message", "GraphQL error"
                            )
                            raise TwitterAPIError(message)
                        return payload

                    if response.status in (401, 403):
                        if guest_token_obj is not None:
                            guest_token_obj.consecutive_errors += 1
                            if attempt < HTTP_RETRIES:
                                guest_token_obj.mark_exhausted(60)
                                continue

                    if response.status == 429:
                        wait = _rate_limit_wait(response)
                        if guest_token_obj is not None:
                            guest_token_obj.mark_exhausted(wait)
                            # 429 is usually per-IP → cool the whole lane so
                            # round-robin fails over to other IPs.
                            guest_token_obj.lane.mark_cooling(wait)
                        if attempt < HTTP_RETRIES:
                            continue
                        raise _rate_limit_from_response(response)

                    if response.status >= 500 and attempt < HTTP_RETRIES:
                        await asyncio.sleep(
                            (2 ** attempt) + random.uniform(0.1, 0.8)
                        )
                        continue

                    raise TwitterAPIError(
                        f"X GraphQL HTTP {response.status}: {text[:200]}"
                    )

            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                # Network/proxy failure — cool this lane, fail over on retry.
                if guest_token_obj is not None:
                    guest_token_obj.lane.consecutive_errors += 1
                    guest_token_obj.lane.mark_cooling(15)
                if attempt < HTTP_RETRIES:
                    continue
                raise TwitterAPIError(f"Lỗi mạng/proxy: {exc}") from exc

        raise TwitterAPIError("X request hết retry")

    async def get_user(self, screen_name: str) -> dict:
        variables = {
            "screen_name": screen_name,
            "withSafetyModeUserFields": True,
        }
        try:
            payload = await self._get_json(
                X_USER_BY_SCREEN_NAME_OP,
                variables,
                USER_FEATURES,
                endpoint_type="profile",
            )
        except RateLimitError:
            if not self._account_cookies:
                raise
            payload = await self._get_json(
                X_USER_BY_SCREEN_NAME_OP,
                variables,
                USER_FEATURES,
                endpoint_type="profile",
                use_account=True,
            )
        try:
            user = payload["data"]["user"]["result"]
        except (KeyError, TypeError) as exc:
            raise TwitterAPIError(
                f"Không tìm thấy @{screen_name}"
            ) from exc

        if user.get("__typename") == "UserUnavailable":
            raise TwitterAPIError(
                f"@{screen_name}: {user.get('reason', 'User unavailable')}"
            )

        legacy = user.get("legacy") or {}
        core = user.get("core") or {}
        return {
            "id": user["rest_id"],
            "name": core.get("name") or legacy.get("name", ""),
            "screen_name": core.get("screen_name")
            or legacy.get("screen_name")
            or screen_name,
            "followers_count": legacy.get("followers_count", 0),
            "statuses_count": legacy.get("statuses_count", 0),
            "protected": (user.get("privacy") or {}).get("protected", False),
        }

    async def get_latest_tweets(
        self, user_id: str, count: int = 20
    ) -> List[dict]:
        variables = {
            "userId": str(user_id),
            "count": max(1, min(count, 40)),
            "includePromotedContent": True,
            "withQuickPromoteEligibilityTweetFields": True,
            "withVoice": True,
            "withV2Timeline": True,
        }

        if self.auth_mode == "account-cookie" and self._account_cookies:
            payload = await self._get_json(
                X_USER_TWEETS_OP,
                variables,
                COMMON_FEATURES,
                endpoint_type="timeline",
                use_account=True,
            )
            return _parse_tweets(payload)

        payload = await self._get_json(
            X_USER_TWEETS_OP,
            variables,
            COMMON_FEATURES,
            endpoint_type="timeline",
        )
        tweets = _parse_tweets(payload)
        self.auth_mode = "guest"

        if not tweets and self._account_cookies:
            payload = await self._get_json(
                X_USER_TWEETS_OP,
                variables,
                COMMON_FEATURES,
                endpoint_type="timeline",
                use_account=True,
            )
            tweets = _parse_tweets(payload)
            if tweets:
                self.auth_mode = "account-cookie"
        return tweets


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _rate_limit_from_response(
    response: aiohttp.ClientResponse,
) -> RateLimitError:
    return RateLimitError(
        reset_ts=_int_header(response.headers.get("x-rate-limit-reset")) or 0,
        retry_after=_int_header(response.headers.get("retry-after")) or 0,
    )


def _rate_limit_wait(response: aiohttp.ClientResponse) -> float:
    """Estimate seconds to wait from a 429 response."""
    retry_after = _int_header(response.headers.get("retry-after"))
    if retry_after and retry_after > 0:
        return float(retry_after)
    reset_ts = _int_header(response.headers.get("x-rate-limit-reset"))
    if reset_ts and reset_ts > 0:
        return max(reset_ts - time.time() + 2, 5.0)
    return 60.0


def _int_header(value: Optional[str]) -> Optional[int]:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _load_account_cookies(path: Path) -> Optional[dict]:
    if not path.exists():
        return None
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(raw, list):
            raw = {
                item.get("name"): item.get("value")
                for item in raw
                if isinstance(item, dict)
            }
        auth_token = raw.get("auth_token")
        ct0 = raw.get("ct0")
        if auth_token and ct0:
            return {"auth_token": auth_token, "ct0": ct0}
    except (OSError, ValueError, AttributeError):
        pass
    return None


def _parse_tweets(data: dict) -> List[dict]:
    """Flatten both current and legacy timeline response layouts."""
    result = (
        ((data.get("data") or {}).get("user") or {}).get("result") or {}
    )
    timeline = result.get("timeline") or result.get("timeline_v2") or {}
    instructions = (timeline.get("timeline") or {}).get("instructions") or []

    tweets: List[dict] = []
    seen: set[str] = set()
    for instruction in instructions:
        for entry in instruction.get("entries") or []:
            for tweet_result in _tweet_results_from_entry(entry):
                tweet = _extract_tweet(tweet_result)
                if tweet and tweet["id"] not in seen:
                    seen.add(tweet["id"])
                    tweets.append(tweet)
    return tweets


def _tweet_results_from_entry(entry: dict) -> List[dict]:
    content = entry.get("content") or {}
    results: List[dict] = []

    item = content.get("itemContent") or {}
    direct = (item.get("tweet_results") or {}).get("result")
    if direct:
        results.append(direct)

    for module_item in content.get("items") or []:
        item_content = (
            (module_item.get("item") or {}).get("itemContent") or {}
        )
        nested = (item_content.get("tweet_results") or {}).get("result")
        if nested:
            results.append(nested)
    return results


def _extract_tweet(result: dict) -> Optional[dict]:
    if not result:
        return None
    if result.get("__typename") == "TweetWithVisibilityResults":
        result = result.get("tweet") or {}

    legacy = result.get("legacy") or {}
    tweet_id = legacy.get("id_str") or result.get("rest_id")
    if not legacy or not tweet_id:
        return None

    note_result = (
        ((result.get("note_tweet") or {}).get("note_tweet_results") or {})
        .get("result")
        or {}
    )
    text = note_result.get("text") or legacy.get("full_text", "")
    media_list = (
        (legacy.get("extended_entities") or {}).get("media")
        or (legacy.get("entities") or {}).get("media")
        or []
    )

    image_urls: List[str] = []
    for media in media_list:
        if media.get("type") != "photo":
            continue
        url = media.get("media_url_https") or media.get("media_url")
        if url:
            image_urls.append(
                f"{url.split('?', 1)[0]}?format=jpg&name=large"
            )

    return {
        "id": str(tweet_id),
        "created_at": legacy.get("created_at", ""),
        "text": text,
        "images": image_urls,
    }
