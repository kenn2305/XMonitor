# ─── twitter_http.py ─────────────────────────────────────────────────────────
# Raw async HTTP client gọi thẳng Twitter GraphQL API
# Không phụ thuộc vào twikit — dùng auth_token + ct0 cookie trực tiếp

import asyncio
import json
import aiohttp
from typing import List, Optional

# ── Twitter internal Bearer token (public, giống nhau với mọi client)
BEARER = (
    "AAAAAAAAAAAAAAAAAAAAANRILgAAAAAAnNwIzUejRCOuH5E6I8xnZz4puTs="
    "%3Df4LHohefWn3QEitc3uuDEIo52CaEfMSs4X9OqCDMEDFHoMbDy6"
)

# ── GraphQL query IDs (stable, thay đổi rất hiếm)
GQL_USER_BY_SCREENNAME = "G3KGOASz96M-Ypk098xKkw"
GQL_USER_TWEETS        = "H8OOoI-5ZE4NxgRr8lfyWg"

USER_FEATURES = json.dumps({
    "hidden_profile_subscriptions_enabled": True,
    "rweb_tipjar_consumption_enabled": True,
    "responsive_web_graphql_exclude_directive_enabled": True,
    "verified_phone_label_enabled": False,
    "subscriptions_verification_info_is_identity_verified_enabled": True,
    "subscriptions_verification_info_verified_since_enabled": True,
    "highlights_tweets_tab_ui_enabled": True,
    "responsive_web_twitter_article_notes_tab_enabled": True,
    "subscriptions_feature_can_gift_premium": True,
    "creator_subscriptions_tweet_preview_api_enabled": True,
    "responsive_web_graphql_skip_user_profile_image_extensions_enabled": False,
    "responsive_web_graphql_timeline_navigation_enabled": True,
})

TWEET_FEATURES = json.dumps({
    "rweb_tipjar_consumption_enabled": True,
    "responsive_web_graphql_exclude_directive_enabled": True,
    "verified_phone_label_enabled": False,
    "creator_subscriptions_tweet_preview_api_enabled": True,
    "responsive_web_graphql_timeline_navigation_enabled": True,
    "responsive_web_graphql_skip_user_profile_image_extensions_enabled": False,
    "communities_web_enable_tweet_community_results_fetch": True,
    "c9s_tweet_anatomy_moderator_badge_enabled": True,
    "articles_preview_enabled": True,
    "responsive_web_edit_tweet_api_enabled": True,
    "graphql_is_translatable_rweb_tweet_is_translatable_enabled": True,
    "view_counts_everywhere_api_enabled": True,
    "longform_notetweets_consumption_enabled": True,
    "responsive_web_twitter_article_tweet_consumption_enabled": True,
    "tweet_awards_web_tipping_enabled": False,
    "creator_subscriptions_quote_tweet_preview_enabled": False,
    "freedom_of_speech_not_reach_fetch_enabled": True,
    "standardized_nudges_misinfo": True,
    "tweet_with_visibility_results_prefer_gql_limited_actions_policy_enabled": True,
    "rweb_video_timestamps_enabled": True,
    "longform_notetweets_rich_text_read_enabled": True,
    "longform_notetweets_inline_media_enabled": True,
    "responsive_web_enhance_cards_enabled": False,
})


class TwitterClient:
    def __init__(self, auth_token: str, ct0: str):
        self.auth_token = auth_token
        self.ct0        = ct0
        self._session: Optional[aiohttp.ClientSession] = None

    def _headers(self) -> dict:
        return {
            "authorization":               f"Bearer {BEARER}",
            "x-csrf-token":                self.ct0,
            "cookie":                      f"auth_token={self.auth_token}; ct0={self.ct0}",
            "x-twitter-active-user":       "yes",
            "x-twitter-client-language":   "en",
            "content-type":                "application/json",
            "user-agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/125.0.0.0 Safari/537.36"
            ),
        }

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                headers=self._headers(),
                timeout=aiohttp.ClientTimeout(total=20),
            )
        return self._session

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()

    # ── API calls ────────────────────────────────────────────────────────────

    async def get_user_id(self, screen_name: str) -> dict:
        """Trả về dict với id, name, followers_count."""
        session = await self._get_session()
        params  = {
            "variables": json.dumps({
                "screen_name": screen_name,
                "withSafetyModeUserFields": True,
            }),
            "features": USER_FEATURES,
        }
        url = f"https://twitter.com/i/api/graphql/{GQL_USER_BY_SCREENNAME}/UserByScreenName"
        async with session.get(url, params=params) as resp:
            if resp.status == 403:
                raise PermissionError(f"403 Forbidden — cookie hết hạn hoặc sai")
            if resp.status != 200:
                raise Exception(f"HTTP {resp.status}")
            data = await resp.json()

        user = data["data"]["user"]["result"]
        legacy = user.get("legacy", {})
        return {
            "id":              user["rest_id"],
            "name":            legacy.get("name", ""),
            "screen_name":     legacy.get("screen_name", screen_name),
            "followers_count": legacy.get("followers_count", 0),
        }

    async def get_latest_tweets(self, user_id: str, count: int = 20) -> List[dict]:
        """Trả về list tweet dicts. Chỉ lấy tweet có media (ảnh)."""
        session = await self._get_session()
        params  = {
            "variables": json.dumps({
                "userId":                         user_id,
                "count":                          count,
                "includePromotedContent":         True,
                "withQuickPromoteEligibilityTweetFields": True,
                "withVoice":                      True,
                "withV2Timeline":                 True,
            }),
            "features": TWEET_FEATURES,
        }
        url = f"https://twitter.com/i/api/graphql/{GQL_USER_TWEETS}/UserTweets"
        async with session.get(url, params=params) as resp:
            if resp.status == 403:
                raise PermissionError("403 Forbidden — cookie hết hạn hoặc sai")
            if resp.status != 200:
                raise Exception(f"HTTP {resp.status}")
            data = await resp.json()

        return _parse_tweets(data)


# ── Parser ────────────────────────────────────────────────────────────────────

def _parse_tweets(data: dict) -> List[dict]:
    """Flatten timeline entries thành list tweet đơn giản."""
    tweets = []
    try:
        instructions = (
            data["data"]["user"]["result"]
                ["timeline_v2"]["timeline"]["instructions"]
        )
        for instruction in instructions:
            if instruction.get("type") != "TimelineAddEntries":
                continue
            for entry in instruction.get("entries", []):
                content = entry.get("content", {})
                item    = content.get("itemContent", {})
                tweet_result = item.get("tweet_results", {}).get("result", {})
                t = _extract_tweet(tweet_result)
                if t:
                    tweets.append(t)
    except (KeyError, TypeError):
        pass
    return tweets


def _extract_tweet(result: dict) -> Optional[dict]:
    if not result:
        return None
    # Handle retweets / tweets with visibility wrapper
    if result.get("__typename") == "TweetWithVisibilityResults":
        result = result.get("tweet", {})
    if result.get("__typename") not in ("Tweet",):
        # try anyway
        pass

    legacy = result.get("legacy", {})
    if not legacy:
        return None

    tweet_id   = legacy.get("id_str") or result.get("rest_id")
    created_at = legacy.get("created_at", "")
    text       = legacy.get("full_text", "")

    # Extract image URLs
    image_urls = []
    media_list = legacy.get("entities", {}).get("media", [])
    for m in media_list:
        if m.get("type") == "photo":
            url = m.get("media_url_https")
            if url:
                image_urls.append(url + "?format=jpg&name=large")

    return {
        "id":         tweet_id,
        "created_at": created_at,
        "text":       text,
        "images":     image_urls,
    }
