# ─── monitor_v3.py ───────────────────────────────────────────────────────────
# Direct API monitor — bypass twscrape queue, dùng đúng Bearer + XClIdGen
# Auth: auth_token cookie + ct0 + XClIdGen x-client-transaction-id
# HTTP: curl_cffi Chrome impersonation

import asyncio
import json
import sys
import signal
from datetime import datetime, timezone
from pathlib import Path
from typing import Set, Optional
import os

# Force curl backend cho twscrape internals
os.environ["TWS_HTTP_BACKEND"] = "curl"

import aiohttp
import aiofiles
from rich.console import Console
from rich.panel   import Panel
from rich.prompt  import Prompt

from twscrape.xclid  import XClIdGen
from twscrape.http   import make_client

# ── Force UTF-8
if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')

console = Console(highlight=False)

# ── Credentials
AUTH_TOKEN = os.getenv("X_AUTH_TOKEN", "")
CT0        = os.getenv("X_CT0", "")
BEARER     = "Bearer AAAAAAAAAAAAAAAAAAAAANRILgAAAAAAnNwIzUejRCOuH5E6I8xnZz4puTs%3D1Zv7ttfk8LF81IUq16cHjhLTvJu4FA33AGWWjCpTnA"

# ── Config
POLL_INTERVAL   = 15     # giây — safe với rate limit Twitter
DOWNLOAD_DIR    = Path("downloads")
MAX_CONCURRENT  = 6
DOWNLOAD_DIR.mkdir(exist_ok=True)

# ── GraphQL
GQL_USER_BY_SCREEN  = "G3KGOASz96M-Ypk098xKkw"
GQL_USER_TWEETS     = "H8OOoI-5ZE4NxgRr8lfyWg"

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

USER_FEATURES = json.dumps({
    "hidden_profile_subscriptions_enabled": True,
    "rweb_tipjar_consumption_enabled": True,
    "responsive_web_graphql_exclude_directive_enabled": True,
    "verified_phone_label_enabled": False,
    "subscriptions_verification_info_is_identity_verified_enabled": True,
    "highlights_tweets_tab_ui_enabled": True,
    "responsive_web_twitter_article_notes_tab_enabled": True,
    "creator_subscriptions_tweet_preview_api_enabled": True,
    "responsive_web_graphql_skip_user_profile_image_extensions_enabled": False,
    "responsive_web_graphql_timeline_navigation_enabled": True,
})

sem = asyncio.Semaphore(MAX_CONCURRENT)


# ─────────────────────────────────────────── API client ──────────────────────

class DirectClient:
    """Gọi thẳng Twitter GraphQL, bypass twscrape queue hoàn toàn."""

    def __init__(self):
        self._xclid: Optional[XClIdGen] = None
        headers = {
            "authorization":             BEARER,
            "x-twitter-active-user":     "yes",
            "x-twitter-client-language": "en",
            "x-csrf-token":              CT0,
            "content-type":              "application/json",
        }
        self._clt = make_client("curl", headers=headers,
                                cookies={"auth_token": AUTH_TOKEN, "ct0": CT0})

    async def _tid(self, method: str, path: str) -> dict:
        if self._xclid is None:
            self._xclid = await XClIdGen.create()
        return {"x-client-transaction-id": self._xclid.calc(method, path)}

    async def get_user_id(self, screen_name: str) -> dict:
        path = f"/i/api/graphql/{GQL_USER_BY_SCREEN}/UserByScreenName"
        url  = f"https://x.com{path}"
        params = {
            "variables": json.dumps({"screen_name": screen_name,
                                     "withSafetyModeUserFields": True}),
            "features": USER_FEATURES,
        }
        hdr = await self._tid("GET", path)
        r   = await self._clt.get(url, params=params, headers=hdr)
        if r.status_code == 429:
            raise Exception("Rate limit (429) — chờ và thử lại")
        if r.status_code != 200:
            raise Exception(f"HTTP {r.status_code}: {r.text[:200]}")
        data   = r.json()
        user   = data["data"]["user"]["result"]
        legacy = user.get("legacy", {})
        return {
            "id":              user["rest_id"],
            "name":            legacy.get("name", ""),
            "screen_name":     legacy.get("screen_name", screen_name),
            "followers_count": legacy.get("followers_count", 0),
        }

    async def get_tweets(self, user_id: str, count: int = 20) -> list:
        path = f"/i/api/graphql/{GQL_USER_TWEETS}/UserTweets"
        url  = f"https://x.com{path}"
        params = {
            "variables": json.dumps({
                "userId": user_id, "count": count,
                "includePromotedContent": True,
                "withQuickPromoteEligibilityTweetFields": True,
                "withVoice": True, "withV2Timeline": True,
            }),
            "features": TWEET_FEATURES,
        }
        hdr = await self._tid("GET", path)
        r   = await self._clt.get(url, params=params, headers=hdr)
        if r.status_code == 429:
            retry = int(r._rep.headers.get("x-rate-limit-reset", 0))
            raise RateLimitError(retry)
        if r.status_code != 200:
            raise Exception(f"HTTP {r.status_code}: {r.text[:200]}")
        return _parse_tweets(r.json())

    async def close(self):
        await self._clt.aclose()


class RateLimitError(Exception):
    def __init__(self, reset_ts: int = 0):
        self.reset_ts = reset_ts
        super().__init__(f"Rate limit, reset at {reset_ts}")


# ─────────────────────────────────────────── parser ──────────────────────────

def _parse_tweets(data: dict) -> list:
    tweets = []
    try:
        instructions = (data["data"]["user"]["result"]
                            ["timeline_v2"]["timeline"]["instructions"])
        for inst in instructions:
            if inst.get("type") != "TimelineAddEntries":
                continue
            for entry in inst.get("entries", []):
                t = _extract(entry.get("content", {})
                                  .get("itemContent", {})
                                  .get("tweet_results", {})
                                  .get("result", {}))
                if t:
                    tweets.append(t)
    except (KeyError, TypeError):
        pass
    return tweets


def _extract(result: dict) -> Optional[dict]:
    if not result:
        return None
    if result.get("__typename") == "TweetWithVisibilityResults":
        result = result.get("tweet", {})
    legacy = result.get("legacy", {})
    if not legacy:
        return None
    images = []
    for m in legacy.get("entities", {}).get("media", []):
        if m.get("type") == "photo":
            url = m.get("media_url_https")
            if url:
                images.append(url + "?format=jpg&name=large")
    return {
        "id":         legacy.get("id_str") or result.get("rest_id"),
        "created_at": legacy.get("created_at", ""),
        "text":       legacy.get("full_text", ""),
        "images":     images,
    }


# ─────────────────────────────────────────── downloader ──────────────────────

async def download_all(images: list, username: str, tweet_id: str) -> tuple:
    if not images:
        return 0, 0
    save_dir = DOWNLOAD_DIR / username
    save_dir.mkdir(parents=True, exist_ok=True)
    timeout = aiohttp.ClientTimeout(total=30)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        tasks = [_dl_one(session, url, save_dir / f"{tweet_id}_{i}.jpg")
                 for i, url in enumerate(images)]
        results = await asyncio.gather(*tasks, return_exceptions=True)
    ok   = sum(1 for r in results if r is True)
    fail = sum(1 for r in results if r is not True)
    return ok, fail


async def _dl_one(session, url: str, path: Path, retries=3) -> bool:
    async with sem:
        for attempt in range(1, retries + 1):
            try:
                async with session.get(url) as r:
                    if r.status != 200:
                        raise Exception(f"HTTP {r.status}")
                    data = await r.read()
                async with aiofiles.open(path, "wb") as f:
                    await f.write(data)
                console.log(f"[green]saved[/green] {path.name} ({len(data)//1024} KB)")
                return True
            except Exception as e:
                if attempt < retries:
                    await asyncio.sleep(2 ** attempt)
    return False


# ─────────────────────────────────────────── monitor ─────────────────────────

async def handle_tweet(tweet: dict, username: str, idx: int):
    detected_at  = datetime.now()
    detected_str = detected_at.strftime("%H:%M:%S.%f")[:-3]

    latency_str  = "?"
    lat_color    = "yellow"
    try:
        tw_time  = datetime.strptime(tweet["created_at"], "%a %b %d %H:%M:%S +0000 %Y").replace(tzinfo=timezone.utc)
        delta    = detected_at.astimezone(timezone.utc) - tw_time
        secs     = delta.total_seconds()
        latency_str = f"{secs:.1f}s" if secs < 60 else f"{int(secs//60)}m{int(secs%60)}s"
        lat_color   = "green" if secs < 20 else "yellow"
    except Exception:
        pass

    tweet_url    = f"https://x.com/{username}/status/{tweet['id']}"
    text_preview = tweet["text"][:100].replace("\n", " ")
    images       = tweet["images"]
    img_badge    = f"[magenta]{len(images)} anh[/magenta]" if images else "[dim](no media)[/dim]"

    console.print()
    console.rule(f"[bold yellow]>> PING  @{username}[/bold yellow]", style="yellow")
    console.print(Panel(
        f"[bold white]Phat hien:[/bold white] [cyan]{detected_str}[/cyan]   "
        f"[bold white]Latency:[/bold white] [{lat_color}]{latency_str}[/]\n"
        f"[bold white]Link:[/bold white]     [link={tweet_url}]{tweet_url}[/link]\n"
        f"[bold white]Content:[/bold white]  [dim]{text_preview}{'...' if len(tweet['text']) > 100 else ''}[/dim]\n"
        f"[bold white]Media:[/bold white]    {img_badge}",
        title=f"[bold green]>> BAI MOI #{idx}[/bold green]",
        border_style="green",
        padding=(0, 1),
    ))

    if images:
        ok, fail = await download_all(images, username, tweet["id"])
        if fail:
            console.log(f"[yellow]Download fail: {fail}/{len(images)}[/yellow]")


async def monitor_loop(client: DirectClient, user_id: str, username: str):
    seen_ids: Set[str] = set()
    errors   = 0
    tweet_count = 0
    console.print(f"\n[bold green]>> Monitoring @{username} — poll moi {POLL_INTERVAL}s[/bold green]\n")

    # Seed
    try:
        tweets = await client.get_tweets(user_id, count=20)
        for t in tweets:
            seen_ids.add(t["id"])
        console.log(f"[dim]Seed {len(seen_ids)} tweets cu[/dim]")
    except Exception as e:
        console.log(f"[yellow]Seed warn: {e}[/yellow]")

    while True:
        try:
            tweets = await client.get_tweets(user_id, count=20)
            new    = [t for t in tweets if t["id"] not in seen_ids]

            for t in reversed(new):
                seen_ids.add(t["id"])
                tweet_count += 1
                await handle_tweet(t, username, tweet_count)

            errors = 0

        except RateLimitError as e:
            import time
            wait = max(e.reset_ts - int(time.time()), 30) if e.reset_ts else 60
            console.log(f"[yellow]Rate limit 429 — chờ {wait}s[/yellow]")
            await asyncio.sleep(wait)
            continue

        except Exception as e:
            errors += 1
            wait = min(2 ** errors, 120)
            console.log(f"[red]Error [{errors}]: {type(e).__name__}: {e} — retry sau {wait}s[/red]")
            await asyncio.sleep(wait)
            continue

        await asyncio.sleep(POLL_INTERVAL)


# ─────────────────────────────────────────── main ────────────────────────────

BANNER = r"""
[bold cyan]
  __  __  __  __  ___  _  _ ___ _____ ___  ___ 
  \ \/ / |  \/  |/ _ \| \| |_ _|_   _/ _ \| _ \
   >  < | |\/| | (_) | .` || |  | || (_) |   /
  /_/\_\ |_|  |_|\___/|_|\_|___| |_| \___/|_|_\
[/bold cyan][dim]  X Image Monitor v3 — Direct API, No Rate-Limit Queue[/dim]
"""


async def main():
    console.print(BANNER)
    console.print(Panel(
        "[bold white]Theo doi anh realtime tu X[/bold white]\n"
        "[dim]• Poll moi 15s (safe voi rate limit Twitter)\n"
        "• PING voi timestamp ms + latency\n"
        "• Auto-download anh, retry neu loi[/dim]",
        title="[bold cyan]X Monitor v3[/bold cyan]",
        border_style="cyan",
    ))

    username = Prompt.ask("\n[bold cyan]Username can theo doi[/bold cyan] [dim](khong can @)[/dim]").strip().lstrip("@")
    if not username:
        console.print("[red]Username trong![/red]")
        return

    client = DirectClient()

    console.print(f"[dim]Resolving @{username}...[/dim]")
    errors = 0
    user   = None
    while user is None:
        try:
            user = await client.get_user_id(username)
        except RateLimitError:
            errors += 1
            wait = min(30 * errors, 120)
            console.log(f"[yellow]Rate limit khi resolve, chờ {wait}s...[/yellow]")
            await asyncio.sleep(wait)
        except Exception as e:
            console.print(f"[red]Loi: {e}[/red]")
            await client.close()
            return

    console.log(f"[green]Found:[/green] @{user['screen_name']} | ID={user['id']} | {user['followers_count']} followers")

    loop = asyncio.get_event_loop()
    def _stop(sig, frame):
        console.print("\n[yellow]Dung...[/yellow]")
        loop.stop()
    signal.signal(signal.SIGINT,  _stop)
    signal.signal(signal.SIGTERM, _stop)

    try:
        await monitor_loop(client, user["id"], user["screen_name"])
    finally:
        await client.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        pass
