# ─── monitor_v2.py ───────────────────────────────────────────────────────────
# Main entry — twscrape-based monitor, không cần twikit

import asyncio
import sys
import signal
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Set

import twscrape
import aiohttp
import aiofiles

from rich.console import Console
from rich.panel   import Panel
from rich.rule    import Rule
from rich.prompt  import Prompt

# ── force UTF-8
if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')
if hasattr(sys.stderr, 'reconfigure'):
    sys.stderr.reconfigure(encoding='utf-8', errors='replace')

console = Console(highlight=False)

# ── Config
AUTH_TOKEN   = os.getenv("X_AUTH_TOKEN", "")
CT0          = os.getenv("X_CT0", "")
POLL_INTERVAL   = 3       # giây
DOWNLOAD_DIR    = Path("downloads")
MAX_CONCURRENT  = 6
MAX_BACKOFF     = 120

DOWNLOAD_DIR.mkdir(exist_ok=True)

# ── Stats
total_tweets     = 0
total_downloaded = 0
seen_ids: Set[str] = set()
sem = asyncio.Semaphore(MAX_CONCURRENT)


# ─────────────────────────────────────────── downloader ──────────────────────

async def download_image(session: aiohttp.ClientSession, url: str, path: Path, retries=3) -> bool:
    async with sem:
        for attempt in range(1, retries + 1):
            try:
                dl_url = url if "name=" in url else url + "?format=jpg&name=large"
                async with session.get(dl_url) as r:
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
                else:
                    console.log(f"[red]fail[/red] {url}: {e}")
    return False


async def download_tweet_images(images: list, username: str, tweet_id: str):
    if not images:
        return 0, 0
    save_dir = DOWNLOAD_DIR / username
    save_dir.mkdir(parents=True, exist_ok=True)
    timeout = aiohttp.ClientTimeout(total=30)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        tasks = [
            download_image(session, url, save_dir / f"{tweet_id}_{i}.jpg")
            for i, url in enumerate(images)
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)
    ok   = sum(1 for r in results if r is True)
    fail = sum(1 for r in results if r is not True)
    return ok, fail


# ─────────────────────────────────────────── handler ─────────────────────────

async def handle_tweet(tweet, username: str):
    global total_tweets, total_downloaded
    total_tweets += 1

    detected_at  = datetime.now()
    detected_str = detected_at.strftime("%H:%M:%S.%f")[:-3]

    # Latency
    latency_str = "?"
    try:
        tweet_utc = tweet.date.replace(tzinfo=timezone.utc) if tweet.date.tzinfo is None else tweet.date
        delta     = detected_at.astimezone(timezone.utc) - tweet_utc
        secs      = delta.total_seconds()
        latency_str = f"{secs:.1f}s" if secs < 60 else f"{int(secs//60)}m{int(secs%60)}s"
    except Exception:
        pass

    # Images
    images = []
    try:
        for m in (tweet.media or []):
            if hasattr(m, 'url') and m.url:
                images.append(m.url)
            elif hasattr(m, 'previewUrl') and m.previewUrl:
                images.append(m.previewUrl)
    except Exception:
        pass

    tweet_url    = f"https://x.com/{username}/status/{tweet.id}"
    text_preview = (tweet.rawContent or "")[:100].replace("\n", " ")
    img_badge    = f"[magenta]{len(images)} anh[/magenta]" if images else "[dim](no media)[/dim]"
    lat_color    = "green" if latency_str != "?" and "m" not in latency_str and float(latency_str[:-1]) < 10 else "yellow"

    console.print()
    console.rule(f"[bold yellow]>> PING  @{username}[/bold yellow]", style="yellow")
    console.print(
        Panel(
            f"[bold white]Phat hien:[/bold white] [cyan]{detected_str}[/cyan]   "
            f"[bold white]Latency:[/bold white] [{lat_color}]{latency_str}[/]\n"
            f"[bold white]Link:[/bold white]     [link={tweet_url}]{tweet_url}[/link]\n"
            f"[bold white]Content:[/bold white]  [dim]{text_preview}{'...' if len(tweet.rawContent or '') > 100 else ''}[/dim]\n"
            f"[bold white]Media:[/bold white]    {img_badge}",
            title=f"[bold green]>> BAI MOI #{total_tweets}[/bold green]",
            border_style="green",
            padding=(0, 1),
        )
    )

    if images:
        ok, fail = await download_tweet_images(images, username, str(tweet.id))
        total_downloaded += ok
        if fail:
            console.log(f"[yellow]Download fail: {fail}/{len(images)}[/yellow]")


# ─────────────────────────────────────────── monitor loop ────────────────────

async def monitor(api: twscrape.API, user_id: int, username: str):
    console.print(f"\n[bold green]>> Bat dau theo doi @{username} — Ctrl+C de dung[/bold green]\n")
    errors = 0

    # Seed: load tweet hien tai de khong download lai
    try:
        async for t in api.user_tweets(user_id, limit=10):
            seen_ids.add(str(t.id))
        console.log(f"[dim]Seed {len(seen_ids)} tweets cu, chi download tu bay gio tro di[/dim]")
    except Exception as e:
        console.log(f"[yellow]Seed warn: {e}[/yellow]")

    while True:
        try:
            new_tweets = []
            async for tweet in api.user_tweets(user_id, limit=20):
                tid = str(tweet.id)
                if tid not in seen_ids:
                    seen_ids.add(tid)
                    new_tweets.append(tweet)

            for t in reversed(new_tweets):
                await handle_tweet(t, username)

            errors = 0

        except twscrape.TwscrapeException as e:
            errors += 1
            wait = min(2 ** errors, MAX_BACKOFF)
            console.log(f"[yellow]API error [{errors}]: {e} — retry sau {wait}s[/yellow]")
            await asyncio.sleep(wait)
            continue

        except Exception as e:
            errors += 1
            wait = min(2 ** errors, MAX_BACKOFF)
            console.log(f"[red]Error [{errors}]: {type(e).__name__}: {e} — retry sau {wait}s[/red]")
            await asyncio.sleep(wait)
            continue

        await asyncio.sleep(POLL_INTERVAL)


# ─────────────────────────────────────────── main ────────────────────────────

BANNER = r"""
[bold cyan]
  __  ____  __  ___  _  _ ___ _____ ___  ___ 
  \ \/ /  \/  |/ _ \| \| |_ _|_   _/ _ \| _ \\
   >  <| |\/| | (_) | .` || |  | || (_) |   /
  /_/\_\_|  |_|\___/|_|\_|___| |_| \___/|_|_\\
[/bold cyan]
[dim]  X Image Monitor — twscrape powered[/dim]
"""


async def main():
    console.print(BANNER)
    console.print(
        Panel(
            "[bold white]Theo doi anh realtime tu bat ky tai khoan X nao[/bold white]\n"
            "[dim]• Auto download anh moi ngay khi phat hien\n"
            "• Auto recover khi mat mang / rate limit\n"
            "• PING notification voi timestamp ms[/dim]",
            title="[bold cyan]X Monitor v2[/bold cyan]",
            border_style="cyan",
        )
    )

    username = Prompt.ask("\n[bold cyan]Nhap username can theo doi[/bold cyan] [dim](khong can @)[/dim]").strip().lstrip("@")
    if not username:
        console.print("[red]Username trong![/red]")
        return

    # Init twscrape
    console.print("\n[dim]Khoi tao twscrape...[/dim]")
    api = twscrape.API()
    await api.pool.add_account(
        username=os.getenv("X_USERNAME", ""),
        password=os.getenv("X_PASSWORD", ""),
        email=os.getenv("X_EMAIL", ""),
        email_password="",
        cookies=f"auth_token={AUTH_TOKEN}; ct0={CT0}",
    )
    await api.pool.login_all()
    console.log("[green]Session OK[/green]")

    # Resolve user
    console.print(f"[dim]Resolving @{username}...[/dim]")
    user = await api.user_by_login(username)
    if not user:
        console.print(f"[red]Khong tim thay @{username}![/red]")
        return
    console.log(f"[green]Found:[/green] @{user.username} | ID={user.id} | {user.followersCount} followers")

    # Graceful shutdown
    loop = asyncio.get_event_loop()
    def _stop(sig, frame):
        console.print("\n[yellow]Dung...[/yellow]")
        loop.stop()
    signal.signal(signal.SIGINT,  _stop)
    signal.signal(signal.SIGTERM, _stop)

    await monitor(api, user.id, user.username)
    console.print(f"\n[bold cyan]Done. Tweets: {total_tweets} | Anh da tai: {total_downloaded}[/bold cyan]")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        pass
