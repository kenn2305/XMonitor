# ─── monitor.py ──────────────────────────────────────────────────────────────
# Core monitoring loop — theo dõi timeline, phát hiện tweet mới,
# trigger download. Đầy đủ error recovery.

import asyncio
import time
import re
from datetime import datetime, timezone
from typing import Optional, Set

import twikit
import twikit.errors

from rich.console import Console
from rich.panel   import Panel
from rich.rule    import Rule
from rich.text    import Text

from config import (
    POLL_INTERVAL,
    MAX_BACKOFF,
    CRITICAL_ERROR_THRESHOLD,
)
from downloader import ImageDownloader, extract_image_urls
from session_manager import SessionManager
from logger import setup_logger

log     = setup_logger("monitor")
console = Console()


class TwitterMonitor:
    """
    Theo dõi 1 tài khoản Twitter theo polling.
    Tự động recover khi gặp lỗi mạng, auth, rate-limit.
    """

    def __init__(self, target_username: str, session: SessionManager):
        self.username:   str            = target_username.lstrip("@")
        self.session:    SessionManager = session
        self.downloader: ImageDownloader = ImageDownloader()

        # State
        self._seen_ids:          Set[str]       = set()
        self._consecutive_errors: int           = 0
        self._target_user_id:    Optional[str]  = None
        self._running:           bool           = False

        # Stats
        self._total_tweets:    int = 0
        self._total_downloaded: int = 0

    # ─────────────────────────────────────────────────────── public ──────────

    async def start(self):
        """Bắt đầu vòng lặp monitoring. Block mãi cho đến khi stop()."""
        self._running = True
        log.info(f"Bắt đầu theo dõi [@{self.username}]")

        # Resolve user ID một lần
        await self._resolve_user()

        # Seed lần đầu: lấy tweet hiện tại để không download lại đống cũ
        await self._seed_initial_tweets()

        while self._running:
            try:
                await self._poll_once()
                self._consecutive_errors = 0              # reset khi thành công
                await asyncio.sleep(POLL_INTERVAL)

            except twikit.errors.Unauthorized as e:
                log.error(f"Auth thất bại: {e} — đang refresh session...")
                await self._handle_auth_error()

            except twikit.errors.TooManyRequests as e:
                wait = _parse_retry_after(e) or 60
                log.warning(f"Rate limited — chờ {wait}s")
                await asyncio.sleep(wait)

            except (twikit.errors.TwitterException, Exception) as e:
                self._consecutive_errors += 1
                wait = min(2 ** self._consecutive_errors, MAX_BACKOFF)
                log.warning(
                    f"[{self._consecutive_errors}] Lỗi: {type(e).__name__}: {e} "
                    f"— retry sau {wait}s"
                )

                # Quá nhiều lỗi liên tiếp → thử refresh session
                if self._consecutive_errors >= CRITICAL_ERROR_THRESHOLD:
                    log.error("Quá nhiều lỗi, thử refresh session...")
                    await self._handle_auth_error()

                await asyncio.sleep(wait)

    async def stop(self):
        self._running = False
        await self.downloader.close()
        log.info(
            f"Dừng monitor. "
            f"Tổng tweet: {self._total_tweets} | "
            f"Ảnh đã tải: {self._total_downloaded}"
        )

    # ─────────────────────────────────────────────────────── core loop ───────

    async def _poll_once(self):
        """Lấy tweet mới nhất, so sánh, download nếu có ảnh."""
        client = await self.session.get_client()
        tweets = await client.get_user_tweets(
            user_id=self._target_user_id,
            tweet_type="Tweets",
            count=20,               # lấy 20 để không miss nếu post nhiều liên tục
        )

        if not tweets:
            return

        new_tweets = [t for t in tweets if t.id not in self._seen_ids]

        for tweet in reversed(new_tweets):   # xử lý theo thứ tự thời gian
            self._seen_ids.add(tweet.id)
            await self._handle_tweet(tweet)

    async def _handle_tweet(self, tweet):
        """Xử lý 1 tweet: hiện PING + thông tin, download ảnh nếu có."""
        self._total_tweets += 1

        # ── Thời điểm phát hiện (local)
        detected_at = datetime.now()
        detected_str = detected_at.strftime("%H:%M:%S.%f")[:-3]  # HH:MM:SS.mmm

        # ── Tính latency: thời gian từ lúc tweet đăng → lúc mình phát hiện
        latency_str = "?"
        try:
            created_at_raw = getattr(tweet, "created_at", None)
            if created_at_raw:
                # twikit trả về string dạng: 'Mon Jun 23 12:00:00 +0000 2025'
                tweet_time = datetime.strptime(
                    created_at_raw, "%a %b %d %H:%M:%S +0000 %Y"
                ).replace(tzinfo=timezone.utc)
                delta = detected_at.astimezone(timezone.utc) - tweet_time
                secs  = delta.total_seconds()
                if secs < 60:
                    latency_str = f"{secs:.1f}s"
                else:
                    latency_str = f"{int(secs//60)}m {int(secs%60)}s"
        except Exception:
            pass

        tweet_url    = f"https://x.com/{self.username}/status/{tweet.id}"
        text_preview = (tweet.text or "")[:100].replace("\n", " ")
        image_urls   = extract_image_urls(tweet)
        img_badge    = f"  📷 {len(image_urls)} ảnh" if image_urls else "  (no media)"

        # ── PING panel nổi bật
        console.print()
        console.rule(f"[bold yellow]⚡ PING  @{self.username}[/bold yellow]", style="yellow")
        console.print(
            Panel(
                f"[bold white]🕐 Phát hiện:[/bold white] [cyan]{detected_str}[/cyan]   "
                f"[bold white]⏱ Latency:[/bold white] [{'green' if latency_str != '?' and float(latency_str.replace('s','').split('m')[-1].strip() if 'm' in latency_str else latency_str[:-1]) < 10 else 'yellow'}]{latency_str}[/]"
                f"\n[bold white]🔗 Link:[/bold white]    [link={tweet_url}]{tweet_url}[/link]"
                f"\n[bold white]📝 Nội dung:[/bold white] [dim]{text_preview}{'…' if len(tweet.text or '') > 100 else ''}[/dim]"
                f"\n[bold white]🖼  Media:[/bold white]  [magenta]{img_badge}[/magenta]",
                title=f"[bold green]✅ BÀI MỚI #{self._total_tweets}[/bold green]",
                border_style="green",
                padding=(0, 1),
            )
        )

        # ── Download ảnh
        if image_urls:
            log.info(f"Đang tải {len(image_urls)} ảnh...")
            success, failed = await self.downloader.download_all(
                urls=image_urls,
                username=self.username,
                tweet_id=tweet.id,
            )
            self._total_downloaded += success
            if failed:
                log.warning(f"Tải thất bại: {failed}/{len(image_urls)} ảnh")
            else:
                log.info(f"[green]✓ Đã lưu {success} ảnh[/green]")
        else:
            log.debug("Không có ảnh trong bài này")

    # ─────────────────────────────────────────────────────── helpers ─────────

    async def _resolve_user(self):
        """Lấy user_id từ username — cần cho get_user_tweets()."""
        while True:
            try:
                client = await self.session.get_client()
                user   = await client.get_user_by_screen_name(self.username)
                self._target_user_id = user.id
                log.info(
                    f"Resolved: @{self.username} → ID=[bold]{user.id}[/bold] "
                    f"({getattr(user, 'followers_count', '?')} followers)"
                )
                return
            except twikit.errors.UserNotFound:
                log.error(f"Không tìm thấy tài khoản @{self.username}")
                raise
            except twikit.errors.Unauthorized:
                await self._handle_auth_error()
            except Exception as e:
                log.error(f"resolve_user error: {e}, retry sau 5s...")
                await asyncio.sleep(5)

    async def _seed_initial_tweets(self):
        """
        Lần đầu chạy: load tweet hiện tại vào _seen_ids
        để không download lại toàn bộ lịch sử.
        """
        try:
            client = await self.session.get_client()
            tweets = await client.get_user_tweets(
                user_id=self._target_user_id,
                tweet_type="Tweets",
                count=20,
            )
            for t in (tweets or []):
                self._seen_ids.add(t.id)
            log.info(
                f"Seed {len(self._seen_ids)} tweet cũ — "
                f"chỉ download từ tweet MỚI trở đi"
            )
        except Exception as e:
            log.warning(f"Seed thất bại ({e}), sẽ bỏ qua")

    async def _handle_auth_error(self):
        """Refresh session, reset consecutive error counter."""
        try:
            await self.session.refresh()
            self._consecutive_errors = 0
        except Exception as e:
            log.error(f"Refresh session thất bại: {e} — chờ 30s rồi thử lại")
            await asyncio.sleep(30)


# ─── helper ──────────────────────────────────────────────────────────────────

def _parse_retry_after(exc) -> Optional[int]:
    """Đọc giá trị Retry-After từ exception nếu có."""
    try:
        msg = str(exc)
        if "retry after" in msg.lower():
            import re
            m = re.search(r"\d+", msg)
            if m:
                return int(m.group())
    except Exception:
        pass
    return None
