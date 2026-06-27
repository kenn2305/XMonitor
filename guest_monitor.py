"""Polling monitor for public X timelines using a guest token pool.

Uses profile-sentinel mode by default in 24x7: checks statuses_count via
the profile endpoint (separate quota pool) and only reads the timeline when
the count changes.  Combined with the multi-token pool, this achieves
sub-second polling intervals sustained indefinitely.
"""

import asyncio
import random
import time
from collections import deque
from datetime import datetime, timezone
from typing import Optional, Set

import aiohttp
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from config import (
    AUTO_CLAIM_ENABLED,
    AUTO_OPEN_BROWSER,
    DROP_TARGET_DOMAIN,
    HEARTBEAT_INTERVAL,
    MAX_BACKOFF,
    POLL_INTERVAL,
    POLL_JITTER,
    SENTINEL_INTERVAL_MIN,
    TIMELINE_POLL_COUNT,
)
import auto_claim
import playstake_sync
from downloader import ImageDownloader
from drop_resolver import resolve_qr_link, warm_connections
from guest_client import GuestTwitterClient, RateLimitError, TwitterAPIError
from logger import setup_logger
from telegram_notify import send_telegram

log = setup_logger("monitor")
console = Console()


def _terminal_ping() -> None:
    try:
        import winsound

        winsound.MessageBeep(winsound.MB_ICONEXCLAMATION)
    except (ImportError, RuntimeError):
        print("\a", end="", flush=True)


def _open_in_browser(urls: list[str]) -> None:
    """Mở các link lên trình duyệt mặc định, không chặn vòng lặp async.

    Chạy trong thread riêng vì webbrowser.open có thể khựng vài chục ms khi
    khởi động trình duyệt lần đầu.
    """
    if not AUTO_OPEN_BROWSER or not urls:
        return

    def _worker() -> None:
        import webbrowser

        for url in urls:
            try:
                webbrowser.open(url)
            except Exception as exc:  # noqa: BLE001 - không để lỗi mở tab phá monitor
                log.warning(f"Mở trình duyệt lỗi cho {url}: {exc}")

    try:
        loop = asyncio.get_running_loop()
        loop.run_in_executor(None, _worker)
    except RuntimeError:
        _worker()


# X/Twitter Snowflake epoch (ms). Tweet ID nhúng thời điểm server tạo bài,
# chính xác tới mili-giây — dùng cái này thay cho created_at (chỉ tới giây).
_TWITTER_EPOCH_MS = 1288834974657


def _server_time_from_id(tweet_id: str):
    """Trả về thời điểm server X đăng bài (UTC, ms-precise) từ tweet ID."""
    try:
        ms = (int(tweet_id) >> 22) + _TWITTER_EPOCH_MS
        return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    except (TypeError, ValueError):
        return None


class GuestTwitterMonitor:
    def __init__(
        self,
        target_username: str,
        client: GuestTwitterClient,
        poll_interval: Optional[float] = None,
        poll_jitter: Optional[float] = None,
        quota_aware: bool = False,
        quota_reserve: int = 3,
        profile_sentinel: bool = False,
        background_downloads: bool = True,
        target_rps: float = 0.0,
    ):
        self.username = target_username.lstrip("@")
        self.client = client
        self.downloader = ImageDownloader()
        self._seen_ids: Set[str] = set()
        self._consecutive_errors = 0
        self._target_user_id: Optional[str] = None
        self._running = False
        self._total_tweets = 0
        self._total_downloaded = 0
        self._total_qr_links = 0
        self._seen_qr_values: Set[str] = set()
        self.poll_interval = (
            POLL_INTERVAL if poll_interval is None else poll_interval
        )
        self.poll_jitter = POLL_JITTER if poll_jitter is None else poll_jitter
        self.quota_aware = quota_aware
        self.quota_reserve = max(quota_reserve, 1)
        self.profile_sentinel = profile_sentinel
        self.background_downloads = background_downloads
        self._last_statuses_count: Optional[int] = None
        self._start_time = 0.0
        self._last_heartbeat = 0.0
        self._total_polls = 0
        self._download_tasks: set[asyncio.Task] = set()
        self._sync_task: Optional[asyncio.Task] = None
        self._warm_task: Optional[asyncio.Task] = None
        self._cookie_alert_sent = False
        self._poll_durations = deque(maxlen=100)
        self._last_poll_duration = 0.0
        self._last_poll_kind = "?"
        self._last_next_delay = 0.0
        self._last_detection_latency: Optional[float] = None
        # Sentinel song song
        self.target_rps = target_rps
        self._sentinel_lock: Optional[asyncio.Lock] = None
        self._sentinel_inflight: set[asyncio.Task] = set()
        self._max_inflight = 16

    async def start(self) -> None:
        self._running = True
        self._start_time = time.monotonic()
        self._last_heartbeat = time.monotonic()
        self._sentinel_lock = asyncio.Lock()
        await self._resolve_user()
        await self._seed_initial_tweets()

        # Nền: đồng bộ domain + công thức link từ JS playstake (tự chữa khi đổi),
        # đồng thời pre-warm mirror online để QR tới dựng link tức thì.
        sync_session = await self.downloader._get_session()
        self._sync_task = asyncio.create_task(
            playstake_sync.sync_loop(sync_session)
        )
        # Giữ ấm kết nối bit.ly → resolve QR chỉ tốn 1 RTT (khỏi bắt tay TLS).
        self._warm_task = asyncio.create_task(warm_connections(sync_session))

        # Ping khởi động: xác nhận Telegram sống. Nếu telegram.txt KHÔNG nằm cạnh
        # exe thì send_telegram lặng lẽ bỏ qua → không nhận tin = sai chỗ đặt file.
        startup_task = asyncio.create_task(send_telegram(
            f"▶ XMonitor đã khởi động — theo dõi @{self.username}.\n"
            f"Link drop sẽ được gửi về đây."
        ))
        self._download_tasks.add(startup_task)
        startup_task.add_done_callback(self._download_tasks.discard)

        if self.profile_sentinel and self.target_rps > 0:
            await self._run_concurrent_sentinel()
            return

        while self._running:
            try:
                poll_started = time.monotonic()
                if self.profile_sentinel:
                    self._last_poll_kind = "sentinel"
                    await self._sentinel_poll_once()
                else:
                    self._last_poll_kind = "timeline"
                    await self._poll_once()
                self._last_poll_duration = time.monotonic() - poll_started
                self._poll_durations.append(self._last_poll_duration)
                self._consecutive_errors = 0
                self._total_polls += 1

                # Heartbeat
                await self._maybe_heartbeat()

                # Periodic token refresh
                await self.client.pool.refresh_stale()

                delay = self._next_poll_delay()
                self._last_next_delay = delay
                await self._sleep(delay)

            except RateLimitError as exc:
                wait = exc.wait_seconds()
                pool = self.client.pool.pool_status()
                log.warning(
                    f"Rate limit — pool {pool['alive']}/{pool['total']} alive "
                    f"| chờ {wait}s rồi tiếp"
                )
                await self._sleep(wait)

            except (
                TwitterAPIError,
                aiohttp.ClientError,
                asyncio.TimeoutError,
            ) as exc:
                await self._backoff(exc)
            except Exception as exc:
                await self._backoff(exc)

    async def stop(self) -> None:
        if not self._running:
            return
        self._running = False
        if self._sync_task and not self._sync_task.done():
            self._sync_task.cancel()
        if self._warm_task and not self._warm_task.done():
            self._warm_task.cancel()
        for task in list(self._sentinel_inflight):
            task.cancel()
        self._sentinel_inflight.clear()
        await self._drain_downloads()
        uptime = self._format_uptime()
        await self.downloader.close()
        await self.client.close()
        log.info(
            f"Dừng monitor sau {uptime}. "
            f"Tweet mới: {self._total_tweets} | "
            f"Ảnh đã tải: {self._total_downloaded} | "
            f"Tổng polls: {self._total_polls}"
        )

    async def _alert_cookie_expired(self) -> None:
        """Ping Telegram 1 lần khi nghi cookie X hết hạn (timeline trống dù có
        cookie). Tự gỡ cờ khi đọc lại được timeline để lần sau còn báo tiếp."""
        if self._cookie_alert_sent:
            return
        self._cookie_alert_sent = True
        msg = (
            f"⚠️ XMonitor: COOKIE X CÓ THỂ ĐÃ HẾT HẠN.\n"
            f"Không đọc được timeline @{self.username} — tool sẽ KHÔNG bắt được "
            f"bài/drop cho tới khi cập nhật cookie mới "
            f"(sessions/default_cookies.json: auth_token + ct0)."
        )
        log.warning("Nghi cookie hết hạn — gửi cảnh báo Telegram.")
        task = asyncio.create_task(send_telegram(msg))
        self._download_tasks.add(task)
        task.add_done_callback(self._download_tasks.discard)

    async def _poll_once(self) -> None:
        tweets = await self.client.get_latest_tweets(
            self._target_user_id, count=TIMELINE_POLL_COUNT
        )
        # Có cookie mà timeline trống rỗng → nghi cookie hết hạn → ping bot.
        if not tweets and self.client._account_cookies:
            await self._alert_cookie_expired()
        elif tweets:
            self._cookie_alert_sent = False
        new_tweets = [
            tweet for tweet in tweets if tweet["id"] not in self._seen_ids
        ]
        for tweet in reversed(new_tweets):
            self._seen_ids.add(tweet["id"])
            await self._handle_tweet(tweet)

    async def _sentinel_poll_once(self) -> None:
        """Use the higher-quota profile endpoint as a change detector."""
        user = await self.client.get_user(self.username)
        current_count = int(user.get("statuses_count") or 0)
        if self._last_statuses_count is None:
            self._last_statuses_count = current_count
            return
        if current_count != self._last_statuses_count:
            previous = self._last_statuses_count
            self._last_statuses_count = current_count
            log.info(
                f"Sentinel: statuses_count {previous} → {current_count} | "
                "đọc timeline ngay!"
            )
            await self._poll_once()

    async def _run_concurrent_sentinel(self) -> None:
        """Bắn check song song qua nhiều lane để đạt target_rps.

        Mỗi (1/rps) giây phóng 1 check (không chờ kết quả), round-robin qua các
        lane. Nhiều check bay đồng thời → poll gap ≈ 0, vượt trần tuần tự, mà
        mỗi IP vẫn chỉ ~1 req/giây.
        """
        interval = 1.0 / self.target_rps
        lanes = len(getattr(self.client.pool, "lanes", []) or [1])
        self._last_poll_kind = "sentinel-∥"
        log.info(
            f"Sentinel SONG SONG: mục tiêu {self.target_rps:g} req/s "
            f"(1 check mỗi {interval * 1000:.0f}ms, {lanes} lane "
            f"→ ~{self.target_rps / max(lanes, 1):.1f} req/s mỗi IP)"
        )
        while self._running:
            if len(self._sentinel_inflight) < self._max_inflight:
                task = asyncio.create_task(self._sentinel_check_once())
                self._sentinel_inflight.add(task)
                task.add_done_callback(self._sentinel_inflight.discard)
            await self._maybe_heartbeat()
            await self.client.pool.refresh_stale()
            await self._sleep(interval)

    async def _sentinel_check_once(self) -> None:
        """1 lần check statuses_count; nếu đổi thì đọc timeline đúng 1 lần."""
        poll_started = time.monotonic()
        try:
            user = await self.client.get_user(self.username)
        except (
            RateLimitError,
            TwitterAPIError,
            aiohttp.ClientError,
            asyncio.TimeoutError,
        ):
            return
        except Exception:
            return

        self._last_poll_duration = time.monotonic() - poll_started
        self._poll_durations.append(self._last_poll_duration)
        self._total_polls += 1

        current_count = int(user.get("statuses_count") or 0)
        trigger = False
        async with self._sentinel_lock:
            if self._last_statuses_count is None:
                self._last_statuses_count = current_count
            elif current_count != self._last_statuses_count:
                previous = self._last_statuses_count
                self._last_statuses_count = current_count
                trigger = True
                log.info(
                    f"Sentinel: statuses_count {previous} → {current_count} "
                    "| đọc timeline ngay!"
                )
        if trigger:
            await self._poll_once()

    async def _handle_tweet(self, tweet: dict) -> None:
        self._total_tweets += 1
        detected_at = datetime.now(timezone.utc)
        detected_str = detected_at.astimezone().strftime(
            "%Y-%m-%d %H:%M:%S.%f"
        )[:-3]
        posted_str = tweet.get("created_at") or "?"
        latency_str = "?"
        latency_color = "yellow"

        # Thời điểm server X đăng bài: ưu tiên Snowflake ID (ms-precise),
        # fallback created_at (chỉ tới giây) nếu không parse được ID.
        tweet_time = _server_time_from_id(tweet["id"])
        if tweet_time is None and tweet.get("created_at"):
            try:
                tweet_time = datetime.strptime(
                    tweet["created_at"], "%a %b %d %H:%M:%S +0000 %Y"
                ).replace(tzinfo=timezone.utc)
            except (TypeError, ValueError):
                tweet_time = None

        if tweet_time is not None:
            posted_str = tweet_time.astimezone().strftime(
                "%Y-%m-%d %H:%M:%S.%f"
            )[:-3]
            raw_seconds = (detected_at - tweet_time).total_seconds()
            clock_skew = max(-raw_seconds, 0)
            seconds = max(raw_seconds, 0)
            self._last_detection_latency = seconds
            latency_str = (
                f"{seconds:.2f}s"
                if seconds < 60
                else f"{int(seconds // 60)}m {int(seconds % 60)}s"
            )
            if clock_skew >= 0.1:
                latency_str += f" (đồng hồ lệch {clock_skew:.1f}s)"
            latency_color = "green" if seconds < 20 else "yellow"

        tweet_url = (
            f"https://x.com/{self.username}/status/{tweet['id']}"
        )
        text = tweet.get("text") or ""
        text_preview = text[:100].replace("\n", " ")
        images = tweet.get("images") or []
        media_badge = (
            f"[magenta]{len(images)} ảnh[/magenta]"
            if images
            else "[dim](không có ảnh)[/dim]"
        )

        pool = self.client.pool.pool_status()

        console.print()
        console.rule(
            f"[bold yellow]⚡ PING @{self.username}[/bold yellow]"
        )
        console.print(
            Panel(
                f"[bold white]Tool nhận:[/bold white] [cyan]{detected_str}"
                f"[/cyan]\n"
                f"[bold white]Server đăng (tweet ID, ms):[/bold white] "
                f"[cyan]{posted_str}[/cyan]\n"
                f"[bold white]Latency (server→nhận):[/bold white] "
                f"[{latency_color}]{latency_str}[/]\n"
                f"[bold white]Link:[/bold white] "
                f"[link={tweet_url}]{tweet_url}[/link]\n"
                f"[bold white]Nội dung:[/bold white] [dim]{text_preview}"
                f"{'…' if len(text) > 100 else ''}[/dim]\n"
                f"[bold white]Media:[/bold white] {media_badge}\n"
                f"[bold white]Pool:[/bold white] [green]"
                f"{pool['alive']}[/green]/{pool['total']} token alive",
                title=(
                    f"[bold green]BÀI MỚI #{self._total_tweets}[/bold green]"
                ),
                border_style="green",
            )
        )

        if images:
            if self.background_downloads:
                task = asyncio.create_task(
                    self._download_images(tweet["id"], images)
                )
                self._download_tasks.add(task)
                task.add_done_callback(self._download_tasks.discard)
            else:
                await self._download_images(tweet["id"], images)

    async def _download_images(self, tweet_id: str, images: list[str]) -> None:
        async def on_qr(qr_values: list[str]) -> None:
            await self._handle_qr_values(tweet_id, qr_values)

        success, failed, qr_values = await self.downloader.download_all_with_qr(
            urls=images,
            username=self.username,
            tweet_id=tweet_id,
            on_qr=on_qr,
        )
        self._total_downloaded += success
        if failed:
            log.warning(f"Tải thất bại {failed}/{len(images)} ảnh")
        # Safety net for callers without callback / duplicate-safe.
        await self._handle_qr_values(tweet_id, qr_values)

    async def _handle_qr_values(self, tweet_id: str, qr_values: list[str]) -> None:
        # Dedup theo TỪNG tweet: cùng 1 QR ở bài MỚI vẫn ping lại; chỉ chống
        # trùng trong cùng 1 tweet (on_qr callback + safety-net gọi 2 lần).
        fresh_values = [
            value for value in qr_values
            if value and (tweet_id, value) not in self._seen_qr_values
        ]
        if not fresh_values:
            return
        self._seen_qr_values.update((tweet_id, value) for value in fresh_values)
        self._total_qr_links += len(fresh_values)

        _terminal_ping()
        tweet_url = f"https://x.com/{self.username}/status/{tweet_id}"

        # Tổng thời gian: server X đăng (Snowflake ID, ms) → lúc ping link này.
        server_time = _server_time_from_id(tweet_id)
        total_str = "?"
        if server_time is not None:
            total = max(
                (datetime.now(timezone.utc) - server_time).total_seconds(), 0
            )
            total_str = f"{total:.2f}s"

        session = await self.downloader._get_session()
        rows = []
        ping_targets = []
        tele_lines = []
        for idx, value in enumerate(fresh_values, start=1):
            resolved = await resolve_qr_link(value, session)
            # "Thành công" = dựng được đúng link stake.ceo (DROP_TARGET_DOMAIN).
            is_target = bool(resolved) and DROP_TARGET_DOMAIN in resolved
            if is_target:
                ping_targets.append(resolved)
                tele_lines.append(f"✅ {resolved}")
                rows.append(
                    f"[bold cyan]{idx}.[/bold cyan] "
                    f"[bold green][link={resolved}]{resolved}[/link][/bold green]\n"
                    f"     [dim]↳ từ QR: {value}[/dim]"
                )
            else:
                # Không ghép được stake.ceo → gửi LINK QR GỐC để bạn tự xử lý.
                ping_targets.append(value)
                tele_lines.append(
                    f"⚠️ Chưa dựng được {DROP_TARGET_DOMAIN} — link QR gốc:\n{value}"
                )
                rows.append(
                    f"[bold cyan]{idx}.[/bold cyan] "
                    f"[yellow]⚠️ chưa dựng được {DROP_TARGET_DOMAIN}, link QR gốc:[/yellow]\n"
                    f"     [link={value}]{value}[/link]"
                )
        links = "\n".join(rows)

        # ── Auto-claim: solve captcha + gọi GraphQL claim ngay (không browser).
        claim_results = []
        if AUTO_CLAIM_ENABLED:
            for target_url in ping_targets:
                claim_task = asyncio.create_task(
                    self._auto_claim_one(target_url, tweet_id)
                )
                self._download_tasks.add(claim_task)
                claim_task.add_done_callback(self._download_tasks.discard)
                claim_results.append(claim_task)
        else:
            # Không auto-claim → mở browser như cũ.
            _open_in_browser(ping_targets)

        console.print()
        console.rule(
            f"[bold magenta]🔳 PING LINK → {DROP_TARGET_DOMAIN}[/bold magenta]"
        )
        claim_badge = (
            "[bold yellow]⚡ AUTO-CLAIM ĐANG CHẠY[/bold yellow]"
            if AUTO_CLAIM_ENABLED
            else "[dim](mở browser thủ công)[/dim]"
        )
        console.print(
            Panel(
                f"[bold white]Tweet:[/bold white] "
                f"[link={tweet_url}]{tweet_url}[/link]\n"
                f"[bold white]Link ping:[/bold white]\n{links}\n"
                f"[bold white]⏱ TỔNG (server đăng → ping link):[/bold white] "
                f"[bold green]{total_str}[/bold green]\n"
                f"[bold white]Claim:[/bold white] {claim_badge}",
                title="[bold green]ĐÃ LẤY ĐƯỢC LINK[/bold green]",
                border_style="magenta",
            )
        )
        log.info(
            f"PING link từ tweet {tweet_id}: "
            + " | ".join(ping_targets)
            + f" | TỔNG server→ping: {total_str}"
            + (" | AUTO-CLAIM=ON" if AUTO_CLAIM_ENABLED else "")
        )

        # Gửi Telegram (nền — không chặn ping/console).
        tele_msg = (
            f"🔳 LINK → {DROP_TARGET_DOMAIN}\n"
            + "\n".join(tele_lines)
            + f"\n⏱ TỔNG (server đăng → ping): {total_str}\n{tweet_url}"
        )
        tele_task = asyncio.create_task(send_telegram(tele_msg))
        self._download_tasks.add(tele_task)
        tele_task.add_done_callback(self._download_tasks.discard)

    async def _auto_claim_one(self, drop_url: str, tweet_id: str) -> None:
        """Chạy nền: solve captcha + claim drop, báo kết quả console + Telegram."""
        try:
            result = await auto_claim.claim_drop(drop_url)
        except Exception as exc:
            log.error(f"Auto-claim lỗi ngoại lệ: {exc}")
            result = {"success": False, "error": str(exc), "stage": "exception"}

        tweet_url = f"https://x.com/{self.username}/status/{tweet_id}"
        if result.get("success"):
            amount = result.get("amount", "?")
            currency = result.get("currency", "?")
            claim_time = result.get("time", "?")
            console.print()
            console.rule(
                "[bold green]💰 AUTO-CLAIM THÀNH CÔNG[/bold green]"
            )
            console.print(
                Panel(
                    f"[bold white]Drop:[/bold white] {drop_url}\n"
                    f"[bold white]Nhận:[/bold white] [bold green]{amount} {currency}[/bold green]\n"
                    f"[bold white]Thời gian claim:[/bold white] {claim_time}s\n"
                    f"[bold white]Tweet:[/bold white] [link={tweet_url}]{tweet_url}[/link]",
                    title="[bold green]✅ ĐÃ CLAIM[/bold green]",
                    border_style="green",
                )
            )
            tele = (
                f"💰 AUTO-CLAIM THÀNH CÔNG\n"
                f"Nhận: {amount} {currency}\n"
                f"Thời gian: {claim_time}s\n"
                f"{tweet_url}"
            )
            tele_task = asyncio.create_task(send_telegram(tele))
            self._download_tasks.add(tele_task)
            tele_task.add_done_callback(self._download_tasks.discard)
        else:
            error = result.get("error", "Unknown")
            stage = result.get("stage", "?")
            console.print()
            console.print(
                Panel(
                    f"[bold white]Drop:[/bold white] {drop_url}\n"
                    f"[bold white]Lỗi:[/bold white] [red]{error}[/red]\n"
                    f"[bold white]Giai đoạn:[/bold white] {stage}",
                    title="[bold red]❌ AUTO-CLAIM THẤT BẠI[/bold red]",
                    border_style="red",
                )
            )
            # Fallback: mở browser để claim thủ công.
            _open_in_browser([drop_url])
            log.warning(
                f"Auto-claim thất bại ({stage}: {error}) — đã mở browser fallback"
            )

    async def _drain_downloads(self) -> None:
        if not self._download_tasks:
            return
        try:
            await asyncio.wait_for(
                asyncio.gather(
                    *self._download_tasks,
                    return_exceptions=True,
                ),
                timeout=10,
            )
        except asyncio.TimeoutError:
            for task in self._download_tasks:
                task.cancel()
            await asyncio.gather(
                *self._download_tasks,
                return_exceptions=True,
            )
        finally:
            self._download_tasks.clear()

    async def _resolve_user(self) -> None:
        while self._running:
            try:
                user = await self.client.get_user(self.username)
                self._target_user_id = user["id"]
                self.username = user["screen_name"]
                log.info(
                    f"Resolved @{self.username} → ID={user['id']} "
                    f"({user['followers_count']} followers)"
                )
                return
            except RateLimitError as exc:
                await self._sleep(exc.wait_seconds())
            except Exception as exc:
                await self._backoff(exc)

    async def _seed_initial_tweets(self) -> None:
        try:
            tweets = await self.client.get_latest_tweets(
                self._target_user_id, count=20
            )
            self._seen_ids.update(tweet["id"] for tweet in tweets)
            log.info(
                f"Seed {len(self._seen_ids)} tweet cũ — "
                "chỉ xử lý tweet mới từ bây giờ"
            )
            if tweets:
                log.info(f"Nguồn timeline: {self.client.auth_mode}")
            else:
                log.warning(
                    "Timeline trả về 0 bài. X có thể đang ẩn timeline khỏi "
                    "Guest Token và không có cookie đăng nhập hợp lệ."
                )
                if self.client._account_cookies:
                    await self._alert_cookie_expired()
            if self.profile_sentinel:
                user = await self.client.get_user(self.username)
                self._last_statuses_count = int(
                    user.get("statuses_count") or 0
                )
                log.info(
                    f"Profile sentinel sẵn sàng: "
                    f"statuses_count={self._last_statuses_count}"
                )
        except Exception as exc:
            log.warning(
                f"Seed thất bại ({exc}); "
                "lần poll sau có thể thấy tweet hiện tại"
            )

    async def _backoff(self, exc: Exception) -> None:
        self._consecutive_errors += 1
        wait = min(2 ** self._consecutive_errors, MAX_BACKOFF)
        wait += random.uniform(0, min(2.0, wait / 4))
        log.warning(
            f"[{self._consecutive_errors}] {type(exc).__name__}: {exc} "
            f"— retry sau {wait:.1f}s"
        )
        await self._sleep(wait)

    async def _sleep(self, seconds: float) -> None:
        remaining = max(seconds, 0)
        while self._running and remaining > 0:
            step = min(remaining, 1.0)
            await asyncio.sleep(step)
            remaining -= step

    def _next_poll_delay(self) -> float:
        """Spread remaining requests evenly across the pool."""
        if not self.quota_aware:
            return self.poll_interval + random.uniform(
                0, max(self.poll_jitter, 0)
            )

        # With token pool, distribute across all alive tokens
        pool = self.client.pool.pool_status()
        alive = max(pool["alive"], 1)

        if self.profile_sentinel:
            # Profile endpoint: ~95 req per token per 15min
            total_quota = pool["profile_quota"]
        else:
            total_quota = pool["timeline_quota"]

        if total_quota <= self.quota_reserve * alive:
            # Almost out — find earliest reset across all tokens
            now_ts = int(time.time())
            earliest_reset = now_ts + 900  # worst case 15min
            for t in self.client.pool._tokens:
                r = t.reset_for(
                    "profile" if self.profile_sentinel else "timeline"
                )
                if r and r > now_ts:
                    earliest_reset = min(earliest_reset, r)
            return max(earliest_reset - now_ts + 2, 5.0)

        # Sustainable pace: spread requests evenly
        usable = total_quota - (self.quota_reserve * alive)
        # Estimate time until reset (use average across tokens)
        now_ts = int(time.time())
        seconds_left = 900  # default 15min window
        for t in self.client.pool._tokens:
            r = t.reset_for(
                "profile" if self.profile_sentinel else "timeline"
            )
            if r and r > now_ts:
                seconds_left = min(r - now_ts + 3, seconds_left)
                break

        if usable <= 0:
            delay = float(seconds_left)
        else:
            delay = seconds_left / usable

        minimum_delay = SENTINEL_INTERVAL_MIN if self.profile_sentinel else 2.0
        return max(delay, minimum_delay) + random.uniform(0.05, 0.3)

    async def _maybe_heartbeat(self) -> None:
        if HEARTBEAT_INTERVAL <= 0:
            return
        now = time.monotonic()
        if now - self._last_heartbeat < HEARTBEAT_INTERVAL:
            return
        self._last_heartbeat = now
        self._print_heartbeat()

    def _print_heartbeat(self) -> None:
        uptime = self._format_uptime()
        pool = self.client.pool.pool_status()

        table = Table(
            title="[bold cyan]💓 HEARTBEAT[/bold cyan]",
            show_header=False,
            border_style="dim cyan",
            padding=(0, 1),
        )
        table.add_column("Key", style="bold white", width=20)
        table.add_column("Value", style="cyan")

        table.add_row("Uptime", uptime)
        table.add_row("Tổng polls", str(self._total_polls))
        table.add_row("Tweet phát hiện", str(self._total_tweets))
        table.add_row("Ảnh đã tải", str(self._total_downloaded))
        table.add_row("QR link", str(self._total_qr_links))
        table.add_row(
            "Poll gần nhất",
            f"{self._last_poll_kind} | "
            f"{self._last_poll_duration * 1000:.0f}ms | "
            f"nghỉ tiếp {self._last_next_delay:.2f}s",
        )
        if self._poll_durations:
            avg_ms = (
                sum(self._poll_durations) / len(self._poll_durations) * 1000
            )
            table.add_row("Poll avg(100)", f"{avg_ms:.0f}ms")
        if self._last_detection_latency is not None:
            table.add_row(
                "Latency cuối",
                f"{self._last_detection_latency:.2f}s",
            )
        if pool.get("lanes"):
            table.add_row(
                "Proxy lanes",
                f"[green]{pool.get('lanes_alive', 0)}[/green] sống / "
                f"{pool['lanes']} lane",
            )
        table.add_row(
            "Token pool",
            f"[green]{pool['alive']}[/green] alive / "
            f"[yellow]{pool['exhausted']}[/yellow] exhausted / "
            f"[red]{pool['expired']}[/red] expired "
            f"(tổng {pool['total']})",
        )
        table.add_row(
            "Profile quota",
            f"~{pool['profile_quota']} remaining",
        )
        table.add_row(
            "Timeline quota",
            f"~{pool['timeline_quota']} remaining",
        )
        if self.profile_sentinel and self.target_rps > 0:
            mode = f"Sentinel SONG SONG ~{self.target_rps:g} req/s"
        elif self.profile_sentinel:
            mode = "Sentinel + Pool"
        else:
            mode = f"Poll mỗi {self.poll_interval}s"
        table.add_row("Mode", mode)

        console.print()
        console.print(table)
        console.print()

    def _format_uptime(self) -> str:
        elapsed = time.monotonic() - self._start_time
        hours, rem = divmod(int(elapsed), 3600)
        minutes, secs = divmod(rem, 60)
        if hours > 0:
            return f"{hours}h {minutes}m {secs}s"
        if minutes > 0:
            return f"{minutes}m {secs}s"
        return f"{secs}s"
