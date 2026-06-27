"""Command-line interface for monitoring a public X account."""

import argparse
import asyncio
import signal
import sys

from rich.console import Console
from rich.prompt import Prompt

from config import (
    POLL_INTERVAL,
    SENTINEL_RPS,
    TOKEN_POOL_SIZE,
    TOKENS_PER_PROXY,
    load_proxies,
)
from guest_client import GuestTwitterClient
from guest_monitor import GuestTwitterMonitor

console = Console(highlight=False)


class CLIMonitor(GuestTwitterMonitor):
    """Guest monitor with an audible terminal ping for every new post."""

    async def _handle_tweet(self, tweet: dict) -> None:
        _notify()
        await super()._handle_tweet(tweet)


def _notify() -> None:
    """Play a short notification sound, with a terminal-bell fallback."""
    try:
        import winsound

        winsound.MessageBeep(winsound.MB_ICONASTERISK)
    except (ImportError, RuntimeError):
        print("\a", end="", flush=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="x-monitor",
        description=(
            "Theo dõi tài khoản X công khai và ping khi có bài mới "
            "(best-effort, có đo timing/quota)."
        ),
    )
    parser.add_argument(
        "username",
        nargs="?",
        help="Username X cần theo dõi, có thể nhập có hoặc không có @.",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=None,
        metavar="SECONDS",
        help=(
            f"Khoảng cách polling; mặc định {POLL_INTERVAL:g}s. "
            "Dưới 2s là burst mode và sẽ nhanh chạm rate limit."
        ),
    )
    parser.add_argument(
        "--process-existing",
        action="store_true",
        help="Ping bài mới nhất đang có ở lần đọc đầu tiên.",
    )
    parser.add_argument(
        "--turbo",
        action="store_true",
        help=(
            "Polling gần như liên tục (request xong là gọi lại sau 0.1s). "
            "Chỉ dùng burst ngắn vì sẽ hết quota rất nhanh."
        ),
    )
    parser.add_argument(
        "--24x7",
        dest="always_on",
        action="store_true",
        help=(
            "Chạy 24/7 bền vững với token pool + profile sentinel. "
            "Tự điều chỉnh polling theo quota còn lại."
        ),
    )
    parser.add_argument(
        "--tokens",
        type=int,
        default=None,
        metavar="N",
        help=(
            f"Số guest token trong pool (mặc định {TOKEN_POOL_SIZE}). "
            "Tăng giá trị này không tạo SLA; tool vẫn tự pace theo "
            "rate-limit header thực tế."
        ),
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Ẩn heartbeat, chỉ hiện khi có bài mới.",
    )
    parser.add_argument(
        "--no-proxy",
        action="store_true",
        help=(
            "Bỏ qua proxies.txt, chạy trực tiếp bằng IP máy hiện tại "
            "(mặc định: dùng proxy nếu proxies.txt có nội dung)."
        ),
    )
    parser.add_argument(
        "--rps",
        type=float,
        default=None,
        metavar="N",
        help=(
            "Sentinel SONG SONG: số request/giây mục tiêu khi chạy --24x7 "
            f"có proxy (mặc định {SENTINEL_RPS:g}). 0 = tuần tự. "
            "Vượt trần ~3/s của kiểu tuần tự."
        ),
    )
    return parser.parse_args()


async def async_main(args: argparse.Namespace) -> int:
    username = (args.username or "").strip().lstrip("@")
    if not username:
        username = Prompt.ask("Username X cần theo dõi").strip().lstrip("@")
    if not username:
        console.print("[red]Username không được để trống.[/red]")
        return 2

    speed_modes = sum(
        bool(value)
        for value in (args.turbo, args.always_on, args.interval is not None)
    )
    if speed_modes > 1:
        console.print(
            "[red]Chỉ dùng một trong: --turbo, --24x7 hoặc --interval.[/red]"
        )
        return 2

    selected_interval = 0.1 if args.turbo else args.interval
    if selected_interval is not None:
        if selected_interval < 0.1:
            console.print("[red]--interval phải từ 0.1 giây trở lên.[/red]")
            return 2
        if selected_interval < 2:
            console.print(
                "[bold yellow]TURBO/BURST:[/bold yellow] quota timeline hiện "
                "khoảng 50 request/cửa sổ. Chế độ này ưu tiên độ trễ thấp "
                "nhất và có thể phải chờ lâu khi quota cạn."
            )

    pool_size = args.tokens if args.tokens is not None else TOKEN_POOL_SIZE
    if pool_size < 1:
        console.print("[red]--tokens phải ít nhất 1.[/red]")
        return 2

    # Suppress heartbeat in quiet mode
    if args.quiet:
        from config import HEARTBEAT_INTERVAL
        import config
        config.HEARTBEAT_INTERVAL = 0

    proxies = [] if args.no_proxy else load_proxies()
    if proxies:
        per_proxy = args.tokens if args.tokens is not None else TOKENS_PER_PROXY
        client = GuestTwitterClient(
            proxies=proxies, tokens_per_proxy=per_proxy
        )
        console.print(
            f"[dim]Dùng [cyan]{len(proxies)}[/cyan] proxy × "
            f"[cyan]{per_proxy}[/cyan] token/proxy "
            f"= ~{len(proxies) * per_proxy} token[/dim]"
        )
    else:
        client = GuestTwitterClient(pool_size=pool_size)
        console.print(
            "[dim]Không có proxy — chạy bằng IP máy hiện tại.[/dim]"
        )

    # Sentinel song song chỉ bật khi 24x7 + có proxy.
    if args.always_on and proxies:
        target_rps = args.rps if args.rps is not None else SENTINEL_RPS
    else:
        target_rps = 0.0
    monitor = CLIMonitor(
        username,
        client,
        poll_interval=selected_interval,
        poll_jitter=0 if selected_interval is not None else None,
        quota_aware=args.always_on,
        profile_sentinel=args.always_on,
        target_rps=target_rps,
    )
    stop_requested = asyncio.Event()

    async def stop() -> None:
        if stop_requested.is_set():
            return
        stop_requested.set()
        console.print("\n[yellow]Đang dừng monitor...[/yellow]")
        await monitor.stop()

    loop = asyncio.get_running_loop()

    def request_stop() -> None:
        asyncio.create_task(stop())

    for signal_name in ("SIGINT", "SIGTERM"):
        signal_number = getattr(signal, signal_name, None)
        if signal_number is None:
            continue
        try:
            loop.add_signal_handler(signal_number, request_stop)
        except NotImplementedError:
            signal.signal(signal_number, lambda _sig, _frame: request_stop())

    try:
        console.print(f"[dim]Đang tạo pool {pool_size} Guest Token...[/dim]")
        await client.initialize()

        if args.process_existing:

            async def seed_except_latest() -> None:
                tweets = await client.get_latest_tweets(
                    monitor._target_user_id,
                    count=20,
                )
                monitor._seen_ids.update(
                    tweet["id"] for tweet in tweets[1:]
                )

            monitor._seed_initial_tweets = seed_except_latest

        if args.always_on:
            pool = client.pool.pool_status()
            estimated_interval = 15 * 60 / max(
                pool["profile_quota"], 1
            )
            console.print(
                f"\n[bold green]▶ Theo dõi [cyan]@{username}[/cyan] "
                f"chế độ 24/7[/bold green]"
            )
            console.print(
                f"[dim]• Token pool: {pool['alive']} token alive\n"
                f"• Profile quota tổng: ~{pool['profile_quota']} req/15min\n"
                f"• Poll interval bền vững: ~{estimated_interval:.1f}s\n"
                "• Sentinel chỉ đọc timeline khi statuses_count thay đổi\n"
                "• Không có SLA <1s nếu nguồn X/API chậm hoặc bị rate-limit\n"
                "• Ctrl+C để dừng[/dim]"
            )
        else:
            interval = (
                selected_interval
                if selected_interval is not None
                else POLL_INTERVAL
            )
            console.print(
                f"\n[bold green]▶ Theo dõi [cyan]@{username}[/cyan] "
                f"mỗi {interval:g}s — Ctrl+C để dừng[/bold green]"
            )
        await monitor.start()
        return 0
    except Exception as exc:
        console.print(f"[bold red]Không thể chạy monitor: {exc}[/bold red]")
        return 1
    finally:
        await monitor.stop()
        await client.close()


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    try:
        raise SystemExit(asyncio.run(async_main(parse_args())))
    except KeyboardInterrupt:
        raise SystemExit(130)


if __name__ == "__main__":
    main()
