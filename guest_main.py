"""Interactive entry point for the account-free X monitor."""

import asyncio
import signal
import sys

from rich.console import Console
from rich.panel import Panel
from rich.prompt import Prompt

from config import TOKEN_POOL_SIZE, TOKENS_PER_PROXY, load_proxies
from guest_client import GuestTwitterClient
from guest_monitor import GuestTwitterMonitor

console = Console(highlight=False)

BANNER = r"""
[bold cyan]
  __  __  __  __  ___  _  _ ___ _____ ___  ___
  \ \/ / |  \/  |/ _ \| \| |_ _|_   _/ _ \| _ \
   >  <  | |\/| | (_) | .` || |  | || (_) |   /
  /_/\_\ |_|  |_|\___/|_|\_|___| |_| \___/|_|_\
[/bold cyan]
[dim]  X Image Monitor — Guest Token Pool, không cần tài khoản[/dim]
"""


async def main() -> None:
    console.print(BANNER)
    console.print(
        Panel(
            "[bold white]Theo dõi ảnh realtime từ tài khoản X công khai"
            "[/bold white]\n"
            f"[dim]• Pool {TOKEN_POOL_SIZE} Guest Token "
            "— nhân quota lên gấp nhiều lần\n"
            "• Chờ đúng rate-limit reset, retry có backoff + jitter\n"
            "• Không cần tài khoản, mật khẩu hoặc cookie[/dim]",
            title="[bold cyan]X Monitor Pool[/bold cyan]",
            border_style="cyan",
        )
    )

    username = (
        Prompt.ask(
            "\n[bold cyan]Nhập username cần theo dõi[/bold cyan] "
            "[dim](không cần @)[/dim]"
        )
        .strip()
        .lstrip("@")
    )
    if not username:
        console.print("[red]Username không được để trống.[/red]")
        return

    proxies = load_proxies()
    if proxies:
        client = GuestTwitterClient(
            proxies=proxies, tokens_per_proxy=TOKENS_PER_PROXY
        )
        startup_msg = (
            f"\n[dim]Đang tạo {len(proxies)} lane × {TOKENS_PER_PROXY} "
            f"token...[/dim]"
        )
    else:
        client = GuestTwitterClient()
        startup_msg = (
            f"\n[dim]Đang tạo pool {TOKEN_POOL_SIZE} Guest Token...[/dim]"
        )
    monitor = GuestTwitterMonitor(username, client)
    try:
        console.print(startup_msg)
        await client.initialize()
    except Exception as exc:
        await client.close()
        console.print(
            f"[bold red]Không thể tạo Guest Token: {exc}[/bold red]"
        )
        return

    loop = asyncio.get_running_loop()

    def request_stop() -> None:
        console.print("\n[yellow]Đang dừng an toàn...[/yellow]")
        asyncio.create_task(monitor.stop())

    for signame in ("SIGINT", "SIGTERM"):
        signum = getattr(signal, signame, None)
        if signum is not None:
            try:
                loop.add_signal_handler(signum, request_stop)
            except NotImplementedError:
                signal.signal(
                    signum, lambda _sig, _frame: request_stop()
                )

    pool = client.pool.pool_status()
    console.print(
        f"\n[bold green]▶ Đang theo dõi [cyan]@{username}[/cyan] "
        f"với {pool['alive']} token"
        " — nhấn Ctrl+C để dừng[/bold green]\n"
    )
    try:
        await monitor.start()
    finally:
        await monitor.stop()


def run() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
