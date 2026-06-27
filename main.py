# ─── main.py ─────────────────────────────────────────────────────────────────
# Entry point — giao diện Rich đẹp, nhận username, kick off monitoring loop.

import asyncio
import signal
import sys
import io
from datetime import datetime

# Force UTF-8 so Unicode/emoji renders on any Windows terminal
if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')
if hasattr(sys.stderr, 'reconfigure'):
    sys.stderr.reconfigure(encoding='utf-8', errors='replace')


from rich.console import Console
from rich.panel   import Panel
from rich.prompt  import Prompt
from rich.text    import Text
from rich.live    import Live
from rich.table   import Table
from rich import box

from logger          import setup_logger

log     = setup_logger("main")
console = Console(highlight=False)


# ─── Banner ──────────────────────────────────────────────────────────────────

BANNER = r"""
[bold cyan]
  __  __  __  __  ___  _  _ ___ _____ ___  ____  
  \ \/ / |  \/  |/ _ \| \| |_ _|_   _/ _ \|  _ \ 
   >  <  | |\/| | (_) | .` || |  | || (_) | |_) |
  /_/\_\ |_|  |_|\___/|_|\_|___| |_| \___/|____/ 
[/bold cyan]
[dim]  Twitter / X Image Monitor -- Realtime, Auto-Recovery[/dim]
"""


# ─── Main ────────────────────────────────────────────────────────────────────

async def main():
    console.print(BANNER)
    console.print(Panel(
        "[bold white]Theo dõi ảnh realtime từ bất kỳ tài khoản X nào[/bold white]\n"
        "[dim]• Tự động download ảnh mới ngay khi phát hiện\n"
        "• Tự recover khi mất mạng / session hết hạn / rate limit\n"
        "• Cookie lưu local — chỉ cần login 1 lần[/dim]",
        title="[bold cyan]X Monitor[/bold cyan]",
        border_style="cyan",
    ))

    # ── Nhập target username ──────────────────────────────────────────────────
    username = Prompt.ask(
        "\n[bold cyan]Nhập username cần theo dõi[/bold cyan] [dim](không cần @)[/dim]"
    ).strip().lstrip("@")

    if not username:
        console.print("[red]Username không được để trống![/red]")
        sys.exit(1)

    # ── Khởi tạo session ─────────────────────────────────────────────────────
    console.print(f"\n[dim]Đang khởi tạo session...[/dim]")
    session = SessionManager()

    try:
        await session.get_client()   # trigger login nếu cần
    except Exception as e:
        console.print(f"[bold red]Không thể tạo session: {e}[/bold red]")
        sys.exit(1)

    # ── Khởi tạo monitor ─────────────────────────────────────────────────────
    monitor = TwitterMonitor(target_username=username, session=session)

    # Graceful shutdown khi Ctrl+C
    loop = asyncio.get_event_loop()

    def _shutdown(sig, frame):
        console.print("\n[yellow]Nhận tín hiệu dừng...[/yellow]")
        asyncio.create_task(monitor.stop())
        loop.stop()

    signal.signal(signal.SIGINT,  _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    # ── Bắt đầu ──────────────────────────────────────────────────────────────
    console.print(
        f"\n[bold green]▶ Đang theo dõi [cyan]@{username}[/cyan] "
        f"— nhấn [bold]Ctrl+C[/bold] để dừng[/bold green]\n"
    )

    try:
        await monitor.start()
    except KeyboardInterrupt:
        pass
    finally:
        await monitor.stop()
        console.print("\n[bold cyan]Đã dừng. Goodbye! 👋[/bold cyan]")


# ─── Entry ───────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    from guest_main import run

    run()
