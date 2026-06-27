"""Giao diện CLI cho khách: chọn tài khoản X cần theo dõi rồi chạy 24/7.

Đây là entry point để đóng gói thành .exe gửi khách. Khách chạy file .exe,
chọn (hoặc gõ) tài khoản, tool tự chạy chế độ 24/7 với proxy + sentinel song
song + giải QR + dựng link mirror.
"""

import argparse
import asyncio
import os
import sys

from rich.console import Console
from rich.panel import Panel
from rich.prompt import Prompt

from cli import async_main
from config import (
    BASE_DIR,
    DROP_TARGET_DOMAIN,
    add_bot,
    load_bots,
    load_proxies,
    load_telegram_chats,
)
from telegram_notify import detect_chat_id, send_telegram

console = Console(highlight=False)
RECENT_FILE = BASE_DIR / "accounts_recent.txt"

BANNER = r"""
[bold cyan]
  __  __  __  __  ___  _  _ ___ _____ ___  ___
  \ \/ / |  \/  |/ _ \| \| |_ _|_   _/ _ \| _ \
   >  <  | |\/| | (_) | .` || |  | || (_) |   /
  /_/\_\ |_|  |_|\___/|_|\_|___| |_| \___/|_|_\
[/bold cyan]
[dim]  X Monitor — theo dõi tài khoản X, quét QR, lấy link[/dim]
"""


def _load_recent() -> list[str]:
    try:
        if RECENT_FILE.exists():
            return [
                line.strip()
                for line in RECENT_FILE.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
    except Exception:
        pass
    return []


def _save_recent(username: str) -> None:
    recent = _load_recent()
    items = [username] + [r for r in recent if r.lower() != username.lower()]
    try:
        RECENT_FILE.write_text("\n".join(items[:8]), encoding="utf-8")
    except Exception:
        pass


def pick_account() -> str:
    console.print(BANNER)

    proxies = load_proxies()
    proxy_line = (
        f"[green]{len(proxies)}[/green] proxy"
        if proxies
        else "[yellow]không có proxy (chạy IP máy này)[/yellow]"
    )
    console.print(
        Panel(
            f"[bold white]Trạng thái[/bold white]\n"
            f"• Proxy: {proxy_line}\n"
            f"• Lấy link mirror: [cyan]{DROP_TARGET_DOMAIN}[/cyan]\n"
            f"• Chế độ: 24/7, sentinel song song, giải QR tự động",
            title="[bold cyan]X Monitor[/bold cyan]",
            border_style="cyan",
        )
    )

    recent = _load_recent()
    if recent:
        console.print("\n[bold]Tài khoản gần đây:[/bold]")
        for i, acc in enumerate(recent, start=1):
            console.print(f"  [cyan]{i}[/cyan]. @{acc}")
        console.print("  [cyan]0[/cyan]. Nhập tài khoản mới\n")
        choice = Prompt.ask(
            "[bold cyan]Chọn số hoặc gõ thẳng username[/bold cyan]"
        ).strip()
        if choice.isdigit():
            n = int(choice)
            if 1 <= n <= len(recent):
                return recent[n - 1]
            return (
                Prompt.ask("Nhập username (không cần @)").strip().lstrip("@")
            )
        return choice.lstrip("@")

    return (
        Prompt.ask(
            "\n[bold cyan]Nhập username cần theo dõi[/bold cyan] "
            "[dim](không cần @)[/dim]"
        )
        .strip()
        .lstrip("@")
    )


async def _add_new_bot() -> dict | None:
    """Hướng dẫn tạo bot, lấy token + nơi nhận, lưu vào bots.txt. Trả bot vừa thêm."""
    console.print(
        Panel(
            "[bold white]Cách tạo bot:[/bold white]\n"
            "1. Mở Telegram, tìm [cyan]@BotFather[/cyan]\n"
            "2. Gửi [cyan]/newbot[/cyan], đặt tên → nhận [cyan]Bot Token[/cyan]\n"
            "3. Tìm bot vừa tạo, bấm [cyan]START[/cyan] (hoặc gửi /start)",
            title="[bold cyan]Hướng dẫn[/bold cyan]",
            border_style="cyan",
        )
    )
    token = Prompt.ask("[bold]Dán Bot Token[/bold]").strip()
    if not token:
        console.print("[yellow]Bỏ qua.[/yellow]")
        return None

    console.print(
        "\n[bold]Lấy nơi nhận (chat_id):[/bold]\n"
        "  [cyan]1[/cyan]. Tự động — gửi /start cho bot rồi tool tự lấy\n"
        "  [cyan]2[/cyan]. Dán tay — nhiều id/@kênh cách nhau dấu phẩy"
    )
    mode = Prompt.ask("[bold cyan]Chọn[/bold cyan]", choices=["1", "2"], default="1")

    chats: list[str] = []
    if mode == "1":
        for _ in range(2):
            Prompt.ask(
                "→ Đã gửi [cyan]/start[/cyan] cho bot chưa? Nhấn [cyan]Enter[/cyan]"
            )
            console.print("[dim]Đang lấy chat_id...[/dim]")
            cid = await detect_chat_id(token)
            if cid:
                chats = [cid]
                break
            console.print(
                "[red]Chưa nhận được tin nào. Gửi /start cho bot rồi thử lại.[/red]"
            )
    else:
        console.print("[dim]VD: 1404829889, -1001234567890, @kenh[/dim]")
        raw = Prompt.ask("[bold]Dán id / @kênh[/bold]").strip()
        seen = set()
        for p in raw.replace(";", ",").replace(" ", ",").split(","):
            p = p.strip()
            if p and p not in seen:
                seen.add(p)
                chats.append(p)

    if not chats:
        console.print("[yellow]Không có nơi nhận — bỏ qua.[/yellow]")
        return None

    default_name = f"Bot {len(load_bots()) + 1}"
    name = (
        Prompt.ask("[bold]Đặt tên gợi nhớ cho bot[/bold]", default=default_name)
        .strip()
        or default_name
    )
    add_bot(name, token, chats)
    return {"name": name, "token": token, "chats": chats}


async def select_bot() -> None:
    """Chọn bot Telegram cho TIẾN TRÌNH này (chạy nhiều cửa sổ → mỗi cái 1 bot).

    Bot đã chọn được nạp vào biến môi trường của tiến trình hiện tại; vì
    load_telegram_chats() ưu tiên env hơn file nên mỗi tiến trình dùng bot riêng
    mà không ghi đè lẫn nhau.
    """
    bots = load_bots()
    # Lần đầu chưa có bots.txt mà có telegram.txt cũ → nhập làm bot "Mặc định".
    if not bots:
        token, chats = load_telegram_chats()
        if token and chats:
            add_bot("Mặc định", token, chats)
            bots = load_bots()

    bot = None
    if bots:
        console.print("\n[bold]Chọn bot Telegram cho tiến trình này:[/bold]")
        for i, b in enumerate(bots, start=1):
            console.print(
                f"  [cyan]{i}[/cyan]. {b['name']}  "
                f"[dim]({', '.join(b['chats'])})[/dim]"
            )
        console.print("  [cyan]0[/cyan]. Thêm bot mới")
        console.print("  [cyan]n[/cyan]. Không dùng Telegram")
        choice = (
            Prompt.ask("[bold cyan]Chọn[/bold cyan]", default="1").strip().lower()
        )
        if choice == "n":
            return
        if choice == "0":
            bot = await _add_new_bot()
        elif choice.isdigit() and 1 <= int(choice) <= len(bots):
            bot = bots[int(choice) - 1]
        else:
            console.print("[yellow]Chọn không hợp lệ — bỏ qua Telegram.[/yellow]")
            return
    else:
        ans = Prompt.ask(
            "\n[bold cyan]Bật thông báo Telegram?[/bold cyan] (gửi link về bot)",
            choices=["y", "n"],
            default="n",
        )
        if ans.lower() != "y":
            return
        bot = await _add_new_bot()

    if not bot:
        return

    # Áp cho TIẾN TRÌNH hiện tại — env ưu tiên hơn telegram.txt, process-local.
    os.environ["TELEGRAM_BOT_TOKEN"] = bot["token"]
    os.environ["TELEGRAM_CHAT_ID"] = ",".join(bot["chats"])
    ok = await send_telegram(
        f"✅ XMonitor đã kết nối Telegram (bot: {bot['name']})!"
    )
    if ok:
        console.print(
            f"[bold green]✓ Đang dùng bot [cyan]{bot['name']}[/cyan] → "
            f"{', '.join(bot['chats'])}. Kiểm tra tin test nhé![/bold green]"
        )
    else:
        console.print(
            "[yellow]Đã chọn bot nhưng gửi tin test lỗi — kiểm tra token / "
            "chat_id / mạng.[/yellow]"
        )


async def _run() -> int:
    username = pick_account()
    if not username:
        console.print("[red]Chưa nhập tài khoản. Thoát.[/red]")
        return 0
    _save_recent(username)

    await select_bot()

    args = argparse.Namespace(
        username=username,
        interval=None,
        process_existing=False,
        turbo=False,
        always_on=True,
        tokens=None,
        quiet=False,
        no_proxy=False,
        rps=None,
    )
    return await async_main(args)


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    try:
        raise SystemExit(asyncio.run(_run()))
    except KeyboardInterrupt:
        raise SystemExit(130)


if __name__ == "__main__":
    main()
