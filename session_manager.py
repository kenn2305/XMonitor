# ─── session_manager.py ──────────────────────────────────────────────────────
# Quản lý cookie/session: lưu xuống đĩa, load lại khi khởi động,
# tự refresh khi hết hạn.

import json
import asyncio
from pathlib import Path
from datetime import datetime

import twikit
from rich.prompt import Prompt
from rich.console import Console

from config import SESSION_DIR
from logger import setup_logger

log    = setup_logger("session")
console = Console()


class SessionManager:
    """Giữ session twikit luôn sống — tự login lại khi cần."""

    def __init__(self, account_label: str = "default"):
        self.label        = account_label
        self.cookie_path  = SESSION_DIR / f"{account_label}_cookies.json"
        self.client: twikit.Client | None = None

    # ─────────────────────────────────────────────────────── public ──────────

    async def get_client(self) -> twikit.Client:
        """Trả về client đã auth. Tự login nếu chưa có session."""
        if self.client is None:
            await self._initialize()
        return self.client

    async def refresh(self) -> None:
        """Gọi khi phát hiện lỗi auth — tự re-login."""
        log.warning("Session hết hạn, đang refresh...")
        self.client = None
        await self._initialize()
        log.info("Session refresh thành công ✓")

    # ─────────────────────────────────────────────────────── private ─────────

    async def _initialize(self) -> None:
        client = twikit.Client(language="en-US")

        # Thử load cookie cũ trước
        if self.cookie_path.exists():
            log.info(f"Load cookie từ [cyan]{self.cookie_path}[/cyan]")
            try:
                client.load_cookies(str(self.cookie_path))
                # Ping nhanh để kiểm tra còn valid không
                await client.get_user_by_screen_name("twitter")
                self.client = client
                log.info("Cookie hợp lệ, skip login ✓")
                return
            except Exception as e:
                log.warning(f"Cookie cũ không dùng được ({e}), cần login lại")

        # Login bằng credential
        await self._do_login(client)

    async def _do_login(self, client: twikit.Client) -> None:
        console.print("\n[bold yellow]─── Đăng nhập Twitter ─────────────────[/bold yellow]")
        console.print("[dim]Thông tin chỉ dùng để tạo session, không lưu plain-text[/dim]\n")

        username = Prompt.ask("[cyan]Username / Email[/cyan]")
        password = Prompt.ask("[cyan]Password[/cyan]", password=True)
        email    = Prompt.ask("[cyan]Email xác nhận (nếu khác username)[/cyan]",
                              default=username)

        try:
            await client.login(
                auth_info_1=username,
                auth_info_2=email,
                password=password,
            )
            # Lưu cookie xuống đĩa
            client.save_cookies(str(self.cookie_path))
            log.info(f"Login thành công, cookie lưu tại [cyan]{self.cookie_path}[/cyan] ✓")
            self.client = client
        except twikit.errors.BadRequest as e:
            log.error(f"Login thất bại: {e}")
            raise
        except Exception as e:
            log.error(f"Lỗi không xác định khi login: {e}")
            raise
