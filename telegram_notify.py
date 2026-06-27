"""Gửi thông báo qua Telegram bot (tùy chọn).

Đọc token + chat_id từ config (env hoặc telegram.txt). Nếu chưa cấu hình thì
send_telegram() lặng lẽ bỏ qua (return False), không làm gián đoạn luồng chính.

Một số máy/mạng (vd VPS ở vùng Telegram bị chặn/kiểm duyệt) CHÈN chứng chỉ tự ký
vào chain khi nối api.telegram.org → verify SSL thất bại. Khi gặp lỗi cert, ta tự
động hạ xuống gửi KHÔNG verify SSL (sticky cho cả phiên) để tin vẫn tới được.
"""

import asyncio
import os

import aiohttp

from config import load_telegram_chats
from logger import setup_logger

log = setup_logger("telegram")

_API = "https://api.telegram.org/bot{token}/{method}"

# Tắt verify SSL ngay từ đầu nếu user ép (TELEGRAM_VERIFY_SSL=0). Mặc định verify,
# nhưng tự hạ xuống khi phát hiện cert tự ký (sticky trong phiên chạy).
_no_verify = os.getenv("TELEGRAM_VERIFY_SSL", "1") in ("0", "false", "False")


def _connector(verify: bool) -> aiohttp.TCPConnector:
    return aiohttp.TCPConnector() if verify else aiohttp.TCPConnector(ssl=False)


def _is_cert_error(exc: Exception) -> bool:
    if isinstance(exc, aiohttp.ClientConnectorCertificateError):
        return True
    s = str(exc).lower()
    return "certificate" in s or "cert_" in s or "ssl" in s


async def _send_one(
    session: aiohttp.ClientSession, token: str, chat: str, text: str
) -> tuple[bool, bool]:
    """Gửi cho 1 chat. Trả (gửi OK?, có phải lỗi chứng chỉ SSL?)."""
    url = _API.format(token=token, method="sendMessage")
    payload = {"chat_id": chat, "text": text, "disable_web_page_preview": False}
    timeout = aiohttp.ClientTimeout(total=8)
    try:
        async with session.post(url, json=payload, timeout=timeout) as r:
            if r.status != 200:
                log.warning(f"Gửi Telegram tới {chat} lỗi: HTTP {r.status}")
            return r.status == 200, False
    except Exception as exc:
        cert = _is_cert_error(exc)
        log.warning(f"Gửi Telegram tới {chat} lỗi: {exc}")
        return False, cert


async def _broadcast(
    s: aiohttp.ClientSession, token: str, chats: list[str], text: str
) -> tuple[bool, bool]:
    """Gửi song song mọi chat. Trả (≥1 OK?, có lỗi cert?)."""
    results = await asyncio.gather(
        *(_send_one(s, token, c, text) for c in chats)
    )
    return any(ok for ok, _ in results), any(ce for _, ce in results)


async def send_telegram(text: str, session: aiohttp.ClientSession | None = None) -> bool:
    """Gửi tin tới TẤT CẢ chat đã cấu hình (bạn + khách). True nếu ≥1 OK.

    Tự hạ xuống gửi-không-verify-SSL nếu gặp chứng chỉ tự ký (mạng MITM/chặn).
    """
    global _no_verify
    token, chats = load_telegram_chats()
    if not token or not chats:
        return False

    if session is not None:
        ok, _ = await _broadcast(session, token, chats, text)
        return ok

    # Thử với verify hiện tại; nếu lỗi cert tự ký → hạ verify rồi thử lại 1 lần.
    for _ in range(2):
        try:
            async with aiohttp.ClientSession(
                connector=_connector(not _no_verify)
            ) as s:
                ok, cert_err = await _broadcast(s, token, chats, text)
        except Exception as exc:
            cert_err = _is_cert_error(exc)
            ok = False
            if not (cert_err and not _no_verify):
                log.warning(f"Gửi Telegram lỗi: {exc}")
        if ok:
            return True
        if cert_err and not _no_verify:
            _no_verify = True
            log.warning(
                "Telegram: chứng chỉ tự ký trong chain (mạng chặn/MITM) — "
                "chuyển sang gửi KHÔNG verify SSL."
            )
            continue
        return ok
    return False


async def detect_chat_id(token: str) -> str | None:
    """Lấy chat_id từ tin nhắn gần nhất gửi tới bot (getUpdates).

    Người dùng nhắn /start cho bot trước, rồi gọi hàm này để tự lấy chat_id.
    """
    url = _API.format(token=token, method="getUpdates")
    timeout = aiohttp.ClientTimeout(total=10)
    data = None
    for _ in range(2):
        try:
            async with aiohttp.ClientSession(
                connector=_connector(not _no_verify)
            ) as s:
                async with s.get(url, timeout=timeout) as r:
                    data = await r.json()
            break
        except Exception as exc:
            if _is_cert_error(exc) and not _no_verify:
                globals()["_no_verify"] = True
                continue
            log.warning(f"getUpdates lỗi: {exc}")
            return None
    if not data:
        return None
    for update in reversed(data.get("result", []) or []):
        message = (
            update.get("message")
            or update.get("channel_post")
            or update.get("edited_message")
            or {}
        )
        chat = message.get("chat") or {}
        cid = chat.get("id")
        if cid is not None:
            return str(cid)
    return None
