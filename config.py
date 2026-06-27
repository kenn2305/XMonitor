# ─── config.py ───────────────────────────────────────────────────────────────
# Tất cả cấu hình tập trung ở đây, chỉnh sửa theo nhu cầu

import os
import sys
from pathlib import Path
from dotenv import load_dotenv

# Thư mục gốc: cạnh file .exe khi đóng gói (PyInstaller), else cạnh mã nguồn.
# Nhờ vậy proxies.txt / downloads / sessions / .env nằm cạnh .exe đều đọc được
# dù chạy từ thư mục nào.
if getattr(sys, "frozen", False):
    BASE_DIR = Path(sys.executable).parent
else:
    BASE_DIR = Path(__file__).resolve().parent

load_dotenv(BASE_DIR / ".env")


def _path(env_key: str, default_rel: str) -> Path:
    """Đường dẫn từ env (tuyệt đối hoặc tương đối BASE_DIR), mặc định BASE_DIR."""
    value = os.getenv(env_key)
    if value:
        p = Path(value)
        return p if p.is_absolute() else (BASE_DIR / p)
    return BASE_DIR / default_rel


# ── Thư mục lưu ảnh
DOWNLOAD_DIR = _path("DOWNLOAD_DIR", "downloads")

# ── Thư mục lưu session/cookie
SESSION_DIR = BASE_DIR / "sessions"
ACCOUNT_COOKIE_PATH = _path(
    "ACCOUNT_COOKIE_PATH", "sessions/default_cookies.json"
)

# ── Polling interval (giây) — khoảng cách giữa mỗi lần check timeline
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "3"))

# ── Số tweet đọc mỗi lần khi phát hiện thay đổi. Nhỏ = payload nhẹ, nhanh hơn.
# 3 đủ bắt 1-2 bài mới cùng lúc mà vẫn nhanh.
TIMELINE_POLL_COUNT = int(os.getenv("TIMELINE_POLL_COUNT", "3"))

# Jitter tránh nhiều VPS cùng gửi request đúng một thời điểm.
POLL_JITTER = float(os.getenv("POLL_JITTER", "1.5"))

# ── Khi lỗi liên tiếp, backoff tối đa bao nhiêu giây
MAX_BACKOFF = int(os.getenv("MAX_BACKOFF", "120"))

# Guest HTTP client
HTTP_TIMEOUT = int(os.getenv("HTTP_TIMEOUT", "20"))
HTTP_RETRIES = int(os.getenv("HTTP_RETRIES", "2"))
GUEST_TOKEN_MAX_AGE = int(os.getenv("GUEST_TOKEN_MAX_AGE", "1800"))

# ── Token Pool: số guest token dự phòng/luân phiên (khi KHÔNG dùng proxy).
# X có thể gom rate-limit theo IP/session/fingerprint, nên đây không phải SLA.
TOKEN_POOL_SIZE = int(os.getenv("TOKEN_POOL_SIZE", "10"))

# ── Proxy / multi-IP (lane pool)
# File chứa danh sách proxy, mỗi dòng 1 proxy: socks5://user:pass@ip:port
PROXY_FILE = _path("PROXY_FILE", "proxies.txt")
# Số guest token tạo cho MỖI proxy (mỗi IP). Mỗi IP là một hạn mức quota riêng.
TOKENS_PER_PROXY = int(os.getenv("TOKENS_PER_PROXY", "30"))


def load_proxies():
    """Đọc proxies.txt → list URL proxy. Bỏ qua dòng trống và dòng bắt đầu '#'."""
    if not PROXY_FILE.exists():
        return []
    proxies = []
    for line in PROXY_FILE.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        proxies.append(line)
    return proxies


# ── Sentinel: khoảng cách tối thiểu giữa mỗi profile check (giây)
# Dùng cho chế độ sentinel TUẦN TỰ (không proxy / không bật rps).
SENTINEL_INTERVAL_MIN = float(os.getenv("SENTINEL_INTERVAL_MIN", "0.2"))

# ── Sentinel SONG SONG: số request/giây mục tiêu (chỉ khi có proxy + 24x7).
# Launcher bắn 1 check mỗi (1/rps) giây, round-robin qua các lane, KHÔNG chờ
# request trước hoàn tất → vượt trần ~3/s của kiểu tuần tự. 0 = tắt (tuần tự).
# 5 req/s với 5 proxy = mỗi IP chỉ ~1 req/giây.
SENTINEL_RPS = float(os.getenv("SENTINEL_RPS", "5"))

# ── Tự mở link QR lên trình duyệt mặc định ngay khi lấy được (1 = bật, 0 = tắt)
AUTO_OPEN_BROWSER = os.getenv("AUTO_OPEN_BROWSER", "1") not in ("0", "", "false", "False")

# ── Heartbeat: in trạng thái mỗi N giây (0 = tắt)
HEARTBEAT_INTERVAL = int(os.getenv("HEARTBEAT_INTERVAL", "300"))

# ── Token refresh stagger: refresh 1 token mỗi N giây
TOKEN_REFRESH_INTERVAL = int(os.getenv("TOKEN_REFRESH_INTERVAL", "1080"))

# Public web bearer và GraphQL operation IDs. Có thể override khi X thay đổi.
X_BEARER_TOKEN = os.getenv(
    "X_BEARER_TOKEN",
    "AAAAAAAAAAAAAAAAAAAAANRILgAAAAAAnNwIzUejRCOuH5E6I8xnZz4puTs"
    "%3D1Zv7ttfk8LF81IUq16cHjhLTvJu4FA33AGWWjCpTnA",
)
X_USER_BY_SCREEN_NAME_OP = os.getenv(
    "X_USER_BY_SCREEN_NAME_OP",
    "681MIj51w00Aj6dY0GXnHw/UserByScreenName",
)
X_USER_TWEETS_OP = os.getenv(
    "X_USER_TWEETS_OP",
    "RyDU3I9VJtPF-Pnl6vrRlw/UserTweets",
)

# ── Bao nhiêu lỗi liên tiếp thì coi như "critical" và refresh session
CRITICAL_ERROR_THRESHOLD = 5

# ── Timeout download ảnh (giây)
DOWNLOAD_TIMEOUT = 30

# ── Số ảnh download song song tối đa
MAX_CONCURRENT_DOWNLOADS = 8

# ── Quality ảnh tải từ pbs.twimg.com.
# Small-first: tải TWIMG_FAST_NAME trước (nhỏ, nhanh) để scan QR; nếu không thấy
# QR mới tải TWIMG_IMAGE_NAME (lớn hơn, rõ hơn) để chắc chắn.
TWIMG_FAST_NAME = os.getenv("TWIMG_FAST_NAME", "small")
TWIMG_IMAGE_NAME = os.getenv("TWIMG_IMAGE_NAME", "medium")

# ── Stake drop resolver:
# QR chứa  https://playstake.fans/drop?code=<CODE>
# Mọi mirror là  https://<domain>?drop=<CODE>  (cùng CODE) → dựng thẳng, 0 network.
# DROP_SOURCE_MARKER: chuỗi nhận diện trong host của QR (vd "playstake").
# DROP_TARGET_DOMAIN: domain mirror muốn lấy (mặc định stake.ceo).
DROP_SOURCE_MARKER = os.getenv("DROP_SOURCE_MARKER", "playstake")
DROP_TARGET_DOMAIN = os.getenv("DROP_TARGET_DOMAIN", "stake.ceo")

# QR thực tế là link rút gọn (bit.ly) → buộc 1 lần gọi mạng để lấy code. Giữ ấm
# sẵn kết nối TLS tới host rút gọn để bước đó chỉ tốn 1 RTT (khỏi bắt tay TLS).
# Danh sách host (ngăn cách phẩy) + chu kỳ ping giữ ấm (giây, nên < idle timeout).
RESOLVE_WARM_HOSTS = [
    h.strip()
    for h in os.getenv("RESOLVE_WARM_HOSTS", "bit.ly").split(",")
    if h.strip()
]
RESOLVE_WARM_INTERVAL = float(os.getenv("RESOLVE_WARM_INTERVAL", "20"))

# ── Mirror Stake xoay vòng liên tục. Thay vì hardcode 1 domain, tool health-check
# danh sách này (HEAD /_api/graphql) và chọn domain ĐANG ONLINE để build link.
# File mirrors.txt (mỗi dòng 1 domain, # = comment) ghi đè list mặc định.
# Nếu KHÔNG domain nào online → fallback mở thẳng link playstake nguồn.
DROP_MIRROR_FILE = _path("DROP_MIRROR_FILE", "mirrors.txt")
# Cache domain online trong bao nhiêu giây trước khi check lại (0 = check mỗi lần).
DROP_MIRROR_TTL = float(os.getenv("DROP_MIRROR_TTL", "120"))
# Marker host của link nguồn để fallback (mở thẳng trang playstake tự dẫn mirror).
DROP_SOURCE_HOST = os.getenv("DROP_SOURCE_HOST", "playstake.fans")

# Đồng bộ nguyên văn từ JS gốc playstake.fans (mảng mirror trang /drop).
_DEFAULT_MIRRORS = [
    "stake.com", "stake.ac", "stake.games", "stake.bet", "stake.pet",
    "stake1001.com", "stake1002.com", "stake1003.com", "stake1017.com",
    "stake1022.com", "stake.mba", "stake.jp", "stake.bz", "staketr.com",
    "stake.ceo", "stake.krd", "stake1039.com",
]


def load_mirrors():
    """Đọc mirrors.txt → list domain. DROP_TARGET_DOMAIN luôn được ưu tiên đầu.

    Thiếu file → dùng list mặc định. Bỏ dòng trống / dòng '#'.
    """
    domains = []
    if DROP_MIRROR_FILE.exists():
        for line in DROP_MIRROR_FILE.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            domains.append(line.lower())
    if not domains:
        domains = list(_DEFAULT_MIRRORS)
    # Ưu tiên domain cấu hình sẵn lên đầu, loại trùng, giữ thứ tự.
    ordered, seen = [], set()
    for d in [DROP_TARGET_DOMAIN.lower(), *domains]:
        if d and d not in seen:
            seen.add(d)
            ordered.append(d)
    return ordered

# ── Telegram thông báo (tùy chọn).
# File telegram.txt: dòng 1 = bot token, dòng 2 = chat_id.
# Hoặc đặt env TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID.
TELEGRAM_FILE = _path("TELEGRAM_FILE", "telegram.txt")


def load_telegram():
    """Trả về (token, chat_id). Ưu tiên env, sau đó file telegram.txt."""
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if token and chat:
        return token, chat
    try:
        if TELEGRAM_FILE.exists():
            lines = [
                line.strip()
                for line in TELEGRAM_FILE.read_text(encoding="utf-8").splitlines()
                if line.strip() and not line.strip().startswith("#")
            ]
            if len(lines) >= 2:
                return lines[0], lines[1]
    except Exception:
        pass
    return token, chat


def load_telegram_chats():
    """Trả về (token, [chat_id,...]) — hỗ trợ gửi cho NHIỀU người cùng 1 bot.

    Ưu tiên env: TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID (chat_id có thể ngăn cách
    bằng dấu phẩy để gửi nhiều người). Sau đó tới telegram.txt: dòng đầu = token,
    MỌI dòng sau = chat_id (mỗi dòng 1 người). Bỏ dòng trống và dòng '#'.
    """
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    env_chats = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if token and env_chats:
        chats = [c.strip() for c in env_chats.replace(";", ",").split(",") if c.strip()]
        return token, chats
    try:
        if TELEGRAM_FILE.exists():
            lines = [
                line.strip()
                for line in TELEGRAM_FILE.read_text(encoding="utf-8").splitlines()
                if line.strip() and not line.strip().startswith("#")
            ]
            if len(lines) >= 2:
                return lines[0], lines[1:]
    except Exception:
        pass
    return token, ([env_chats] if env_chats else [])


def save_telegram(token: str, chat_id: str) -> bool:
    try:
        TELEGRAM_FILE.write_text(
            f"# Telegram bot config\n# dong 1 = bot token, dong 2 = chat_id\n"
            f"{token}\n{chat_id}\n",
            encoding="utf-8",
        )
        return True
    except Exception:
        return False


# ── Nhiều bot Telegram: khách chọn bot cho TỪNG tiến trình (chạy nhiều cửa sổ
# exe, mỗi cái 1 bot khác nhau). Lưu ở bots.txt — mỗi dòng:
#   tên | token | chat_id(,chat_id2,...)
BOTS_FILE = _path("BOTS_FILE", "bots.txt")


def load_bots():
    """Đọc bots.txt → list {name, token, chats}. Bỏ dòng trống/comment/sai format."""
    bots = []
    if not BOTS_FILE.exists():
        return bots
    try:
        for line in BOTS_FILE.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = [p.strip() for p in line.split("|")]
            if len(parts) < 3:
                continue
            name, token, chats_raw = parts[0], parts[1], parts[2]
            chats = [
                c.strip()
                for c in chats_raw.replace(";", ",").split(",")
                if c.strip()
            ]
            if name and token and chats:
                bots.append({"name": name, "token": token, "chats": chats})
    except Exception:
        pass
    return bots


def save_bots(bots) -> bool:
    """Ghi đè bots.txt từ list {name, token, chats}."""
    lines = [
        "# Danh sach bot Telegram. Moi dong: ten | token | chat_id(,chat_id2,...)",
        "# Khi chay tool se cho chon bot cho tung tien trinh.",
    ]
    for b in bots:
        lines.append(f"{b['name']} | {b['token']} | {','.join(b['chats'])}")
    try:
        BOTS_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")
        return True
    except Exception:
        return False


def add_bot(name: str, token: str, chats) -> bool:
    """Thêm (hoặc ghi đè theo tên) 1 bot vào bots.txt."""
    name = (name or "").strip() or "Bot"
    chats = [c.strip() for c in chats if c and c.strip()]
    if not token.strip() or not chats:
        return False
    bots = [b for b in load_bots() if b["name"].lower() != name.lower()]
    bots.append({"name": name, "token": token.strip(), "chats": chats})
    return save_bots(bots)

# ── Auto-claim: tự solve hCaptcha + gọi GraphQL claim drop (không cần browser).
# Bật = 1: khi scan QR ra drop link, tool tự claim luôn.
# Tắt = 0: chỉ mở link trên browser như cũ (mặc định).
AUTO_CLAIM_ENABLED = os.getenv("AUTO_CLAIM_ENABLED", "0").lower() in {
    "1", "true", "yes", "on",
}
# Service giải captcha: "accessibility" (MIỄN PHÍ), "capsolver", hoặc "2captcha".
CAPTCHA_SERVICE = os.getenv("CAPTCHA_SERVICE", "accessibility")
# API key của captcha service (bắt buộc khi AUTO_CLAIM_ENABLED=1).
CAPTCHA_API_KEY = os.getenv("CAPTCHA_API_KEY", "")
# hCaptcha sitekey của Stake. Sitekey có thể đổi — nếu claim lỗi, kiểm tra lại
# bằng cách inspect trang stake.ceo (tìm data-sitekey trong iframe hcaptcha).
HCAPTCHA_SITEKEY = os.getenv(
    "HCAPTCHA_SITEKEY", "0x4AAAAAAADnPIDROrmt1Wwj"
)
# Access token (session) của tài khoản Stake đã đăng nhập.
# Lấy từ browser: F12 → Application → Cookies → tìm "session" hoặc
# Network tab → request tới /_api/graphql → header "x-access-token".
STAKE_ACCESS_TOKEN = os.getenv("STAKE_ACCESS_TOKEN", "")

# ── QR scanner: mặc định chỉ quét góc dưới phải để nhanh nhất.
# Đặt QR_FULL_FALLBACK=1 nếu muốn quét toàn ảnh khi góc dưới phải không thấy QR.
QR_FULL_FALLBACK = os.getenv("QR_FULL_FALLBACK", "0").lower() in {
    "1",
    "true",
    "yes",
    "on",
}

# ── File log
LOG_FILE = str(_path("LOG_FILE", "monitor.log"))

# Tạo thư mục cần thiết
DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
SESSION_DIR.mkdir(parents=True, exist_ok=True)
