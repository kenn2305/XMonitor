"""Resolve a Stake QR link to a CURRENTLY-LIVE mirror link.

Reverse-engineered from the live playstake.fans JS (a Next.js app, links built
purely client-side — there is NO API that returns the links). Each link TYPE
has its OWN formula (see _TYPE_RULES) — it is NOT a uniform "?<type>=<code>":

  /drop?code=ABC          ->  https://<domain>?drop=ABC
  /bonus?code=ABC         ->  https://<domain>?bonus=ABC
  /promo?code=ABC&type=T  ->  https://<domain>?promo=ABC&type=T   (type optional)
  /reward?id=ABC          ->  https://<domain>?rewardClaimId=ABC  (URL-encoded)

Note reward reads ?id= (not ?code=). Unknown/new types fall back to opening the
playstake source URL so its own page builds the correct link.

The value (code/id) is domain-agnostic — it works on ANY currently-online mirror.
Only the DOMAIN rotates (Stake mirrors get blocked constantly). So instead of
hardcoding one domain, we health-check a mirror list (HEAD /_api/graphql — the
same online/offline signal playstake's green/red dot uses) and build the link
against the first online domain, caching that choice for DROP_MIRROR_TTL.

Hybrid fallback: if NO mirror in the list is online, we return the playstake
source URL itself, so opening it lets playstake's own page pick a live mirror.
That guarantees the link is never a dead domain, even for a brand-new mirror
not yet in the list.
"""

import asyncio
import time
from urllib.parse import parse_qs, quote, urljoin, urlparse

import aiohttp

from config import (
    DROP_MIRROR_TTL,
    DROP_SOURCE_MARKER,
    DROP_TARGET_DOMAIN,
    RESOLVE_WARM_HOSTS,
    RESOLVE_WARM_INTERVAL,
    load_mirrors,
)
from logger import setup_logger

log = setup_logger("drop_resolver")

_GRAPHQL_PATH = "/_api/graphql"
_REDIRECT_CODES = {301, 302, 303, 307, 308}

# ── Cache domain online (chia sẻ toàn tool) ────────────────────────────────
_live_mirror: str | None = None
_live_mirror_ts: float = 0.0
_mirror_lock = asyncio.Lock()
_refresh_task: "asyncio.Task | None" = None

# ── Đồng bộ từ JS playstake (playstake_sync) ───────────────────────────────
# Danh sách domain kéo thẳng từ JS playstake (ghi đè mirrors.txt nếu có).
_SYNCED_MIRRORS: list[str] | None = None
# Loại link mà công thức trong JS đã LỆCH với _TYPE_RULES → KHÔNG dựng thẳng,
# fallback mở trang nguồn (luôn đúng). Sync cập nhật set này.
_UNTRUSTED_TYPES: set[str] = set()


def set_synced_mirrors(domains: list[str] | None) -> None:
    """playstake_sync gọi: cập nhật danh sách domain lấy từ JS playstake."""
    global _SYNCED_MIRRORS, _live_mirror, _live_mirror_ts
    _SYNCED_MIRRORS = [d.strip().lower() for d in (domains or []) if d.strip()] or None
    # Buộc check lại mirror online lần tới (danh sách có thể đã đổi).
    _live_mirror = None
    _live_mirror_ts = 0.0


def set_untrusted_types(types: set[str]) -> None:
    """playstake_sync gọi: đánh dấu loại có công thức đã đổi (fallback nguồn)."""
    global _UNTRUSTED_TYPES
    _UNTRUSTED_TYPES = {t.lower() for t in (types or set())}


def _candidate_mirrors() -> list[str]:
    """Danh sách domain để health-check: ưu tiên synced từ JS, rồi mirrors.txt.

    DROP_TARGET_DOMAIN luôn được đẩy lên đầu. Loại trùng, giữ thứ tự.
    """
    base = _SYNCED_MIRRORS if _SYNCED_MIRRORS else load_mirrors()
    ordered, seen = [], set()
    for d in [DROP_TARGET_DOMAIN.lower(), *base]:
        if d and d not in seen:
            seen.add(d)
            ordered.append(d)
    return ordered

# Cache: QR value (vd link nguồn/bit.ly) -> link playstake nguồn đã resolve,
# để khỏi follow redirect lại. In-memory, reset khi restart.
_SRC_CACHE: dict = {}
_CACHE_MAX = 512


def _cache_put(key: str, value: str) -> None:
    if len(_SRC_CACHE) >= _CACHE_MAX:
        _SRC_CACHE.clear()
    _SRC_CACHE[key] = value


# Công thức dựng query string cho TỪNG loại link — DỊCH NGƯỢC nguyên văn từ JS
# của playstake.fans (các chunk module 8872/2259/1408/6923). Mỗi loại đọc param
# khác nhau từ QR và ghép tên param khác nhau vào link mirror:
#   out       = tên param ghép vào link mirror
#   src       = tên param đọc TỪ QR (drop/bonus/promo dùng "code", reward "id")
#   encode    = True → URL-encode value (reward dùng encodeURIComponent)
#   extra_src/extra_out = param phụ tùy chọn (promo thêm &type=<type> nếu có)
_TYPE_RULES = {
    "drop": {"out": "drop", "src": "code"},
    "bonus": {"out": "bonus", "src": "code"},
    "promo": {
        "out": "promo", "src": "code",
        "extra_src": "type", "extra_out": "type",
    },
    "reward": {"out": "rewardClaimId", "src": "id", "encode": True},
}


def add_type_rule(ptype: str, rule: dict) -> bool:
    """playstake_sync gọi: tự thêm công thức cho loại MỚI (dò được từ JS).

    Nhờ vậy gặp loại lạ sau này vẫn dựng được link, không lỗi/không phải mở
    trang chậm. Trả True nếu thực sự thêm mới. KHÔNG ghi đè 4 loại gốc đã verify.
    """
    ptype = (ptype or "").lower()
    if not ptype or not rule or not rule.get("out") or not rule.get("src"):
        return False
    if ptype in _TYPE_RULES:
        return False
    _TYPE_RULES[ptype] = rule
    return True


def _build_query(
    url: str, source_marker: str = DROP_SOURCE_MARKER
) -> str | None:
    """playstake.fans/<type>?... -> query string của link mirror.

    VD: /drop?code=ABC -> "drop=ABC"; /reward?id=X Y -> "rewardClaimId=X%20Y";
    /promo?code=ABC&type=vip -> "promo=ABC&type=vip".

    None nếu host không phải playstake, loại CHƯA biết công thức, hoặc thiếu
    value — caller fallback mở thẳng link playstake nguồn (luôn đúng).
    """
    if not url:
        return None
    try:
        raw = url if "://" in url else "https://" + url
        parsed = urlparse(raw)
        if source_marker not in (parsed.netloc or "").lower():
            return None
        segments = [s for s in (parsed.path or "").split("/") if s]
        ptype = segments[0].lower() if segments else None
        if ptype in _UNTRUSTED_TYPES:
            return None  # công thức JS đã đổi → mở link nguồn cho chắc
        rule = _TYPE_RULES.get(ptype or "")
        if not rule:
            return None  # loại lạ → mở link nguồn cho chắc

        params = parse_qs(parsed.query)
        value = (params.get(rule["src"]) or [None])[0]
        if not value:
            return None
        if rule.get("encode"):
            value = quote(value, safe="")
        query = f"{rule['out']}={value}"

        extra_src = rule.get("extra_src")
        if extra_src:
            extra = (params.get(extra_src) or [None])[0]
            if extra:
                query += f"&{rule['extra_out']}={extra}"
        return query
    except Exception:
        return None


def resolve_drop_link(
    qr_value: str,
    target_domain: str = DROP_TARGET_DOMAIN,
    source_marker: str = DROP_SOURCE_MARKER,
) -> str | None:
    """Dựng link mirror cho MỘT domain cố định (không health-check).

    Giữ lại cho tiện gọi tay/test; pipeline chính dùng resolve_qr_link (hybrid).
    """
    query = _build_query(qr_value, source_marker)
    if not query:
        return None
    # Khớp NGUYÊN VĂN playstake: <domain>?<query> (KHÔNG có dấu '/' trước '?').
    return f"https://{target_domain}?{query}"


async def _check_online(domain: str, session: aiohttp.ClientSession) -> bool:
    """Online nếu HEAD /_api/graphql trả về phản hồi HTTP < 500 (và != 503).

    Domain bị chặn/chết → timeout, lỗi kết nối, hoặc 503 → coi như offline.
    """
    url = f"https://{domain}{_GRAPHQL_PATH}"
    timeout = aiohttp.ClientTimeout(total=3)
    try:
        async with session.head(
            url, allow_redirects=True, timeout=timeout
        ) as resp:
            return resp.status < 500 and resp.status != 503
    except Exception:
        return False


async def _refresh_live_mirror(session: aiohttp.ClientSession) -> str | None:
    """Health-check song song cả list, cập nhật cache _live_mirror. 1 lần/lúc."""
    global _live_mirror, _live_mirror_ts
    async with _mirror_lock:
        mirrors = _candidate_mirrors()
        if not mirrors:
            return _live_mirror
        results = await asyncio.gather(
            *(_check_online(d, session) for d in mirrors)
        )
        live = next((d for d, ok in zip(mirrors, results) if ok), None)
        if live:
            _live_mirror = live
            _live_mirror_ts = time.monotonic()
            log.info(f"Mirror online: {live}")
        else:
            log.warning(
                "Không mirror nào online — fallback mở link playstake nguồn."
            )
        return live


def _spawn_refresh(session: aiohttp.ClientSession) -> None:
    """Chạy refresh mirror NỀN (không chặn), tránh chạy chồng nhiều task."""
    global _refresh_task
    if _refresh_task and not _refresh_task.done():
        return
    try:
        _refresh_task = asyncio.create_task(_refresh_live_mirror(session))
    except RuntimeError:
        pass


async def pick_live_mirror(
    session: aiohttp.ClientSession, force: bool = False
) -> str | None:
    """Trả domain Stake ĐANG ONLINE — KHÔNG bao giờ chặn đường lấy link.

    Stale-while-revalidate: còn cache (dù vừa hết hạn) → trả NGAY rồi refresh
    ngầm. Chỉ chờ health-check khi CHƯA có cache lần đầu (hoặc force=True khi
    pre-warm nền). Nhờ vậy QR tới luôn dựng link tức thì, 0 chờ mạng.
    """
    now = time.monotonic()
    fresh = _live_mirror and (now - _live_mirror_ts) < DROP_MIRROR_TTL

    if force:
        return await _refresh_live_mirror(session)
    if fresh:
        return _live_mirror
    if _live_mirror:
        # Hết hạn nhưng còn cache cũ → trả ngay, làm mới phía sau.
        _spawn_refresh(session)
        return _live_mirror
    # Lần đầu chưa có gì → buộc chờ 1 lần (startup pre-warm thường đã lo trước).
    return await _refresh_live_mirror(session)


async def _resolve_source_url(
    qr_value: str,
    session: aiohttp.ClientSession,
    source_marker: str,
    max_hops: int,
) -> str | None:
    """Trả URL playstake nguồn cho QR.

    QR đã là link playstake → trả luôn. Nếu là link rút gọn (bit.ly…) →
    follow redirect (HEAD) tới khi gặp link playstake.
    """
    raw = qr_value if "://" in qr_value else "https://" + qr_value
    if source_marker in (urlparse(raw).netloc or "").lower():
        return raw

    if not qr_value.lower().startswith(("http://", "https://")):
        return None

    cur = qr_value
    timeout = aiohttp.ClientTimeout(total=5)
    try:
        for _ in range(max_hops):
            async with session.head(
                cur, allow_redirects=False, timeout=timeout
            ) as resp:
                if resp.status in _REDIRECT_CODES:
                    loc = resp.headers.get("Location")
                    if not loc:
                        break
                    cur = urljoin(cur, loc)
                    if source_marker in (urlparse(cur).netloc or "").lower():
                        return cur
                else:
                    break
    except Exception:
        pass
    return None


async def warm_connections(
    session: aiohttp.ClientSession,
    hosts: list[str] | None = None,
    interval: float = RESOLVE_WARM_INTERVAL,
) -> None:
    """Giữ ấm kết nối TLS tới host rút gọn (bit.ly...) bằng HEAD định kỳ.

    Nhờ keep-alive, kết nối nóng nằm sẵn trong pool của `session` → khi QR tới,
    bước resolve bit.ly chỉ tốn 1 RTT, không phải bắt tay TLS lại. Dùng CHUNG
    session với resolve_qr_link để kết nối được tái dùng.
    """
    hosts = hosts or RESOLVE_WARM_HOSTS
    if not hosts:
        return
    timeout = aiohttp.ClientTimeout(total=4)
    while True:
        for h in hosts:
            try:
                async with session.head(
                    f"https://{h}", allow_redirects=False, timeout=timeout
                ):
                    pass
            except Exception:
                pass
        await asyncio.sleep(interval)


async def resolve_qr_link(
    qr_value: str,
    session: aiohttp.ClientSession,
    source_marker: str = DROP_SOURCE_MARKER,
    max_hops: int = 5,
) -> str | None:
    """Resolve QR → link Stake trên domain cố định (mặc định stake.ceo).

    Trỏ THẲNG tới DROP_TARGET_DOMAIN, KHÔNG health-check sống/chết → nhanh nhất:
    1) Tìm link playstake nguồn (0 mạng nếu QR đã là link playstake; chỉ follow
       redirect khi QR là link rút gọn) — có cache.
    2) Tách <type>/<code> theo đúng công thức từng loại → ghép tức thì:
       https://<DROP_TARGET_DOMAIN>?<query>
    3) Loại lạ / không tách được → trả link playstake nguồn để mở thẳng.

    None nếu QR không phải link drop nhận diện được (caller ping QR gốc).
    """
    if not qr_value:
        return None

    src = _SRC_CACHE.get(qr_value)
    if src is None:
        src = await _resolve_source_url(
            qr_value, session, source_marker, max_hops
        )
        if src:
            _cache_put(qr_value, src)
    if not src:
        return None

    query = _build_query(src, source_marker)
    if not query:
        # Loại lạ / không tách được → mở thẳng trang nguồn (trang tự dựng đúng).
        return src

    # Trỏ thẳng domain cố định, khớp NGUYÊN VĂN playstake (không '/' trước '?').
    return f"https://{DROP_TARGET_DOMAIN}?{query}"
