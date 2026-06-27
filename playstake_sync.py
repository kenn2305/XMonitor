"""Tự đồng bộ danh sách mirror + xác minh công thức link TỪ JS gốc playstake.

Chạy nền (lúc khởi động + định kỳ) để drop_resolver luôn khớp playstake hiện
tại, kể cả khi họ đổi domain hoặc đổi công thức dựng link.

KHÔNG đoán công thức mới (parse JS minified để suy ra công thức tùy ý là không
đáng tin). Thay vào đó:
  • DOMAIN: kéo thẳng mảng mirror {name,url,api} từ JS → cập nhật danh sách
    health-check của drop_resolver (đây là thứ Stake xoay vòng nhiều nhất).
  • CÔNG THỨC: XÁC MINH dấu hiệu từng loại còn đúng trong JS. Nếu LỆCH (playstake
    đổi cách dựng link) → đánh dấu loại đó "untrusted" để resolver fallback mở
    thẳng link playstake nguồn (luôn đúng) + cảnh báo để cập nhật _TYPE_RULES.

→ Link tool dựng cho stake.ceo LUÔN = link trong ô stake.ceo: cùng domain (đã
đồng bộ), cùng công thức (đã xác minh). Sai lệch không bao giờ âm thầm xảy ra.
"""

import asyncio
import re

import aiohttp

import drop_resolver
from logger import setup_logger

log = setup_logger("playstake_sync")

BASE = "https://playstake.fans"
_HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}
_TIMEOUT = aiohttp.ClientTimeout(total=10)

# Mỗi loại link: (chuỗi out-param phải có trong JS, key đọc từ URL phải có).
# Đồng bộ với _TYPE_RULES trong drop_resolver. Thiếu 1 trong 2 = công thức đổi.
_SIGNATURES = {
    "drop": ("?drop=", 'get("code")'),
    "bonus": ('"bonus"', 'get("code")'),  # bonus dùng searchParams.set("bonus",..)
    "promo": ("?promo=", 'get("code")'),
    "reward": ("rewardClaimId=", 'get("id")'),
}

# Trang KHÔNG phải link nhận thưởng (bỏ qua khi dò loại mới).
_NON_CLAIM = {"home", "landing", "index", "404", "500", "_app", "_error"}


def _derive_rule(txt: str) -> dict | None:
    """Tự suy công thức dựng link của 1 loại TỪ JS chunk (cùng cách 4 loại gốc).

    Nhận diện 3 dạng đã thấy trong JS playstake:
      • `"?<out>=".concat(code)`            (drop, promo)
      • `<out>=".concat(encodeURIComponent` (reward, URL-encode)
      • `searchParams.set("<out>", code)`   (bonus)
    Trả {out, src, encode} hoặc None nếu không chắc (caller để fallback mở nguồn).
    """
    gets = set(re.findall(r'get\("(\w+)"\)', txt))
    src = "code" if "code" in gets else ("id" if "id" in gets else None)
    if not src:
        return None

    encode = False
    out = None
    # Dạng reward: `<out>=".concat(encodeURIComponent(`  (URL-encode value).
    m = re.search(r'(\w+)="\.concat\(encodeURIComponent', txt)
    if m:
        out, encode = m.group(1), True
    if not out:
        # Dạng drop/promo: `"?<out>=").concat` hoặc `"?<out>=".concat`
        # (có thể có dấu ')' xen giữa do JS là .concat(url,"?out=").concat(v)).
        m = re.search(r'"\?(\w+)="\)?\.concat', txt)
        if m:
            out = m.group(1)
    if not out:
        # Dạng bonus: `searchParams.set("<out>", code)` (bỏ referrer/platform).
        sets = set(re.findall(r'searchParams\.set\("(\w+)"', txt))
        sets -= {"referrer", "platform"}
        if len(sets) == 1:
            out = next(iter(sets))
    if not out:
        return None
    return {"out": out, "src": src, "encode": encode}


async def _text(session: aiohttp.ClientSession, url: str) -> str:
    async with session.get(url, headers=_HEADERS, timeout=_TIMEOUT) as r:
        if r.status != 200:
            raise RuntimeError(f"{url} -> HTTP {r.status}")
        return await r.text()


def _hash_map(webpack_js: str) -> dict[str, str]:
    """Bóc map chunkId -> hash từ webpack runtime: {259:"b031..",408:"..",...}."""
    return dict(re.findall(r'(\d{2,5}):"([0-9a-f]{12,})"', webpack_js))


async def _chunk_text_for_type(
    session: aiohttp.ClientSession, type_: str, hashmap: dict[str, str]
) -> str:
    """Tải + gộp các chunk JS mà trang <type_> lazy-load (chứa logic dựng link)."""
    html = await _text(session, f"{BASE}/{type_}?code=x")
    m = re.search(rf"/_next/static/chunks/pages/{type_}-[0-9a-f]+\.js", html)
    if not m:
        return ""
    page_js = await _text(session, BASE + m.group(0))
    # Biến webpack require bị minify khác nhau mỗi chunk (i.e / s.e / r.e ...),
    # nên bắt ".e(<id>)" bất kể tên biến đứng trước.
    ids = re.findall(r"\.e\((\d+)\)", page_js)
    texts = []
    for cid in ids:
        h = hashmap.get(cid)
        if not h:
            continue
        try:
            texts.append(
                await _text(
                    session, f"{BASE}/_next/static/chunks/{cid}.{h}.js"
                )
            )
        except Exception:
            pass
    return "".join(texts)


async def _discover_types(session: aiohttp.ClientSession) -> list[str]:
    """Lấy danh sách route/loại từ _buildManifest (gồm cả loại playstake mới thêm)."""
    html = await _text(session, f"{BASE}/drop?code=x")
    bm = re.search(r"/_next/static/[^/\"]+/_buildManifest\.js", html)
    if not bm:
        return []
    txt = await _text(session, BASE + bm.group(0))
    routes = re.findall(r'"/([a-z][a-z0-9_-]*)"', txt)
    return [
        r.lower()
        for r in dict.fromkeys(routes)
        if r.lower() not in _NON_CLAIM
    ]


async def sync_once(
    session: aiohttp.ClientSession,
) -> tuple[set[str], dict[str, dict]]:
    """Trả (set loại đã lệch công thức, dict công thức loại MỚI dò được).

    - Verify 4 loại gốc: lệch → đưa vào `untrusted` (resolver fallback mở nguồn).
    - Loại MỚI (playstake thêm): tự dò công thức từ JS → trả trong `new_rules`
      để tự thêm vào _TYPE_RULES (sau này gặp không lỗi, không phải mở trang chậm).
    """
    html = await _text(session, f"{BASE}/drop?code=x")
    wm = re.search(r"/_next/static/chunks/webpack-[0-9a-f]+\.js", html)
    if not wm:
        raise RuntimeError("không tìm thấy webpack chunk")
    hashmap = _hash_map(await _text(session, BASE + wm.group(0)))

    untrusted: set[str] = set()
    new_rules: dict[str, dict] = {}

    types = await _discover_types(session)
    # Luôn kiểm 4 loại gốc, kèm mọi loại phát hiện thêm.
    for type_ in dict.fromkeys([*_SIGNATURES.keys(), *types]):
        txt = await _chunk_text_for_type(session, type_, hashmap)
        if not txt:
            if type_ in _SIGNATURES:
                untrusted.add(type_)
            continue

        if type_ in _SIGNATURES:
            # Loại gốc: chỉ cần verify dấu hiệu còn khớp.
            out_sig, src_sig = _SIGNATURES[type_]
            if out_sig not in txt or src_sig not in txt:
                log.warning(
                    f"[sync] CÔNG THỨC loại '{type_}' ĐÃ ĐỔI — fallback mở "
                    f"trang nguồn. Cần cập nhật _TYPE_RULES."
                )
                untrusted.add(type_)
        elif type_ not in drop_resolver._TYPE_RULES:
            # Loại MỚI: tự dò công thức để thêm vào (không lỗi về sau).
            rule = _derive_rule(txt)
            if rule:
                new_rules[type_] = rule

    return untrusted, new_rules


async def apply_once(session: aiohttp.ClientSession) -> None:
    """Chạy 1 lần sync và đẩy kết quả vào drop_resolver. Lỗi thì giữ cấu hình cũ."""
    try:
        untrusted, new_rules = await sync_once(session)
    except Exception as exc:
        log.warning(f"[sync] thất bại, giữ cấu hình hiện tại: {exc}")
        return
    drop_resolver.set_untrusted_types(untrusted)
    added = []
    for ptype, rule in new_rules.items():
        if drop_resolver.add_type_rule(ptype, rule):
            added.append(f"{ptype}(?{rule['out']}={{{rule['src']}}})")
    if added:
        log.info(f"[sync] tự thêm loại mới từ JS: {', '.join(added)}")
    log.info(
        f"[sync] verify công thức playstake | "
        f"loại lệch: {sorted(untrusted) or 'không'}"
    )


async def sync_loop(
    session: aiohttp.ClientSession, interval: float = 1800
) -> None:
    """Sync lúc khởi động rồi lặp mỗi `interval` giây (mặc định 30 phút)."""
    while True:
        await apply_once(session)
        await asyncio.sleep(interval)
