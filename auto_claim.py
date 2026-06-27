"""Auto-claim Stake bonus drop: solve hCaptcha + gọi GraphQL mutation.

Flow:
  1. Nhận drop code (từ QR đã resolve)
  2. Solve hCaptcha → nhận h-captcha-response token
  3. Gọi GraphQL mutation claimBonus trên domain Stake
  4. Trả kết quả (thành công / lỗi)

3 cách solve captcha:
  • accessibility  — MIỄN PHÍ, dùng hCaptcha accessibility cookie + Playwright
  • capsolver      — trả phí ~$1/1000 solve, nhanh 5-15s, không cần browser
  • 2captcha       — trả phí ~$3/1000 solve, ổn định 10-30s, không cần browser
"""

import asyncio
import json
import time
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import aiohttp

from config import (
    AUTO_CLAIM_ENABLED,
    BASE_DIR,
    CAPTCHA_SERVICE,
    CAPTCHA_API_KEY,
    HCAPTCHA_SITEKEY,
    DROP_TARGET_DOMAIN,
    STAKE_ACCESS_TOKEN,
)

# File lưu accessibility cookie (tự động tạo/đọc).
_ACC_COOKIE_FILE = BASE_DIR / "sessions" / "hcaptcha_accessibility.json"
# File lưu browser state (login session Stake) cho Playwright.
_BROWSER_STATE_FILE = BASE_DIR / "sessions" / "stake_browser_state.json"
from logger import setup_logger

log = setup_logger("auto_claim")

# ── GraphQL mutation ────────────────────────────────────────────────────────
# Dịch ngược từ JS bundle Stake — mutation claim bonus drop.
# Stake dùng nhiều tên mutation tuỳ phiên bản; thử lần lượt.
_CLAIM_MUTATIONS = [
    # Variant 1: claimBonus (phổ biến nhất)
    {
        "name": "ClaimBonus",
        "query": """
            mutation ClaimBonus($code: String!, $captcha: String!) {
                claimBonus(code: $code, captcha: $captcha) {
                    success
                    amount
                    currency
                    error
                    __typename
                }
            }
        """,
    },
    # Variant 2: claimBonusDrop
    {
        "name": "ClaimBonusDrop",
        "query": """
            mutation ClaimBonusDrop($code: String!, $captcha: String!) {
                claimBonusDrop(code: $code, captcha: $captcha) {
                    success
                    amount
                    currency
                    error
                    __typename
                }
            }
        """,
    },
    # Variant 3: redeemBonus
    {
        "name": "RedeemBonus",
        "query": """
            mutation RedeemBonus($code: String!, $captcha: String!) {
                redeemBonus(code: $code, captcha: $captcha) {
                    success
                    amount
                    currency
                    error
                    __typename
                }
            }
        """,
    },
]

_GRAPHQL_URL = "https://{domain}/_api/graphql"


# ── Captcha solving ─────────────────────────────────────────────────────────

async def _solve_capsolver(
    api_key: str,
    sitekey: str,
    page_url: str,
    timeout: float = 120,
) -> str | None:
    """Giải hCaptcha qua CapSolver API. Trả h-captcha-response token."""
    create_url = "https://api.capsolver.com/createTask"
    result_url = "https://api.capsolver.com/getTaskResult"
    payload = {
        "clientKey": api_key,
        "task": {
            "type": "HCaptchaTaskProxyLess",
            "websiteURL": page_url,
            "websiteKey": sitekey,
        },
    }
    async with aiohttp.ClientSession() as session:
        async with session.post(create_url, json=payload) as resp:
            data = await resp.json()
        if data.get("errorId", 1) != 0:
            log.error(f"CapSolver createTask lỗi: {data.get('errorDescription')}")
            return None
        task_id = data.get("taskId")
        if not task_id:
            log.error("CapSolver không trả taskId")
            return None
        log.info(f"CapSolver task tạo: {task_id} — đang chờ solve...")

        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            await asyncio.sleep(3)
            async with session.post(
                result_url,
                json={"clientKey": api_key, "taskId": task_id},
            ) as resp:
                result = await resp.json()
            status = result.get("status")
            if status == "ready":
                token = (result.get("solution") or {}).get("gRecaptchaResponse")
                if token:
                    log.info(f"CapSolver solved ({time.monotonic() - deadline + timeout:.1f}s)")
                    return token
                log.error("CapSolver solved nhưng không có token")
                return None
            if result.get("errorId", 0) != 0:
                log.error(f"CapSolver lỗi: {result.get('errorDescription')}")
                return None
        log.error("CapSolver timeout")
        return None


async def _solve_2captcha(
    api_key: str,
    sitekey: str,
    page_url: str,
    timeout: float = 120,
) -> str | None:
    """Giải hCaptcha qua 2Captcha API. Trả h-captcha-response token."""
    create_url = "https://2captcha.com/in.php"
    result_url = "https://2captcha.com/res.php"
    params = {
        "key": api_key,
        "method": "hcaptcha",
        "sitekey": sitekey,
        "pageurl": page_url,
        "json": "1",
    }
    async with aiohttp.ClientSession() as session:
        async with session.post(create_url, data=params) as resp:
            data = await resp.json()
        if data.get("status") != 1:
            log.error(f"2Captcha create lỗi: {data.get('request')}")
            return None
        task_id = data["request"]
        log.info(f"2Captcha task tạo: {task_id} — đang chờ solve...")

        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            await asyncio.sleep(5)
            async with session.get(
                result_url,
                params={
                    "key": api_key,
                    "action": "get",
                    "id": task_id,
                    "json": "1",
                },
            ) as resp:
                result = await resp.json()
            if result.get("status") == 1:
                token = result.get("request")
                log.info(f"2Captcha solved ({time.monotonic() - deadline + timeout:.1f}s)")
                return token
            if result.get("request") not in ("CAPCHA_NOT_READY",):
                log.error(f"2Captcha lỗi: {result.get('request')}")
                return None
        log.error("2Captcha timeout")
        return None


# ── Free: hCaptcha Accessibility Cookie + Playwright ────────────────────────

def _load_acc_cookie() -> str | None:
    """Đọc accessibility cookie đã lưu."""
    if _ACC_COOKIE_FILE.exists():
        try:
            data = json.loads(_ACC_COOKIE_FILE.read_text(encoding="utf-8"))
            return data.get("cookie")
        except Exception:
            pass
    return None


def save_accessibility_cookie(cookie_value: str) -> None:
    """Lưu accessibility cookie (gọi từ CLI hoặc script setup)."""
    _ACC_COOKIE_FILE.parent.mkdir(parents=True, exist_ok=True)
    _ACC_COOKIE_FILE.write_text(
        json.dumps({"cookie": cookie_value}, indent=2),
        encoding="utf-8",
    )
    log.info(f"Đã lưu accessibility cookie → {_ACC_COOKIE_FILE}")


async def _solve_accessibility(
    page_url: str,
    sitekey: str,
    timeout: float = 60,
) -> str | None:
    """Solve hCaptcha MIỄN PHÍ bằng accessibility cookie + Playwright.

    Flow:
      1. Mở trang Stake trong headless browser (có login session)
      2. Set cookie hc_accessibility → hCaptcha tự pass không hiện challenge
      3. Chờ h-captcha-response textarea có giá trị
      4. Trả token

    Cần:
      - pip install playwright && playwright install chromium
      - Accessibility cookie (lấy 1 lần, xem hướng dẫn trong .env.example)
      - Login session Stake (lưu tự động sau lần đầu)
    """
    acc_cookie = _load_acc_cookie()
    if not acc_cookie:
        log.error(
            "Chưa có hCaptcha accessibility cookie. "
            "Chạy: py setup_accessibility.py (hoặc set thủ công trong "
            f"{_ACC_COOKIE_FILE})"
        )
        return None

    try:
        from playwright.async_api import async_playwright
    except ImportError:
        log.error(
            "Cần cài Playwright cho mode free: "
            "pip install playwright && playwright install chromium"
        )
        return None

    log.info("Accessibility mode: mở headless browser...")
    started = time.monotonic()

    async with async_playwright() as pw:
        launch_args = {
            "headless": True,
            "args": ["--disable-blink-features=AutomationControlled"],
        }

        # Dùng login state đã lưu (nếu có) để khỏi đăng nhập lại.
        context_args = {
            "user_agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/125.0.0.0 Safari/537.36"
            ),
        }
        if _BROWSER_STATE_FILE.exists():
            context_args["storage_state"] = str(_BROWSER_STATE_FILE)

        browser = await pw.chromium.launch(**launch_args)
        context = await browser.new_context(**context_args)

        # Inject accessibility cookie cho mọi domain hcaptcha.
        await context.add_cookies([
            {
                "name": "hc_accessibility",
                "value": acc_cookie,
                "domain": ".hcaptcha.com",
                "path": "/",
                "httpOnly": False,
                "secure": True,
                "sameSite": "None",
            },
        ])

        page = await context.new_page()
        token = None

        try:
            # Mở trang Stake với drop param.
            await page.goto(page_url, wait_until="domcontentloaded", timeout=30000)
            log.info(f"Trang đã load — chờ hCaptcha auto-pass...")

            # Chờ textarea h-captcha-response có giá trị (captcha đã pass).
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                # Thử tìm token trong textarea (cách phổ biến nhất).
                token = await page.evaluate("""
                    () => {
                        // Cách 1: textarea trực tiếp trên trang.
                        const ta = document.querySelector(
                            'textarea[name="h-captcha-response"]'
                        );
                        if (ta && ta.value) return ta.value;

                        // Cách 2: tìm trong iframe hcaptcha.
                        const iframes = document.querySelectorAll(
                            'iframe[src*="hcaptcha"]'
                        );
                        for (const f of iframes) {
                            try {
                                const doc = f.contentDocument;
                                if (!doc) continue;
                                const t = doc.querySelector(
                                    'textarea[name="h-captcha-response"]'
                                );
                                if (t && t.value) return t.value;
                            } catch(e) {}
                        }

                        // Cách 3: tìm input ẩn có tên liên quan.
                        const inputs = document.querySelectorAll(
                            'input[name*="captcha"], input[name*="hcaptcha"]'
                        );
                        for (const inp of inputs) {
                            if (inp.value && inp.value.length > 50)
                                return inp.value;
                        }

                        return null;
                    }
                """)
                if token:
                    break
                await asyncio.sleep(1)

            # Lưu lại browser state (login cookies) cho lần sau.
            try:
                await context.storage_state(path=str(_BROWSER_STATE_FILE))
            except Exception:
                pass

        except Exception as exc:
            log.error(f"Playwright lỗi: {exc}")
        finally:
            await browser.close()

    if token:
        elapsed = time.monotonic() - started
        log.info(f"Accessibility solved MIỄN PHÍ ({elapsed:.1f}s)")
        return token

    log.error("Accessibility: không lấy được captcha token (cookie hết hạn?)")
    return None


async def solve_hcaptcha(
    page_url: str,
    sitekey: str | None = None,
) -> str | None:
    """Giải hCaptcha bằng service đã cấu hình. Trả token hoặc None.

    Service:
      accessibility / free  → miễn phí, cần Playwright + accessibility cookie
      capsolver              → trả phí, cần CAPTCHA_API_KEY
      2captcha / twocaptcha  → trả phí, cần CAPTCHA_API_KEY
    """
    sitekey = sitekey or HCAPTCHA_SITEKEY
    service = (CAPTCHA_SERVICE or "").lower()

    if service in ("accessibility", "free", "acc"):
        return await _solve_accessibility(page_url, sitekey)

    # Các service trả phí cần API key.
    if not CAPTCHA_API_KEY:
        log.error("CAPTCHA_API_KEY chưa set — không thể auto-claim")
        return None

    if service == "capsolver":
        return await _solve_capsolver(CAPTCHA_API_KEY, sitekey, page_url)
    elif service in ("2captcha", "twocaptcha"):
        return await _solve_2captcha(CAPTCHA_API_KEY, sitekey, page_url)
    else:
        log.error(
            f"CAPTCHA_SERVICE không hỗ trợ: {service!r} "
            f"(dùng: accessibility / capsolver / 2captcha)"
        )
        return None


# ── GraphQL claim ───────────────────────────────────────────────────────────

def _extract_drop_code(url: str) -> str | None:
    """Tách drop code từ URL đã resolve: https://stake.ceo?drop=ABC → ABC."""
    try:
        parsed = urlparse(url if "://" in url else f"https://{url}")
        params = parse_qs(parsed.query)
        # Thử lần lượt các param name có thể chứa code.
        for key in ("drop", "bonus", "promo", "code"):
            values = params.get(key)
            if values and values[0]:
                return values[0]
    except Exception:
        pass
    return None


async def _call_graphql(
    domain: str,
    mutation: dict,
    code: str,
    captcha_token: str,
    access_token: str,
) -> dict | None:
    """Gọi 1 mutation lên GraphQL Stake. Trả response dict hoặc None nếu lỗi."""
    url = _GRAPHQL_URL.format(domain=domain)
    payload = {
        "query": mutation["query"],
        "variables": {"code": code, "captcha": captcha_token},
    }
    headers = {
        "content-type": "application/json",
        "x-access-token": access_token,
        "origin": f"https://{domain}",
        "referer": f"https://{domain}/",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/125.0.0.0 Safari/537.36"
        ),
    }
    timeout = aiohttp.ClientTimeout(total=15)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                url, json=payload, headers=headers, timeout=timeout
            ) as resp:
                data = await resp.json()
                if resp.status != 200:
                    log.warning(
                        f"GraphQL HTTP {resp.status} ({mutation['name']}): "
                        f"{str(data)[:200]}"
                    )
                    return None
                return data
    except Exception as exc:
        log.warning(f"GraphQL lỗi ({mutation['name']}): {exc}")
        return None


async def claim_drop(
    drop_url: str,
    domain: str | None = None,
    access_token: str | None = None,
) -> dict:
    """Auto-claim drop: solve captcha → gọi GraphQL → trả kết quả.

    Trả dict:
      {"success": True, "amount": "1.00", "currency": "USD", "mutation": "..."}
      {"success": False, "error": "...", "stage": "captcha|graphql|extract"}
    """
    started = time.monotonic()
    domain = domain or DROP_TARGET_DOMAIN
    access_token = access_token or STAKE_ACCESS_TOKEN

    if not access_token:
        return {"success": False, "error": "STAKE_ACCESS_TOKEN chưa set", "stage": "config"}

    # 1. Tách drop code từ URL.
    code = _extract_drop_code(drop_url)
    if not code:
        return {"success": False, "error": f"Không tách được code từ {drop_url}", "stage": "extract"}
    log.info(f"Drop code: {code} | domain: {domain}")

    # 2. Solve hCaptcha.
    page_url = f"https://{domain}/?drop={code}"
    captcha_token = await solve_hcaptcha(page_url)
    if not captcha_token:
        return {"success": False, "error": "Solve captcha thất bại", "stage": "captcha"}
    captcha_time = time.monotonic() - started
    log.info(f"Captcha solved trong {captcha_time:.1f}s — gọi claim...")

    # 3. Thử lần lượt các mutation variant.
    for mutation in _CLAIM_MUTATIONS:
        data = await _call_graphql(domain, mutation, code, captcha_token, access_token)
        if not data:
            continue

        # Tìm kết quả trong response (tên key thay đổi theo mutation).
        result = None
        if "data" in data:
            for key in ("claimBonus", "claimBonusDrop", "redeemBonus"):
                if data["data"] and key in data["data"]:
                    result = data["data"][key]
                    break

        if result is None:
            # Mutation này không đúng hoặc lỗi GraphQL → thử variant tiếp.
            errors = data.get("errors", [])
            if errors:
                err_msg = errors[0].get("message", "")
                # Nếu lỗi là "unknown mutation" → thử variant khác.
                if "Cannot query field" in err_msg or "Unknown" in err_msg:
                    continue
                # Lỗi khác (rate limit, auth...) → báo luôn.
                return {
                    "success": False,
                    "error": err_msg,
                    "stage": "graphql",
                    "mutation": mutation["name"],
                }
            continue

        total_time = time.monotonic() - started
        if result.get("success"):
            log.info(
                f"✅ CLAIM THÀNH CÔNG: {result.get('amount')} {result.get('currency')} "
                f"({mutation['name']}) | tổng {total_time:.1f}s"
            )
            return {
                "success": True,
                "amount": result.get("amount", "?"),
                "currency": result.get("currency", "?"),
                "mutation": mutation["name"],
                "time": round(total_time, 2),
            }
        else:
            error = result.get("error") or "Unknown error"
            log.warning(f"❌ Claim thất bại: {error} ({mutation['name']})")
            return {
                "success": False,
                "error": error,
                "stage": "claim",
                "mutation": mutation["name"],
                "time": round(total_time, 2),
            }

    return {
        "success": False,
        "error": "Không mutation nào hoạt động — Stake có thể đã đổi API",
        "stage": "graphql",
    }
