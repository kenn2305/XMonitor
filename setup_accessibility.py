"""Lấy hCaptcha accessibility cookie (1 lần) — dùng cho auto-claim MIỄN PHÍ.

Chạy:  py setup_accessibility.py

Script sẽ:
  1. Mở browser → trang đăng ký accessibility của hCaptcha
  2. LO nhập email → hCaptcha gửi link verify
  3. LO click link trong email → browser nhận cookie
  4. Script tự lưu cookie vào sessions/hcaptcha_accessibility.json
  5. Xong! Auto-claim sẽ dùng cookie này để bypass captcha miễn phí.

Cookie hết hạn sau vài ngày → chạy lại script này để renew.
"""

import asyncio
import json
import sys
from pathlib import Path

# Setup path
if getattr(sys, "frozen", False):
    BASE_DIR = Path(sys.executable).parent
else:
    BASE_DIR = Path(__file__).resolve().parent

COOKIE_FILE = BASE_DIR / "sessions" / "hcaptcha_accessibility.json"


async def main():
    try:
        from playwright.async_api import async_playwright
    except ImportError:
        print("❌ Cần cài Playwright trước:")
        print("   pip install playwright")
        print("   playwright install chromium")
        sys.exit(1)

    print("=" * 60)
    print("🔓 SETUP hCaptcha Accessibility Cookie (MIỄN PHÍ)")
    print("=" * 60)
    print()
    print("Script sẽ mở browser → LO làm theo các bước sau:")
    print("  1. Nhập email vào form trên trang hCaptcha")
    print("  2. Vào email → click link verify từ hCaptcha")
    print("  3. Quay lại browser → chờ script tự bắt cookie")
    print()
    print("Cookie lưu xong → đóng browser → auto-claim sẽ dùng nó.")
    print()
    input("Nhấn Enter để mở browser...")

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=False)
        context = await browser.new_context()
        page = await context.new_page()

        # Mở trang đăng ký accessibility.
        await page.goto(
            "https://accounts.hcaptcha.com/verify_email?type=accessibility",
            wait_until="domcontentloaded",
        )

        print()
        print("🌐 Browser đã mở — làm theo hướng dẫn trên trang.")
        print("   Sau khi verify email xong, script sẽ tự bắt cookie.")
        print()
        print("⏳ Đang chờ cookie hc_accessibility...")

        # Poll cookies cho đến khi có hc_accessibility.
        cookie_value = None
        while not cookie_value:
            await asyncio.sleep(2)
            cookies = await context.cookies("https://accounts.hcaptcha.com")
            for c in cookies:
                if c["name"] == "hc_accessibility" and c.get("value"):
                    cookie_value = c["value"]
                    break
            # Cũng check trên domain hcaptcha.com.
            if not cookie_value:
                cookies = await context.cookies("https://hcaptcha.com")
                for c in cookies:
                    if c["name"] == "hc_accessibility" and c.get("value"):
                        cookie_value = c["value"]
                        break

        # Lưu cookie.
        COOKIE_FILE.parent.mkdir(parents=True, exist_ok=True)
        COOKIE_FILE.write_text(
            json.dumps({"cookie": cookie_value}, indent=2),
            encoding="utf-8",
        )

        await browser.close()

    print()
    print("=" * 60)
    print(f"✅ ĐÃ LƯU COOKIE → {COOKIE_FILE}")
    print("=" * 60)
    print()
    print("Giờ set trong .env:")
    print("   AUTO_CLAIM_ENABLED=1")
    print("   CAPTCHA_SERVICE=accessibility")
    print()
    print("Rồi chạy tool bình thường — captcha sẽ tự bypass miễn phí!")
    print()
    print("⚠️  Cookie hết hạn sau vài ngày.")
    print("    Khi claim lỗi → chạy lại: py setup_accessibility.py")


if __name__ == "__main__":
    asyncio.run(main())
