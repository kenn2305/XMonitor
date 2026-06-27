# ─── downloader.py ───────────────────────────────────────────────────────────
# Async image downloader — download nhiều ảnh song song, retry tự động.

import asyncio
from dataclasses import dataclass
from pathlib import Path
from typing import Awaitable, Callable, List, Tuple

import aiohttp
import aiofiles

from config import (
    DOWNLOAD_DIR,
    DOWNLOAD_TIMEOUT,
    MAX_CONCURRENT_DOWNLOADS,
    TWIMG_FAST_NAME,
    TWIMG_IMAGE_NAME,
)
from logger import setup_logger
from qr_scanner import (
    QRScanResult,
    scan_qr_bottom_right_bytes,
    scan_qr_bottom_right_file,
    warm_up_qr_decoder,
)

log = setup_logger("downloader")
QRCallback = Callable[[list[str]], Awaitable[None]]


@dataclass
class DownloadResult:
    ok: bool
    path: Path | None = None
    qr_values: list[str] | None = None
    qr_scan: QRScanResult | None = None


class ImageDownloader:
    """Async downloader với semaphore giới hạn concurrency."""

    def __init__(self):
        self._semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOWNLOADS)
        self._session:  aiohttp.ClientSession | None = None
        warm_up_qr_decoder()

    # ─────────────────────────────────────────────────────── session ─────────

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(total=DOWNLOAD_TIMEOUT)
            # Keep-alive connections to pbs.twimg.com so repeated tweets reuse
            # warm TCP/TLS instead of re-handshaking each time.
            connector = aiohttp.TCPConnector(
                limit=MAX_CONCURRENT_DOWNLOADS * 2,
                ttl_dns_cache=300,
                enable_cleanup_closed=True,
                force_close=False,
            )
            self._session = aiohttp.ClientSession(
                timeout=timeout,
                connector=connector,
                headers={
                    "User-Agent": (
                        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                        "AppleWebKit/537.36 Chrome/125.0.0.0 Safari/537.36"
                    )
                },
            )
        return self._session

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()

    # ─────────────────────────────────────────────────────── public ──────────

    async def download_all(
        self,
        urls: List[str],
        username: str,
        tweet_id: str,
    ) -> Tuple[int, int]:
        """Download toàn bộ ảnh trong 1 tweet. Trả về (success, failed)."""
        success, failed, _qr_values = await self.download_all_with_qr(
            urls=urls,
            username=username,
            tweet_id=tweet_id,
        )
        return success, failed

    async def download_all_with_qr(
        self,
        urls: List[str],
        username: str,
        tweet_id: str,
        on_qr: QRCallback | None = None,
    ) -> Tuple[int, int, list[str]]:
        """Download images and scan QR values from the bottom-right corner."""
        if not urls:
            return 0, 0, []

        # Tạo thư mục theo username
        save_dir = DOWNLOAD_DIR / username
        save_dir.mkdir(parents=True, exist_ok=True)

        tasks = [
            self._download_one(url, save_dir, tweet_id, idx, on_qr=on_qr)
            for idx, url in enumerate(urls)
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        success = sum(
            1 for r in results
            if isinstance(r, DownloadResult) and r.ok
        )
        failed = len(results) - success
        qr_values = _unique_qr_values(
            value
            for result in results
            if isinstance(result, DownloadResult) and result.qr_values
            for value in result.qr_values
        )
        return success, failed, qr_values

    # ─────────────────────────────────────────────────────── internal ────────

    async def _download_one(
        self,
        url: str,
        save_dir: Path,
        tweet_id: str,
        index: int,
        retries: int = 3,
        on_qr: QRCallback | None = None,
    ) -> DownloadResult:
        """Download 1 URL, retry tối đa `retries` lần."""
        async with self._semaphore:
            for attempt in range(1, retries + 1):
                try:
                    return await self._fetch_and_save(
                        url,
                        save_dir,
                        tweet_id,
                        index,
                        on_qr=on_qr,
                    )
                except asyncio.TimeoutError:
                    log.warning(f"Timeout [{attempt}/{retries}]: {url}")
                except aiohttp.ClientError as e:
                    log.warning(f"HTTP error [{attempt}/{retries}]: {e} — {url}")
                except Exception as e:
                    log.error(f"Lỗi không xác định [{attempt}/{retries}]: {e} — {url}")

                if attempt < retries:
                    # Short backoff — image fetches are latency-sensitive.
                    await asyncio.sleep(0.5 * attempt)

            log.error(f"Download thất bại hoàn toàn sau {retries} lần: {url}")
            return DownloadResult(ok=False)

    async def _fetch_and_save(
        self,
        url: str,
        save_dir: Path,
        tweet_id: str,
        index: int,
        on_qr: QRCallback | None = None,
    ) -> DownloadResult:
        session = await self._get_session()
        is_twimg = "pbs.twimg.com/media" in url
        filename = save_dir / f"{tweet_id}_{index}.jpg"

        # Đã có file → chỉ scan lại, khỏi tải.
        if filename.exists():
            scan = await asyncio.to_thread(scan_qr_bottom_right_file, filename)
            await _emit_qr(on_qr, scan.values)
            _log_qr_scan(filename, scan)
            return DownloadResult(
                ok=True, path=filename, qr_values=scan.values, qr_scan=scan
            )

        if is_twimg:
            # ── SMALL-FIRST: tải bản nhỏ trước (ít bytes, nhanh nhất), scan QR
            #    rồi ping NGAY nếu thấy. Đây là đường nhanh nhất tới link QR.
            data = await self._fetch_bytes(
                session, _twimg_download_url(url, TWIMG_FAST_NAME)
            )
            scan = await asyncio.to_thread(scan_qr_bottom_right_bytes, data)
            if scan.values:
                await _emit_qr(on_qr, scan.values)  # ping trước khi ghi đĩa
                await self._save_bytes(filename, data)
                log.info(
                    f"[green]✓[/green] (small-first) [cyan]{filename.name}"
                    f"[/cyan] ({len(data)//1024} KB)"
                )
                _log_qr_scan(filename, scan)
                return DownloadResult(
                    ok=True, path=filename, qr_values=scan.values, qr_scan=scan
                )
            # Bản nhỏ không thấy QR → tải bản lớn hơn rồi scan lại cho chắc.
            data = await self._fetch_bytes(
                session, _twimg_download_url(url, TWIMG_IMAGE_NAME)
            )
            scan = await asyncio.to_thread(scan_qr_bottom_right_bytes, data)
            await _emit_qr(on_qr, scan.values)
            await self._save_bytes(filename, data)
            log.info(
                f"[green]✓[/green] (fallback {TWIMG_IMAGE_NAME}) "
                f"[cyan]{filename.name}[/cyan] ({len(data)//1024} KB)"
            )
            _log_qr_scan(filename, scan)
            return DownloadResult(
                ok=True, path=filename, qr_values=scan.values, qr_scan=scan
            )

        # URL không phải twimg → tải 1 lần như cũ.
        data = await self._fetch_bytes(session, url)
        scan = await asyncio.to_thread(scan_qr_bottom_right_bytes, data)
        await _emit_qr(on_qr, scan.values)
        await self._save_bytes(filename, data)
        log.info(
            f"[green]✓[/green] Lưu: [cyan]{filename}[/cyan] "
            f"({len(data)//1024} KB)"
        )
        _log_qr_scan(filename, scan)
        return DownloadResult(
            ok=True, path=filename, qr_values=scan.values, qr_scan=scan
        )

    async def _fetch_bytes(
        self, session: aiohttp.ClientSession, dl_url: str
    ) -> bytes:
        async with session.get(dl_url) as resp:
            if resp.status != 200:
                raise aiohttp.ClientError(f"HTTP {resp.status}")
            return await resp.read()

    async def _save_bytes(self, filename: Path, data: bytes) -> None:
        async with aiofiles.open(filename, "wb") as f:
            await f.write(data)


# ─── helper ──────────────────────────────────────────────────────────────────

def _ext_from_content_type(content_type: str) -> str:
    """Suy ra extension từ Content-Type header."""
    ct = content_type.split(";")[0].strip()
    mapping = {
        "image/jpeg": ".jpg",
        "image/png":  ".png",
        "image/gif":  ".gif",
        "image/webp": ".webp",
    }
    return mapping.get(ct, ".jpg")


def _twimg_download_url(url: str, name: str | None = None) -> str:
    if "pbs.twimg.com/media" not in url:
        return url
    base = url.split("?", 1)[0]
    return f"{base}?format=jpg&name={name or TWIMG_IMAGE_NAME}"


async def _emit_qr(
    callback: QRCallback | None,
    qr_values: list[str] | None,
) -> None:
    if not callback or not qr_values:
        return
    try:
        await callback(qr_values)
    except Exception as exc:
        log.warning(f"QR callback lỗi: {exc}")


def _log_qr_scan(filename: Path, scan: QRScanResult) -> None:
    if scan.values:
        joined = " | ".join(scan.values)
        log.info(
            f"[bold green]QR[/bold green] {filename.name}: "
            f"{joined} ({scan.region}, {scan.duration_ms:.0f}ms)"
        )
    else:
        log.debug(
            f"QR không thấy: {filename.name} "
            f"({scan.region}, {scan.duration_ms:.0f}ms)"
        )


def _unique_qr_values(values) -> list[str]:
    seen: set[str] = set()
    output: list[str] = []
    for value in values:
        if not value or value in seen:
            continue
        seen.add(value)
        output.append(value)
    return output


def extract_image_urls(tweet) -> List[str]:
    """Lấy tất cả URL ảnh từ 1 tweet object của twikit."""
    urls: List[str] = []
    try:
        media_list = getattr(tweet, "media", None) or []
        for media in media_list:
            media_type = getattr(media, "type", "")
            if media_type == "photo":
                url = getattr(media, "media_url_https", None)
                if url:
                    urls.append(url)
        # Fallback: card có ảnh preview
        if not urls:
            card = getattr(tweet, "card", None)
            if card:
                for k, v in vars(card).items():
                    if isinstance(v, str) and v.startswith("http") and "twimg.com" in v:
                        urls.append(v)
                        break
    except Exception as e:
        log.debug(f"extract_image_urls error: {e}")
    return urls
