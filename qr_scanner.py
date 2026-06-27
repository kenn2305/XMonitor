"""Fast QR scanner optimized for QR codes near the bottom-right corner.

Speed strategy:
  * Decode the JPEG straight to GRAYSCALE once — QR is black/white, so grayscale
    is faster to decode and every downstream op stays single-channel.
  * Try zxing-cpp FIRST (fastest, and best at QR-with-center-logo), fall back to
    OpenCV only when it misses.
  * Crop the bottom-right corner first (where the target QR lives); full-image
    work only runs as an opt-in fallback.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

import cv2
import numpy as np
try:
    import zxingcpp
except ImportError:  # pragma: no cover - optional fallback
    zxingcpp = None

from config import QR_FULL_FALLBACK
from logger import setup_logger

log = setup_logger("qr")


@dataclass(frozen=True)
class QRScanResult:
    values: list[str]
    duration_ms: float
    region: str


_DETECTOR = cv2.QRCodeDetector()
_WARMED_UP = False


def scan_qr_bottom_right_bytes(data: bytes) -> QRScanResult:
    """Decode QR values, trying the bottom-right region before full image."""
    started = time.perf_counter()
    arr = np.frombuffer(data, dtype=np.uint8)
    # Grayscale decode: QR needs no color, and this is faster + keeps every
    # later step single-channel.
    image = cv2.imdecode(arr, cv2.IMREAD_GRAYSCALE)
    if image is None:
        return QRScanResult([], _elapsed_ms(started), "decode-failed")
    return _scan_image(image, started)


def scan_qr_bottom_right_file(path: Path) -> QRScanResult:
    try:
        return scan_qr_bottom_right_bytes(path.read_bytes())
    except OSError as exc:
        log.debug(f"Không đọc được ảnh để scan QR: {path} ({exc})")
        return QRScanResult([], 0.0, "read-failed")


def warm_up_qr_decoder() -> None:
    """Warm OpenCV/ZXing paths so the first real QR scan is not cold."""
    global _WARMED_UP
    if _WARMED_UP:
        return
    _WARMED_UP = True
    try:
        if hasattr(cv2, "QRCodeEncoder_create"):
            encoder = cv2.QRCodeEncoder_create()
            qr = encoder.encode("warmup")
            if qr.ndim == 3:
                qr = cv2.cvtColor(qr, cv2.COLOR_BGR2GRAY)
            canvas = np.full((220, 220), 255, dtype=np.uint8)
            qr = cv2.resize(qr, (150, 150), interpolation=cv2.INTER_NEAREST)
            canvas[60:210, 60:210] = qr
            _scan_image(canvas, time.perf_counter())
        elif zxingcpp is not None:
            zxingcpp.read_barcodes(np.full((16, 16), 255, dtype=np.uint8))
    except Exception:
        pass


def _scan_image(image: np.ndarray, started: float) -> QRScanResult:
    """`image` is a single-channel (grayscale) array."""
    h, w = image.shape[:2]

    # Fast path: the QR is at the bottom-right.  The crops include generous
    # margins so a QR near, but not exactly touching, the corner still lands in
    # the ROI.  Only the first (smallest) crop runs the expensive deep passes.
    regions: list[tuple[str, np.ndarray, bool]] = [
        ("bottom-right-38%", _crop_bottom_right(image, 0.38), True),
        ("bottom-right-55%", _crop_bottom_right(image, 0.55), False),
        ("bottom-right-72%", _crop_bottom_right(image, 0.72), False),
    ]

    # If the image itself is small, a full scan is cheap and helps robustness.
    if QR_FULL_FALLBACK and max(w, h) <= 1400:
        regions.append(("full", image, False))

    for name, region, deep in regions:
        values = _decode_region(region, deep=deep)
        if values:
            return QRScanResult(values, _elapsed_ms(started), name)

    if not QR_FULL_FALLBACK:
        return QRScanResult([], _elapsed_ms(started), "bottom-right-not-found")

    # Last-resort full scan for large images. Usually avoided.
    values = _decode_region(image, deep=False)
    region = "full-fallback" if values else "not-found"
    return QRScanResult(values, _elapsed_ms(started), region)


def _crop_bottom_right(image: np.ndarray, ratio: float) -> np.ndarray:
    h, w = image.shape[:2]
    x0 = max(0, int(w * (1.0 - ratio)))
    y0 = max(0, int(h * (1.0 - ratio)))
    return image[y0:h, x0:w]


def _decode_region(region: np.ndarray, deep: bool) -> list[str]:
    """`region` is grayscale. zxing first (fastest), OpenCV as fallback."""
    values = _decode_zxing(region)
    if values:
        return _unique(values)

    values = _decode_candidate(region)
    if values:
        return _unique(values)

    if not deep:
        return []

    # Deep passes only on the primary corner crop when the quick scan missed.
    h, w = region.shape[:2]
    longest = max(h, w)
    if longest < 900:
        scale = 900 / max(longest, 1)
        scaled = cv2.resize(
            region, None, fx=scale, fy=scale, interpolation=cv2.INTER_CUBIC
        )
        values = _decode_zxing(scaled) or _decode_candidate(scaled)
        if values:
            return _unique(values)

    threshold = cv2.adaptiveThreshold(
        region, 255, cv2.ADAPTIVE_THRESH_GAUSSIAN_C, cv2.THRESH_BINARY, 31, 3
    )
    values = _decode_zxing(threshold) or _decode_candidate(threshold)
    if values:
        return _unique(values)

    return []


def _decode_candidate(candidate: np.ndarray) -> list[str]:
    """OpenCV decode. Try multi first; single only if multi found nothing."""
    values: list[str] = []
    try:
        ok, decoded_info, _points, _straight = _DETECTOR.detectAndDecodeMulti(
            candidate
        )
        if ok:
            values.extend(
                v.strip() for v in decoded_info if v and v.strip()
            )
    except cv2.error:
        pass

    if not values:
        try:
            value, _points, _straight = _DETECTOR.detectAndDecode(candidate)
            if value and value.strip():
                values.append(value.strip())
        except cv2.error:
            pass

    return values


def _decode_zxing(candidate: np.ndarray) -> list[str]:
    if zxingcpp is None:
        return []
    try:
        return [
            result.text.strip()
            for result in zxingcpp.read_barcodes(candidate)
            if result.text and result.text.strip()
        ]
    except Exception:
        return []


def _unique(values: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    output: list[str] = []
    for value in values:
        if value in seen:
            continue
        seen.add(value)
        output.append(value)
    return output


def _elapsed_ms(started: float) -> float:
    return (time.perf_counter() - started) * 1000
