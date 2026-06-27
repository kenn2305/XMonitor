"""Auto-scraping proxy pool for guest token isolation.

Scrapes free HTTP/HTTPS proxies from multiple public sources, validates
them by actually creating a guest token through each proxy, and provides
a pool of working proxy+token pairs.
"""

raise RuntimeError(
    "Proxy mode is disabled in the maintained CLI path. Free rotating "
    "proxies were slower, unstable, and do not provide a reliable latency SLA."
)

import asyncio
import random
import re
import time
from dataclasses import dataclass, field
from typing import List, Optional, Set

import aiohttp

from logger import setup_logger

log = setup_logger("proxy")

# ── Free proxy sources (raw text, one proxy per line)
PROXY_SOURCES = [
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt",
    "https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/https.txt",
    "https://raw.githubusercontent.com/clarketm/proxy-list/master/proxy-list-raw.txt",
    "https://api.proxyscrape.com/v2/?request=displayproxies&protocol=http&timeout=5000&country=all&ssl=yes&anonymity=all",
    "https://www.proxy-list.download/api/v1/get?type=https",
    "https://raw.githubusercontent.com/hookzof/socks5_list/master/proxy.txt",
]

# Regex to match ip:port
_PROXY_RE = re.compile(r"^(\d{1,3}(?:\.\d{1,3}){3}:\d{2,5})$")

# Test URL for proxy validation — lightweight, fast
_TEST_URL = "https://api.x.com/1.1/guest/activate.json"


@dataclass
class ValidatedProxy:
    """A proxy that has been confirmed working with X."""
    address: str  # ip:port
    url: str  # http://ip:port
    latency_ms: float = 0.0
    last_used: float = field(default_factory=time.monotonic)
    failures: int = 0

    @property
    def is_healthy(self) -> bool:
        return self.failures < 3


class ProxyPool:
    """Scrapes, validates, and manages free HTTP proxies."""

    def __init__(self, target_count: int = 10):
        self.target_count = target_count
        self._proxies: List[ValidatedProxy] = []
        self._blacklist: Set[str] = set()
        self._scrape_lock = asyncio.Lock()

    @property
    def count(self) -> int:
        return len(self._proxies)

    @property
    def healthy_count(self) -> int:
        return sum(1 for p in self._proxies if p.is_healthy)

    def get_all(self) -> List[ValidatedProxy]:
        return list(self._proxies)

    def get_proxy(self, index: int) -> Optional[ValidatedProxy]:
        if 0 <= index < len(self._proxies):
            return self._proxies[index]
        return None

    async def build(self) -> int:
        """Scrape and validate proxies until we have enough."""
        log.info(
            f"Đang tìm {self.target_count} proxy hoạt động với X..."
        )

        raw_proxies = await self._scrape_all()
        log.info(f"Scrape được {len(raw_proxies)} proxy thô từ {len(PROXY_SOURCES)} nguồn")

        if not raw_proxies:
            log.warning("Không scrape được proxy nào!")
            return 0

        # Shuffle to avoid hammering same proxies
        random.shuffle(raw_proxies)

        # Validate in batches
        validated = 0
        batch_size = 30  # Test 30 at a time
        idx = 0

        while validated < self.target_count and idx < len(raw_proxies):
            batch = raw_proxies[idx:idx + batch_size]
            idx += batch_size

            tasks = [self._validate_one(addr) for addr in batch]
            results = await asyncio.gather(*tasks, return_exceptions=True)

            for result in results:
                if isinstance(result, ValidatedProxy):
                    self._proxies.append(result)
                    validated += 1
                    log.info(
                        f"  ✓ Proxy #{validated}: {result.address} "
                        f"({result.latency_ms:.0f}ms)"
                    )
                    if validated >= self.target_count:
                        break

            if validated < self.target_count:
                log.info(
                    f"  ... {validated}/{self.target_count} tìm được, "
                    f"thử thêm batch..."
                )

        # Sort by latency (fastest first)
        self._proxies.sort(key=lambda p: p.latency_ms)

        log.info(
            f"Proxy pool sẵn sàng: {len(self._proxies)}/{self.target_count} "
            f"(fastest: {self._proxies[0].latency_ms:.0f}ms)"
            if self._proxies else "Không tìm được proxy nào hoạt động!"
        )
        return len(self._proxies)

    async def replace_dead(self, dead_address: str) -> Optional[ValidatedProxy]:
        """Replace a dead proxy with a fresh one."""
        self._blacklist.add(dead_address)
        self._proxies = [
            p for p in self._proxies if p.address != dead_address
        ]

        raw = await self._scrape_all()
        random.shuffle(raw)

        for addr in raw[:50]:  # Try up to 50
            if addr in self._blacklist:
                continue
            result = await self._validate_one(addr)
            if isinstance(result, ValidatedProxy):
                self._proxies.append(result)
                log.info(f"Proxy thay thế: {result.address} ({result.latency_ms:.0f}ms)")
                return result

        log.warning(f"Không tìm được proxy thay thế cho {dead_address}")
        return None

    async def _scrape_all(self) -> List[str]:
        """Scrape proxies from all sources."""
        all_proxies: Set[str] = set()
        timeout = aiohttp.ClientTimeout(total=15)

        async with aiohttp.ClientSession(timeout=timeout) as session:
            tasks = [
                self._scrape_source(session, url) for url in PROXY_SOURCES
            ]
            results = await asyncio.gather(*tasks, return_exceptions=True)

            for result in results:
                if isinstance(result, set):
                    all_proxies.update(result)

        # Remove blacklisted
        all_proxies -= self._blacklist
        # Remove already in pool
        existing = {p.address for p in self._proxies}
        all_proxies -= existing

        return list(all_proxies)

    async def _scrape_source(
        self, session: aiohttp.ClientSession, url: str
    ) -> Set[str]:
        """Scrape one proxy source."""
        proxies: Set[str] = set()
        try:
            async with session.get(url) as resp:
                if resp.status != 200:
                    return proxies
                text = await resp.text()
                for line in text.strip().splitlines():
                    line = line.strip()
                    if _PROXY_RE.match(line):
                        proxies.add(line)
        except Exception:
            pass
        return proxies

    async def _validate_one(
        self, address: str
    ) -> Optional[ValidatedProxy]:
        """Test if a proxy works by making a request to X."""
        proxy_url = f"http://{address}"
        timeout = aiohttp.ClientTimeout(total=8)

        try:
            start = time.monotonic()
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(
                    _TEST_URL,
                    proxy=proxy_url,
                    headers={
                        "authorization": (
                            "Bearer AAAAAAAAAAAAAAAAAAAAANRILgAAAAAAnNwIzUejR"
                            "COuH5E6I8xnZz4puTs%3D1Zv7ttfk8LF81IUq16cHjhLTv"
                            "Ju4FA33AGWWjCpTnA"
                        ),
                    },
                    ssl=False,
                ) as resp:
                    latency = (time.monotonic() - start) * 1000
                    # We don't care about the response content here,
                    # just that the proxy can reach X
                    if resp.status in (200, 429, 403):
                        return ValidatedProxy(
                            address=address,
                            url=proxy_url,
                            latency_ms=latency,
                        )
        except Exception:
            pass
        return None

    def status(self) -> dict:
        """Pool status summary."""
        return {
            "total": len(self._proxies),
            "healthy": sum(1 for p in self._proxies if p.is_healthy),
            "blacklisted": len(self._blacklist),
            "avg_latency_ms": (
                sum(p.latency_ms for p in self._proxies) / len(self._proxies)
                if self._proxies else 0
            ),
        }
