"""Proxy pool with per-proxy pacing, rate-limit tracking and health-based cooldowns.

Each proxy is treated as an independent "lane": it is never hit more often than
`min_interval` seconds, it honours Reddit's x-ratelimit-* headers, and it is put on
an exponentially growing cooldown when it gets blocked, rate limited or errors out.
"""
from __future__ import annotations

import asyncio
import logging
import random
import time
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import quote, urlsplit

from .errors import SourceUnavailable

log = logging.getLogger(__name__)

# Cooldown policy (seconds)
BASE_COOLDOWN = {"blocked": 120.0, "ratelimited": 60.0, "network": 20.0, "server": 15.0}
MAX_COOLDOWN = 30 * 60.0
RATELIMIT_SAFETY_MARGIN = 3  # stop using a lane when this few requests remain in the window


class NoProxyAvailable(SourceUnavailable):
    pass


@dataclass
class Proxy:
    url: str | None  # None means "direct connection"
    label: str
    next_slot: float = 0.0
    cooldown_until: float = 0.0
    strikes: int = 0
    disabled: bool = False
    requests: int = 0
    successes: int = 0
    failures: int = 0
    last_error: str = ""
    failure_kinds: dict[str, int] = field(default_factory=dict)

    @property
    def ready_at(self) -> float:
        return max(self.next_slot, self.cooldown_until)


def parse_proxy_line(line: str) -> str | None:
    """Accepts `ip:port:user:pass`, `ip:port`, or full URLs (http://, https://, socks5://)."""
    line = line.strip()
    if not line or line.startswith("#"):
        return None
    if "://" in line:
        return line
    parts = line.split(":")
    if len(parts) == 2:
        return f"http://{parts[0]}:{parts[1]}"
    if len(parts) >= 4:
        host, port, user = parts[0], parts[1], parts[2]
        password = ":".join(parts[3:])
        return f"http://{quote(user, safe='')}:{quote(password, safe='')}@{host}:{port}"
    raise ValueError(f"Unrecognised proxy line format: {line[:30]}...")


def redact(url: str | None) -> str:
    if url is None:
        return "direct"
    parts = urlsplit(url)
    return f"{parts.hostname}:{parts.port}"


class ProxyPool:
    def __init__(self, proxy_urls: list[str | None], min_interval: float):
        if not proxy_urls:
            raise ValueError("Proxy pool is empty: add proxies or enable SCRAPER_USE_DIRECT")
        self.proxies = [Proxy(url=u, label=redact(u)) for u in proxy_urls]
        self.min_interval = min_interval
        self._lock = asyncio.Lock()

    @classmethod
    def from_file(cls, path: Path, *, include_direct: bool, min_interval: float) -> "ProxyPool":
        urls: list[str | None] = []
        if path.exists():
            for raw in path.read_text(encoding="utf-8").splitlines():
                url = parse_proxy_line(raw)
                if url:
                    urls.append(url)
        else:
            log.warning("Proxy file %s not found", path)
        # de-duplicate while keeping order
        urls = list(dict.fromkeys(urls))
        if include_direct:
            urls.append(None)
        log.info("Loaded %d proxy lane(s)%s", len(urls), " incl. direct" if include_direct else "")
        return cls(urls, min_interval)

    def __len__(self) -> int:
        return len(self.proxies)

    @property
    def active(self) -> list[Proxy]:
        return [p for p in self.proxies if not p.disabled]

    async def acquire(self) -> Proxy:
        """Wait for the next free lane and reserve a request slot on it."""
        while True:
            async with self._lock:
                candidates = self.active
                if not candidates:
                    raise NoProxyAvailable("All proxies are disabled")
                now = time.monotonic()
                proxy = min(candidates, key=lambda p: (p.ready_at, p.strikes, random.random()))
                wait = proxy.ready_at - now
                if wait <= 0:
                    jitter = random.uniform(0.0, self.min_interval * 0.5)
                    proxy.next_slot = now + self.min_interval + jitter
                    proxy.requests += 1
                    return proxy
            await asyncio.sleep(min(wait, 30.0))

    def report_success(self, proxy: Proxy, headers: dict | None = None) -> None:
        proxy.successes += 1
        proxy.strikes = 0
        if headers:
            self._apply_ratelimit_headers(proxy, headers)

    def report_failure(self, proxy: Proxy, kind: str, *, retry_after: float | None = None,
                       detail: str = "") -> None:
        proxy.failures += 1
        proxy.strikes += 1
        proxy.failure_kinds[kind] = proxy.failure_kinds.get(kind, 0) + 1
        proxy.last_error = f"{kind}: {detail}"[:200]
        if kind == "proxy_auth":
            proxy.disabled = True
            log.error("Proxy %s rejected credentials (407); disabling it", proxy.label)
            return
        base = BASE_COOLDOWN.get(kind, 30.0)
        cooldown = min(MAX_COOLDOWN, base * (2 ** (proxy.strikes - 1)))
        if retry_after:
            cooldown = max(cooldown, retry_after)
        cooldown *= random.uniform(0.9, 1.2)
        proxy.cooldown_until = time.monotonic() + cooldown
        log.warning("Proxy %s %s (strike %d) -> cooling down %.0fs %s",
                    proxy.label, kind, proxy.strikes, cooldown, detail)

    @staticmethod
    def _apply_ratelimit_headers(proxy: Proxy, headers: dict) -> None:
        try:
            remaining = float(headers.get("x-ratelimit-remaining", "nan"))
            reset = float(headers.get("x-ratelimit-reset", "nan"))
        except (TypeError, ValueError):
            return
        if remaining == remaining and reset == reset and remaining <= RATELIMIT_SAFETY_MARGIN:
            proxy.cooldown_until = max(proxy.cooldown_until, time.monotonic() + reset + 1)
            log.info("Proxy %s near rate-limit (%s left), pausing %.0fs", proxy.label, remaining, reset)

    def stats(self) -> list[dict]:
        now = time.monotonic()
        return [
            {
                "proxy": p.label,
                "requests": p.requests,
                "ok": p.successes,
                "failed": p.failures,
                "disabled": p.disabled,
                "cooling_for_s": max(0, round(p.cooldown_until - now)),
                "failure_kinds": dict(p.failure_kinds),
                "last_error": p.last_error,
            }
            for p in self.proxies
        ]
