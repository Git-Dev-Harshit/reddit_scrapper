"""Unauthenticated Reddit JSON client (no client id / secret needed).

Same approach as data-universe's RedditJsonScraper: Reddit's public `.json`
listing endpoints, `raw_json=1` for unescaped text. Additions for production use:
proxy rotation, per-proxy pacing, rate-limit header handling, detection of HTML
"blocked"/interstitial pages that come back with status 200, and retries with
backoff on a different proxy.
"""
from __future__ import annotations

import asyncio
import json
import logging
import random
from dataclasses import dataclass, field
from typing import Any

from curl_cffi.requests import AsyncSession, RequestsError

from .config import Settings
from .proxies import Proxy, ProxyPool

log = logging.getLogger(__name__)


class NotFound(Exception):
    """Subreddit / user / post does not exist, is banned, private or quarantined."""


class FetchFailed(Exception):
    """All retries exhausted."""


@dataclass
class ClientStats:
    requests: int = 0
    ok: int = 0
    failures: int = 0
    not_found: int = 0
    by_kind: dict[str, int] = field(default_factory=dict)

    def bump(self, kind: str) -> None:
        self.by_kind[kind] = self.by_kind.get(kind, 0) + 1


class RedditClient:
    def __init__(self, settings: Settings, pool: ProxyPool):
        self.settings = settings
        self.pool = pool
        self.stats = ClientStats()
        self._sessions: dict[str, AsyncSession] = {}

    async def __aenter__(self) -> "RedditClient":
        return self

    async def __aexit__(self, *exc) -> None:
        await self.close()

    async def close(self) -> None:
        for session in self._sessions.values():
            try:
                await session.close()
            except Exception:  # pragma: no cover - best effort
                pass
        self._sessions.clear()

    def _session(self, proxy: Proxy) -> AsyncSession:
        """One session per proxy so cookies stay consistent with the IP that earned them."""
        session = self._sessions.get(proxy.label)
        if session is None:
            kwargs: dict[str, Any] = {
                "headers": {
                    "User-Agent": self.settings.user_agent,
                    "Accept": "application/json, text/plain, */*",
                    "Accept-Language": "en-US,en;q=0.9",
                },
                "timeout": self.settings.request_timeout,
                "allow_redirects": True,
            }
            if self.settings.impersonate:
                kwargs["impersonate"] = self.settings.impersonate
            if proxy.url:
                kwargs["proxies"] = {"http": proxy.url, "https": proxy.url}
            session = AsyncSession(**kwargs)
            self._sessions[proxy.label] = session
        return session

    async def get_json(self, path: str, params: dict[str, Any] | None = None) -> Any:
        """GET `{base_url}{path}` and return decoded JSON.

        Raises NotFound for missing/private resources and FetchFailed when retries
        are exhausted. Never returns HTML.
        """
        url = f"{self.settings.base_url}{path}"
        params = {"raw_json": 1, **(params or {})}
        last_error = "unknown"

        for attempt in range(1, self.settings.max_retries + 1):
            proxy = await self.pool.acquire()
            session = self._session(proxy)
            self.stats.requests += 1
            try:
                resp = await session.get(url, params=params)
            except RequestsError as exc:
                last_error = f"network: {str(exc)[:120]}"
                self._fail(proxy, "network", detail=str(exc)[:120])
                await self._backoff(attempt)
                continue

            status = resp.status_code
            ctype = (resp.headers.get("content-type") or "").lower()
            headers = {k.lower(): v for k, v in resp.headers.items()}
            is_json = "json" in ctype

            if status == 200 and is_json:
                try:
                    data = resp.json()
                except (json.JSONDecodeError, ValueError):
                    last_error = "invalid json"
                    self._fail(proxy, "server", detail="invalid JSON body")
                    await self._backoff(attempt)
                    continue
                self.pool.report_success(proxy, headers)
                self.stats.ok += 1
                return data

            if status in (403, 404) and is_json:
                # Reddit answers JSON for private / banned / quarantined / missing resources.
                # That is a real answer, not a block, so the proxy is fine.
                self.pool.report_success(proxy, headers)
                self.stats.not_found += 1
                reason = _json_reason(resp)
                raise NotFound(f"{status} {reason} for {path}")

            if status == 404:
                self.pool.report_success(proxy, headers)
                self.stats.not_found += 1
                raise NotFound(f"404 for {path}")

            if status == 429:
                retry_after = _float(headers.get("retry-after")) or _float(headers.get("x-ratelimit-reset"))
                last_error = "429 rate limited"
                self._fail(proxy, "ratelimited", retry_after=retry_after, detail=path)
            elif status == 407:
                last_error = "407 proxy auth"
                self._fail(proxy, "proxy_auth")
            elif status in (401, 403) or (status == 200 and not is_json):
                # HTML block page / login wall / interstitial served instead of JSON.
                last_error = f"{status} blocked (non-JSON response)"
                self._fail(proxy, "blocked", detail=f"{status} {path}")
            elif status >= 500:
                last_error = f"{status} server error"
                self._fail(proxy, "server", detail=f"{status} {path}")
            else:
                last_error = f"unexpected status {status}"
                self._fail(proxy, "server", detail=f"{status} {path}")
            await self._backoff(attempt)

        self.stats.failures += 1
        raise FetchFailed(f"Giving up on {path} after {self.settings.max_retries} attempts: {last_error}")

    def _fail(self, proxy: Proxy, kind: str, **kw) -> None:
        self.stats.bump(kind)
        self.pool.report_failure(proxy, kind, **kw)

    @staticmethod
    async def _backoff(attempt: int) -> None:
        await asyncio.sleep(min(30.0, (2 ** (attempt - 1))) + random.uniform(0, 1.0))

    # ---- High level endpoints -------------------------------------------------

    async def listing(self, path: str, params: dict[str, Any]) -> tuple[list[dict], str | None]:
        """Return (children, after) for a listing endpoint."""
        data = await self.get_json(path, params)
        if isinstance(data, dict) and isinstance(data.get("data"), dict):
            d = data["data"]
            return d.get("children", []) or [], d.get("after")
        return [], None

    async def search(self, query: str, *, subreddits: str | None, sort: str, time_filter: str,
                     after: str | None = None, limit: int = 100) -> tuple[list[dict], str | None]:
        path = f"/r/{subreddits}/search.json" if subreddits else "/search.json"
        params: dict[str, Any] = {"q": query, "sort": sort, "t": time_filter, "limit": limit,
                                  "type": "link", "include_over_18": "on"}
        if subreddits:
            params["restrict_sr"] = "on"
        if after:
            params["after"] = after
        return await self.listing(path, params)

    async def subreddit_new(self, subreddits: str, *, after: str | None = None,
                            limit: int = 100) -> tuple[list[dict], str | None]:
        params: dict[str, Any] = {"limit": limit}
        if after:
            params["after"] = after
        return await self.listing(f"/r/{subreddits}/new.json", params)

    async def comments(self, post_id: str, *, limit: int) -> tuple[dict | None, list[dict]]:
        """Return (post_data, flat list of comment `data` dicts) for a post id (without t3_)."""
        data = await self.get_json(f"/comments/{post_id}.json",
                                   {"limit": limit, "sort": "new", "depth": 8})
        if not isinstance(data, list) or len(data) < 2:
            return None, []
        post_children = data[0].get("data", {}).get("children", [])
        post = post_children[0]["data"] if post_children else None
        flat: list[dict] = []
        _flatten_comments(data[1].get("data", {}).get("children", []), flat)
        return post, flat

    async def user_about(self, username: str) -> dict:
        data = await self.get_json(f"/user/{username}/about.json")
        return data.get("data", {}) if isinstance(data, dict) else {}


def _flatten_comments(children: list[dict], out: list[dict]) -> None:
    for child in children:
        if child.get("kind") != "t1":
            continue  # skip "more" stubs
        data = child.get("data", {})
        out.append(data)
        replies = data.get("replies")
        if isinstance(replies, dict):
            _flatten_comments(replies.get("data", {}).get("children", []), out)


def _json_reason(resp) -> str:
    try:
        body = resp.json()
        return str(body.get("reason") or body.get("message") or "")
    except Exception:
        return ""


def _float(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None
