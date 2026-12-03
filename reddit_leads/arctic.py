"""Arctic Shift data source (SCRAPER_SOURCE=arctic, the default).

Arctic Shift (https://github.com/ArthurHeitmann/arctic_shift) is a free public archive of
Reddit that records posts and comments when they are published. It needs no API key and no proxies,
and it is not affected by Reddit blocking your IP.

Its rate limit is load-based and strict, and keyword search on busy subreddits often times out. So
this source does not use server-side search. Instead it:

  1. walks each subreddit's posts once per run (newest first, back to an incremental watermark),
  2. matches every post locally against all topics that list that subreddit,
  3. fetches the comment threads of matching posts.

Requests are strictly sequential and paced, and the client backs off when the server says "slow
down". The README asks users to "be considerate": keep SCRAPER_ARCTIC_MIN_INTERVAL at a few seconds.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import logging
import random
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, AsyncIterator

from curl_cffi.requests import AsyncSession, RequestsError

from .config import Settings
from .db import ACTIVE_POST_AGE, Database, _aware, utcnow
from .errors import FetchFailed, SourceUnavailable
from .leads import IntentScorer
from .parser import parse_comment, parse_post
from .scraper import BaseScraper, RunStats
from .topics import Topic

log = logging.getLogger(__name__)

PAGE = 100
STATE_TOPIC = "__arctic__"  # topic_state key for per-subreddit watermarks
TIME_FILTERS = {
    "hour": dt.timedelta(hours=1),
    "day": dt.timedelta(days=1),
    "week": dt.timedelta(days=7),
    "month": dt.timedelta(days=30),
    "year": dt.timedelta(days=365),
    "all": dt.timedelta(days=365),  # capped: a full-history crawl belongs to the monthly dumps
}
MAX_CONSECUTIVE_FAILURES = 3


@dataclass
class ArcticStats:
    requests: int = 0
    ok: int = 0
    failures: int = 0
    slowdowns: int = 0
    waited_s: float = 0.0
    by_kind: dict[str, int] = field(default_factory=dict)


class ArcticClient:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.base = settings.arctic_base_url
        self.stats = ArcticStats()
        self._session = AsyncSession(
            headers={"User-Agent": settings.arctic_user_agent, "Accept": "application/json"},
            timeout=max(settings.request_timeout, 60),
        )
        self._lock = asyncio.Lock()
        self._next_slot = 0.0
        self._consecutive_failures = 0

    async def __aenter__(self) -> "ArcticClient":
        return self

    async def __aexit__(self, *exc) -> None:
        await self.close()

    async def close(self) -> None:
        try:
            await self._session.close()
        except Exception:  # pragma: no cover
            pass

    async def _pace(self) -> None:
        """Strictly one request at a time, at least `arctic_min_interval` seconds apart."""
        async with self._lock:
            wait = self._next_slot - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
            interval = self.settings.arctic_min_interval
            self._next_slot = time.monotonic() + interval + random.uniform(0, interval * 0.25)

    def _delay_next(self, seconds: float) -> None:
        self._next_slot = max(self._next_slot, time.monotonic() + seconds)

    async def get(self, path: str, params: dict[str, Any]) -> list[dict]:
        url = f"{self.base}{path}"
        waits = 0
        errors = 0
        last = "unknown"
        while True:
            await self._pace()
            self.stats.requests += 1
            try:
                resp = await self._session.get(url, params=params)
            except RequestsError as exc:
                last = f"network: {str(exc)[:120]}"
                errors += 1
                self.stats.by_kind["network"] = self.stats.by_kind.get("network", 0) + 1
                if errors >= self.settings.max_retries:
                    return self._give_up(path, last)
                self._delay_next(min(60.0, 2.0 ** errors))
                continue

            try:
                body = resp.json()
            except Exception:
                body = None
            error = body.get("error") if isinstance(body, dict) else None
            status = resp.status_code
            reset = _float(resp.headers.get("x-ratelimit-reset"))

            if status == 200 and isinstance(body, dict) and not error:
                self.stats.ok += 1
                self._consecutive_failures = 0
                return body.get("data") or []

            last = f"{status} {error or ''}".strip()
            msg = (error or "").lower()
            if status in (422, 429) or "slow down" in msg or "timed out" in msg or "timeout" in msg:
                # Rate limited or query too expensive right now; the server says when its window resets.
                waits += 1
                self.stats.slowdowns += 1
                if waits > self.settings.arctic_max_waits:
                    return self._give_up(path, f"still rate limited after {waits - 1} waits ({last})")
                delay = min(120.0, max(reset or 0.0, 5.0 * waits)) + random.uniform(1, 3)
                self.stats.waited_s += delay
                log.info("Arctic Shift: %s -> waiting %.0fs (%d/%d)", last, delay, waits,
                         self.settings.arctic_max_waits)
                self._delay_next(delay)
                continue
            if status == 400:
                self.stats.failures += 1
                raise FetchFailed(f"Arctic Shift rejected {path} {params}: {last}")
            errors += 1
            self.stats.by_kind[str(status)] = self.stats.by_kind.get(str(status), 0) + 1
            if errors >= self.settings.max_retries:
                return self._give_up(path, last)
            self._delay_next(min(60.0, 2.0 ** errors))

    def _give_up(self, path: str, reason: str):
        self.stats.failures += 1
        self._consecutive_failures += 1
        if self._consecutive_failures >= MAX_CONSECUTIVE_FAILURES:
            raise SourceUnavailable(f"Arctic Shift unavailable ({self._consecutive_failures} requests "
                                    f"failed in a row; last: {reason})")
        raise FetchFailed(f"Giving up on {path}: {reason}")

    # ---- endpoints --------------------------------------------------------------------

    async def iter_subreddit_posts(self, subreddit: str, since: dt.datetime,
                                   max_items: int) -> AsyncIterator[list[dict]]:
        """Yield pages of posts (newest first) created after `since`."""
        before: int | None = None
        seen: set[str] = set()
        yielded = 0
        while yielded < max_items:
            # No `fields` filter: the API rejects some Reddit field names (e.g. "name") in it.
            params: dict[str, Any] = {"subreddit": subreddit, "after": int(since.timestamp()),
                                      "limit": PAGE, "sort": "desc"}
            if before is not None:
                params["before"] = before
            data = await self.get("/api/posts/search", params)
            fresh = [d for d in data if d.get("id") and d["id"] not in seen]
            if not fresh:
                return
            seen.update(d["id"] for d in fresh)
            fresh = fresh[: max_items - yielded]
            yielded += len(fresh)
            yield fresh
            if len(data) < PAGE:
                return
            # +1 so posts sharing the oldest second are not skipped; `seen` drops the repeats.
            before = min(int(d.get("created_utc") or 0) for d in data) + 1

    async def post_comments(self, post_id: str, limit: int) -> list[dict]:
        """All comments of one post (oldest first), up to `limit`."""
        out: list[dict] = []
        seen: set[str] = set()
        after: int | None = None
        while len(out) < limit:
            params: dict[str, Any] = {"link_id": post_id, "limit": PAGE, "sort": "asc"}
            if after is not None:
                params["after"] = after
            data = await self.get("/api/comments/search", params)
            fresh = [c for c in data if c.get("id") and c["id"] not in seen]
            if not fresh:
                break
            seen.update(c["id"] for c in fresh)
            out.extend(fresh)
            if len(data) < PAGE:
                break
            after = max(int(c.get("created_utc") or 0) for c in data) - 1
        return out[:limit]


class ArcticScraper(BaseScraper):
    source_name = "arctic"

    def __init__(self, settings: Settings, db: Database, client: ArcticClient, scorer: IntentScorer):
        super().__init__(settings, db, scorer)
        self.client = client

    def request_count(self) -> int:
        return self.client.stats.requests

    async def _run(self, topics: list[Topic], full: bool, with_comments: bool, stats: RunStats) -> None:
        by_sub: dict[str, tuple[str, list[Topic]]] = {}
        for t in topics:
            stats.topic(t.name)
            if not t.subreddits:
                log.warning("[%s] has no subreddits; the arctic source needs subreddits (skipped)", t.name)
                stats.topic(t.name).errors.append(f"{t.name}: no subreddits listed (required for arctic)")
                continue
            for sub in t.subreddits:
                key = sub.lower()
                by_sub.setdefault(key, (sub, []))[1].append(t)

        log.info("Crawling %d subreddit(s) for %d topic(s)", len(by_sub), len(topics))
        for key, (sub, sub_topics) in by_sub.items():
            try:
                await self._crawl(sub, key, sub_topics, full, with_comments, stats)
            except FetchFailed as exc:
                log.warning("r/%s failed: %s", sub, exc)
                for t in sub_topics:
                    stats.topic(t.name).errors.append(f"r/{sub}: {exc}")

    async def _crawl(self, sub: str, key: str, topics: list[Topic], full: bool, with_comments: bool,
                     stats: RunStats) -> None:
        now = utcnow()
        since = now - max(TIME_FILTERS[t.time_filter] for t in topics)
        state = None if full else self.db.get_state(STATE_TOPIC, key)
        incremental = bool(state and state.newest_created_utc)
        if incremental:
            watermark = _aware(state.newest_created_utc) - dt.timedelta(
                hours=self.settings.incremental_overlap_hours)
            since = max(since, watermark)
        log.info("r/%s: posts since %s%s -> topics %s", sub, f"{since:%Y-%m-%d %H:%M}",
                 " (incremental)" if incremental else "", ", ".join(t.name for t in topics))

        scanned = 0
        newest: dt.datetime | None = None
        post_topics: dict[str, list[Topic]] = {}
        post_titles: dict[str, str] = {}
        try:
            async for page in self.client.iter_subreddit_posts(sub, since, self.settings.arctic_max_scan_per_sub):
                rows_by_topic: dict[str, list[dict]] = defaultdict(list)
                for data in page:
                    row = parse_post(data)
                    if not row:
                        continue
                    scanned += 1
                    newest = row["created_utc"] if newest is None else max(newest, row["created_utc"])
                    matched = [t for t in topics if t.matches(f"{row['title']}\n{row['body']}")]
                    if not matched:
                        continue
                    self._score(row, matched[0])
                    post_topics[row["id"]] = matched
                    post_titles[row["id"]] = row["title"]
                    for t in matched:
                        rows_by_topic[t.name].append(row)
                for tname, rows in rows_by_topic.items():
                    new, _ = self.db.upsert_items(rows, tname)
                    res = stats.topic(tname)
                    res.saved += len(rows)
                    res.new += new
        finally:
            for t in topics:
                stats.topic(t.name).scanned += scanned
            if newest:
                self.db.save_state(STATE_TOPIC, key, newest, f"ok: scanned={scanned}")
        log.info("r/%s: scanned %d post(s), %d matched a topic", sub, scanned, len(post_topics))

        if not with_comments:
            return
        # Also re-check matched posts from earlier runs that are still young. Without this, a post's thread
        # is only considered in the run that scanned it, i.e. once, minutes after it was posted, before the
        # archive holds most of its comments; the refresh rule in posts_needing_comments() never fired.
        by_name = {t.name: t for t in topics if t.fetch_comments}
        stored = self.db.recent_topic_posts(sub, by_name, now - ACTIVE_POST_AGE)
        for pid, names in stored.items():
            if pid not in post_topics:
                post_topics[pid] = [by_name[n] for n in names]
        wanted = [pid for pid, ts in post_topics.items() if any(t.fetch_comments for t in ts)]
        todo = self.db.posts_needing_comments(wanted, self.settings.comment_refresh_hours)
        if todo:
            again = sum(1 for p in todo if p.comments_fetched_at is not None)
            log.info("r/%s: fetching comments for %d post(s) (%d re-check(s) of earlier posts)", sub, len(todo), again)
        for post in todo:
            await self._comments(post.id, post_titles.get(post.id) or post.title, post_topics[post.id], stats)

    async def _comments(self, post_fullname: str, title: str | None, topics: list[Topic],
                        stats: RunStats) -> None:
        try:
            comments = await self.client.post_comments(post_fullname.removeprefix("t3_"),
                                                       self.settings.comment_limit)
        except FetchFailed as exc:
            log.warning("comments for %s failed: %s", post_fullname, exc)
            stats.topic(topics[0].name).errors.append(f"comments {post_fullname}: {exc}")
            return
        rows = []
        for c in comments:
            row = parse_comment(c, post_title=title)
            if row:
                self._score(row, topics[0], is_comment=True)
                rows.append(row)
        for t in topics:
            new, _ = self.db.upsert_items(rows, t.name)
            stats.topic(t.name).new += new
        stats.topic(topics[0].name).comments += len(rows)
        self.db.mark_comments_fetched(post_fullname, len(rows))


def _float(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None
