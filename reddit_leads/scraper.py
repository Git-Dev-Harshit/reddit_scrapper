"""Topic-driven scrape orchestration."""
from __future__ import annotations

import asyncio
import datetime as dt
import logging
from dataclasses import dataclass, field

from .client import RedditClient
from .config import Settings
from .db import Database, ScrapeRun, _aware, utcnow
from .errors import FetchFailed, NotFound, SourceUnavailable
from .leads import IntentScorer
from .parser import parse_comment, parse_post
from .topics import Topic

log = logging.getLogger(__name__)


@dataclass
class TopicResult:
    scanned: int = 0
    saved: int = 0
    new: int = 0
    comments: int = 0
    errors: list[str] = field(default_factory=list)


@dataclass
class RunStats:
    by_topic: dict[str, TopicResult] = field(default_factory=dict)
    fatal: str | None = None  # set when the whole run was aborted

    def topic(self, name: str) -> TopicResult:
        return self.by_topic.setdefault(name, TopicResult())

    @property
    def items_seen(self) -> int:
        return sum(t.saved + t.comments for t in self.by_topic.values())

    @property
    def items_new(self) -> int:
        return sum(t.new for t in self.by_topic.values())

    @property
    def errors(self) -> int:
        return sum(len(t.errors) for t in self.by_topic.values()) + (1 if self.fatal else 0)


class BaseScraper:
    """Run bookkeeping (scrape_runs table) and scoring shared by every data source."""
    source_name = "base"

    def __init__(self, settings: Settings, db: Database, scorer: IntentScorer):
        self.settings = settings
        self.db = db
        self.scorer = scorer

    def request_count(self) -> int:
        raise NotImplementedError

    async def _run(self, topics: list[Topic], full: bool, with_comments: bool, stats: RunStats) -> None:
        raise NotImplementedError

    async def run(self, topics: list[Topic], *, full: bool = False, with_comments: bool = True) -> RunStats:
        stats = RunStats()
        with self.db.Session.begin() as s:
            run = ScrapeRun(topics=[t.name for t in topics], status="running")
            s.add(run)
            s.flush()
            run_id = run.id
        log.info("Run #%d [%s]: %d topic(s), full=%s, comments=%s", run_id, self.source_name, len(topics),
                 full, with_comments)
        status, message = "ok", None
        try:
            await self._run(topics, full, with_comments, stats)
        except SourceUnavailable as exc:
            status, message = "failed", str(exc)
            stats.fatal = str(exc)
            log.error("Aborting run: %s", exc)
        except asyncio.CancelledError:
            status, message = "interrupted", "cancelled"
            raise
        finally:
            with self.db.Session.begin() as s:
                run = s.get(ScrapeRun, run_id)
                run.finished_at = utcnow()
                run.status = status if not (status == "ok" and stats.errors) else "partial"
                run.requests = self.request_count()
                run.items_seen = stats.items_seen
                run.items_new = stats.items_new
                run.errors = stats.errors
                errs = [e for t in stats.by_topic.values() for e in t.errors]
                run.message = message or ("; ".join(errs)[:4000] if errs else None)
        return stats

    def _score(self, row: dict, topic: Topic, *, is_comment: bool = False) -> None:
        # Comments are scored on their own text only; the post title is context, not intent.
        title = None if is_comment else row.get("title")
        score, signals, segment = self.scorer.score(title, row.get("body"), topic.segment)
        row["intent_score"] = score
        row["intent_signals"] = signals or None
        row["segment"] = segment


class RedditScraper(BaseScraper):
    """Scrapes Reddit's own public .json endpoints through the proxy pool (SCRAPER_SOURCE=reddit)."""
    source_name = "reddit"

    def __init__(self, settings: Settings, db: Database, client: RedditClient, scorer: IntentScorer):
        super().__init__(settings, db, scorer)
        self.client = client
        workers = settings.max_concurrency or max(1, len(client.pool.active))
        self._topic_sem = asyncio.Semaphore(workers)
        self._comment_sem = asyncio.Semaphore(workers)

    def request_count(self) -> int:
        return self.client.stats.requests

    async def _run(self, topics: list[Topic], full: bool, with_comments: bool, stats: RunStats) -> None:
        jobs = [self._job(t, scope, full, with_comments, stats) for t in topics for scope in t.scopes()]
        await asyncio.gather(*jobs)

    async def _job(self, topic: Topic, scope: str | None, full: bool, with_comments: bool,
                   stats: RunStats) -> None:
        async with self._topic_sem:
            try:
                await self._scrape_scope(topic, scope, full, with_comments, stats.topic(topic.name))
            except SourceUnavailable:
                raise
            except Exception as exc:  # keep other topics running
                log.exception("Topic %s scope %s failed", topic.name, scope or "all")
                stats.topic(topic.name).errors.append(f"{topic.name}/{scope or 'all'}: {exc}")

    async def _scrape_scope(self, topic: Topic, scope: str | None, full: bool, with_comments: bool,
                            result: TopicResult) -> None:
        state_key = scope or "all"
        state = None if full else self.db.get_state(topic.name, state_key)
        stop_before = None
        if state and state.newest_created_utc and topic.sort == "new":
            stop_before = _aware(state.newest_created_utc) - dt.timedelta(
                hours=self.settings.incremental_overlap_hours)

        mode = topic.mode
        if mode == "auto":
            mode = "search"
        try:
            post_ids, newest = await self._paginate(topic, scope, mode, stop_before, result)
        except FetchFailed as exc:
            if topic.mode == "auto" and mode == "search" and scope:
                log.warning("[%s] search failed for r/%s (%s); falling back to listing + keyword filter",
                            topic.name, scope, exc)
                post_ids, newest = await self._paginate(topic, scope, "listing", stop_before, result)
            else:
                raise
        except NotFound as exc:
            if scope and "+" in scope:
                log.warning("[%s] multi-subreddit request failed (%s); retrying subreddits one by one",
                            topic.name, exc)
                for sub in scope.split("+"):
                    try:
                        await self._scrape_scope(topic, sub, full, with_comments, result)
                    except NotFound as sub_exc:
                        log.warning("[%s] skipping r/%s: %s", topic.name, sub, sub_exc)
                        self.db.save_state(topic.name, sub, None, f"not found: {sub_exc}")
                return
            raise

        status = f"ok: scanned={result.scanned}"
        self.db.save_state(topic.name, state_key, newest, status)

        if with_comments and topic.fetch_comments and post_ids:
            todo = self.db.posts_needing_comments(post_ids, self.settings.comment_refresh_hours)
            if todo:
                log.info("[%s] fetching comments for %d post(s)", topic.name, len(todo))
                await asyncio.gather(*(self._fetch_comments(topic, p.id, p.title, result) for p in todo))

    async def _paginate(self, topic: Topic, scope: str | None, mode: str, stop_before: dt.datetime | None,
                        result: TopicResult) -> tuple[list[str], dt.datetime | None]:
        after: str | None = None
        scanned = 0
        post_ids: list[str] = []
        newest: dt.datetime | None = None
        where = f"r/{scope}" if scope else "all of reddit"
        log.info("[%s] %s in %s%s", topic.name, mode, where,
                 f" (incremental since {stop_before:%Y-%m-%d %H:%M})" if stop_before else "")

        while scanned < topic.max_posts:
            limit = min(100, topic.max_posts - scanned)
            if mode == "search":
                children, after = await self.client.search(
                    topic.query, subreddits=scope, sort=topic.sort, time_filter=topic.time_filter,
                    after=after, limit=limit)
            else:
                children, after = await self.client.subreddit_new(scope, after=after, limit=limit)
            if not children:
                break

            rows = []
            reached_watermark = False
            for child in children:
                if child.get("kind") != "t3":
                    continue
                row = parse_post(child.get("data", {}))
                if not row:
                    continue
                scanned += 1
                newest = max(newest, row["created_utc"]) if newest else row["created_utc"]
                if stop_before and row["created_utc"] < stop_before:
                    reached_watermark = True
                    continue
                if mode == "listing" and not topic.matches(f"{row['title']}\n{row['body']}"):
                    continue
                self._score(row, topic)
                rows.append(row)

            if rows:
                new, _ = self.db.upsert_items(rows, topic.name)
                result.saved += len(rows)
                result.new += new
                post_ids.extend(r["id"] for r in rows)
            result.scanned += len(children)
            log.debug("[%s] page: %d posts, %d kept", topic.name, len(children), len(rows))
            if reached_watermark or not after:
                break

        log.info("[%s] %s: scanned %d, kept %d", topic.name, where, scanned, len(post_ids))
        return post_ids, newest

    async def _fetch_comments(self, topic: Topic, post_fullname: str, post_title: str | None,
                              result: TopicResult) -> None:
        async with self._comment_sem:
            post_id = post_fullname.removeprefix("t3_")
            try:
                post_data, comments = await self.client.comments(post_id, limit=self.settings.comment_limit)
            except NotFound:
                self.db.mark_comments_fetched(post_fullname, 0)
                return
            except FetchFailed as exc:
                result.errors.append(f"comments {post_fullname}: {exc}")
                log.warning("[%s] comments for %s failed: %s", topic.name, post_fullname, exc)
                return
            rows = []
            if post_data:
                post_row = parse_post(post_data)
                if post_row:
                    self._score(post_row, topic)
                    rows.append(post_row)
            for c in comments:
                row = parse_comment(c, post_title=post_title)
                if row:
                    self._score(row, topic, is_comment=True)
                    rows.append(row)
            new, _ = self.db.upsert_items(rows, topic.name)
            result.comments += len(comments)
            result.new += new
            self.db.mark_comments_fetched(post_fullname, len(comments))


Scraper = RedditScraper  # backwards-compatible name
