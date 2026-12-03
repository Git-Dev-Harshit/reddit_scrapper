"""Database schema and upsert helpers (SQLite by default, PostgreSQL via SCRAPER_DATABASE_URL)."""
from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Any, Iterable

from sqlalchemy import (JSON, Boolean, DateTime, Float, ForeignKey, Index, Integer, String, Text,
                        create_engine, event, func, select)
from sqlalchemy.engine import Engine
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


class Base(DeclarativeBase):
    pass


class Item(Base):
    """A scraped post or comment."""
    __tablename__ = "items"

    id: Mapped[str] = mapped_column(String(24), primary_key=True)  # Reddit fullname (t3_/t1_)
    kind: Mapped[str] = mapped_column(String(10), index=True)
    subreddit: Mapped[str] = mapped_column(String(100), index=True)
    author: Mapped[str] = mapped_column(String(100), index=True)
    author_fullname: Mapped[str | None] = mapped_column(String(24))
    title: Mapped[str | None] = mapped_column(Text)
    body: Mapped[str] = mapped_column(Text, default="")
    permalink: Mapped[str] = mapped_column(Text)
    external_url: Mapped[str | None] = mapped_column(Text)
    parent_id: Mapped[str | None] = mapped_column(String(24))
    link_id: Mapped[str | None] = mapped_column(String(24), index=True)
    flair: Mapped[str | None] = mapped_column(String(255))
    created_utc: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True), index=True)
    score: Mapped[int | None] = mapped_column(Integer)
    num_comments: Mapped[int | None] = mapped_column(Integer)
    upvote_ratio: Mapped[float | None] = mapped_column(Float)
    over_18: Mapped[bool] = mapped_column(Boolean, default=False)
    media: Mapped[list | None] = mapped_column(JSON)
    is_removed: Mapped[bool] = mapped_column(Boolean, default=False)
    intent_score: Mapped[float] = mapped_column(Float, default=0.0, index=True)
    intent_signals: Mapped[list | None] = mapped_column(JSON)
    segment: Mapped[str | None] = mapped_column(String(20), index=True)
    comments_fetched_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True))
    comments_fetched_count: Mapped[int | None] = mapped_column(Integer)
    first_scraped_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    last_scraped_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class ItemTopic(Base):
    """Which topic(s) from topics.csv surfaced an item."""
    __tablename__ = "item_topics"

    item_id: Mapped[str] = mapped_column(ForeignKey("items.id", ondelete="CASCADE"), primary_key=True)
    topic: Mapped[str] = mapped_column(String(100), primary_key=True, index=True)
    matched_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class Lead(Base):
    """One row per Reddit user who showed buying/selling intent. Outreach fields are never overwritten."""
    __tablename__ = "leads"

    username: Mapped[str] = mapped_column(String(100), primary_key=True)
    segment: Mapped[str | None] = mapped_column(String(20), index=True)
    lead_score: Mapped[float] = mapped_column(Float, default=0.0, index=True)
    items_count: Mapped[int] = mapped_column(Integer, default=0)
    high_intent_count: Mapped[int] = mapped_column(Integer, default=0)
    first_seen: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True))
    last_seen: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True), index=True)
    subreddits: Mapped[list | None] = mapped_column(JSON)
    topics: Mapped[list | None] = mapped_column(JSON)
    signals: Mapped[list | None] = mapped_column(JSON)
    best_item_id: Mapped[str | None] = mapped_column(String(24))
    best_item_url: Mapped[str | None] = mapped_column(Text)
    best_item_title: Mapped[str | None] = mapped_column(Text)
    best_item_snippet: Mapped[str | None] = mapped_column(Text)
    # Enrichment from /user/<name>/about.json
    link_karma: Mapped[int | None] = mapped_column(Integer)
    comment_karma: Mapped[int | None] = mapped_column(Integer)
    account_created: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True))
    is_suspended: Mapped[bool | None] = mapped_column(Boolean)
    accepts_pms: Mapped[bool | None] = mapped_column(Boolean)
    enriched_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True))
    # Outreach / CRM workflow
    status: Mapped[str] = mapped_column(String(20), default="new", index=True)
    notes: Mapped[str | None] = mapped_column(Text)
    contacted_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class TopicState(Base):
    """Incremental-scrape watermark per (topic, scope)."""
    __tablename__ = "topic_state"

    topic: Mapped[str] = mapped_column(String(100), primary_key=True)
    scope: Mapped[str] = mapped_column(String(500), primary_key=True)
    newest_created_utc: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True))
    last_run_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True))
    last_status: Mapped[str | None] = mapped_column(String(255))


class ScrapeRun(Base):
    __tablename__ = "scrape_runs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    started_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    finished_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True))
    status: Mapped[str] = mapped_column(String(20), default="running")
    topics: Mapped[list | None] = mapped_column(JSON)
    requests: Mapped[int] = mapped_column(Integer, default=0)
    items_seen: Mapped[int] = mapped_column(Integer, default=0)
    items_new: Mapped[int] = mapped_column(Integer, default=0)
    errors: Mapped[int] = mapped_column(Integer, default=0)
    message: Mapped[str | None] = mapped_column(Text)


Index("ix_items_author_score", Item.author, Item.intent_score)

ACTIVE_POST_AGE = dt.timedelta(days=3)

ITEM_MUTABLE = ("title", "body", "score", "num_comments", "upvote_ratio", "over_18", "flair", "media",
                "is_removed", "intent_score", "intent_signals", "segment", "last_scraped_at")


class Database:
    def __init__(self, url: str):
        if url.startswith("sqlite:///"):
            Path(url.removeprefix("sqlite:///")).parent.mkdir(parents=True, exist_ok=True)
        self.engine: Engine = create_engine(url, pool_pre_ping=True, future=True)
        if self.engine.dialect.name == "sqlite":
            @event.listens_for(self.engine, "connect")
            def _sqlite_pragmas(dbapi_conn, _):  # noqa: ANN001
                cur = dbapi_conn.cursor()
                cur.execute("PRAGMA journal_mode=WAL")
                cur.execute("PRAGMA synchronous=NORMAL")
                cur.execute("PRAGMA foreign_keys=ON")
                cur.execute("PRAGMA busy_timeout=10000")
                cur.close()
        self.Session = sessionmaker(self.engine, expire_on_commit=False)

    def create_all(self) -> None:
        Base.metadata.create_all(self.engine)

    def _insert(self, table):
        if self.engine.dialect.name == "postgresql":
            from sqlalchemy.dialects.postgresql import insert
        elif self.engine.dialect.name == "sqlite":
            from sqlalchemy.dialects.sqlite import insert
        else:  # pragma: no cover
            raise NotImplementedError(f"Upsert not implemented for {self.engine.dialect.name}")
        return insert(table)

    def upsert_items(self, rows: list[dict[str, Any]], topic: str | None) -> tuple[int, int]:
        """Insert or refresh items. Returns (new_count, updated_count)."""
        if not rows:
            return 0, 0
        rows = list({r["id"]: r for r in rows}.values())
        ids = [r["id"] for r in rows]
        with self.Session.begin() as s:
            existing = set()
            for chunk in _chunks(ids, 500):
                existing.update(s.scalars(select(Item.id).where(Item.id.in_(chunk))))
            for chunk in _chunks(rows, 200):
                stmt = self._insert(Item.__table__).values(chunk)
                stmt = stmt.on_conflict_do_update(
                    index_elements=[Item.id],
                    set_={c: getattr(stmt.excluded, c) for c in ITEM_MUTABLE},
                )
                s.execute(stmt)
            if topic:
                now = utcnow()
                links = [{"item_id": i, "topic": topic, "matched_at": now} for i in ids]
                for chunk in _chunks(links, 500):
                    stmt = self._insert(ItemTopic.__table__).values(chunk).on_conflict_do_nothing()
                    s.execute(stmt)
        new = len(set(ids) - existing)
        return new, len(ids) - new

    def mark_comments_fetched(self, post_id: str, count: int) -> None:
        with self.Session.begin() as s:
            item = s.get(Item, post_id)
            if item:
                item.comments_fetched_at = utcnow()
                item.comments_fetched_count = count

    def recent_topic_posts(self, subreddit: str, topics: Iterable[str], since: dt.datetime) -> dict[str, list[str]]:
        """Stored posts of one subreddit (case-insensitive) created at or after `since` that matched any of
        `topics`, as {post_id: [topic, ...]}.

        Incremental crawls only re-read the last few hours of posts, so a post's comment thread would
        otherwise be fetched once, minutes after it was posted, while the archive has few or none of its
        comments yet. The crawler adds these posts to its comment candidates so the refresh rule in
        posts_needing_comments() can actually fire."""
        names = list(topics)
        if not names:
            return {}
        out: dict[str, list[str]] = {}
        with self.Session() as s:
            rows = s.execute(
                select(Item.id, ItemTopic.topic)
                .join(ItemTopic, ItemTopic.item_id == Item.id)
                .where(Item.kind == "post", func.lower(Item.subreddit) == subreddit.lower(),
                       Item.created_utc >= since, ItemTopic.topic.in_(names))
                .order_by(Item.id, ItemTopic.topic)
            )
            for item_id, topic in rows:
                out.setdefault(item_id, []).append(topic)
        return out

    def posts_needing_comments(self, post_ids: Iterable[str], refresh_hours: float) -> list[Item]:
        """Posts whose comment threads should be (re)fetched.

        Archive sources report num_comments as 0/1 until a post is ~36h old, so posts younger
        than ACTIVE_POST_AGE are treated as "may have new comments" regardless of the count.
        """
        now = utcnow()
        cutoff = now - dt.timedelta(hours=refresh_hours)
        active_since = now - ACTIVE_POST_AGE
        ids = list(post_ids)
        out: list[Item] = []
        with self.Session() as s:
            for chunk in _chunks(ids, 500):
                for item in s.scalars(select(Item).where(Item.id.in_(chunk))):
                    active = _aware(item.created_utc) >= active_since
                    has_more = (item.num_comments or 0) > (item.comments_fetched_count or 0)
                    fetched_at = _aware(item.comments_fetched_at)
                    if fetched_at is None:
                        if active or item.num_comments:
                            out.append(item)
                    elif fetched_at < cutoff and (active or has_more):
                        out.append(item)
        return out

    def get_state(self, topic: str, scope: str) -> TopicState | None:
        with self.Session() as s:
            return s.get(TopicState, (topic, scope))

    def save_state(self, topic: str, scope: str, newest: dt.datetime | None, status: str) -> None:
        with self.Session.begin() as s:
            st = s.get(TopicState, (topic, scope)) or TopicState(topic=topic, scope=scope)
            current = _aware(st.newest_created_utc)
            if newest and (current is None or newest > current):
                st.newest_created_utc = newest
            st.last_run_at = utcnow()
            st.last_status = status[:255]
            s.add(st)

    def session(self) -> Session:
        return self.Session()


def _aware(value: dt.datetime | None) -> dt.datetime | None:
    """SQLite returns naive datetimes; treat them as UTC."""
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=dt.timezone.utc)
    return value


def _chunks(seq: list, size: int):
    for i in range(0, len(seq), size):
        yield seq[i:i + size]
