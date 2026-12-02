"""Intent scoring for posts/comments and aggregation of authors into leads."""
from __future__ import annotations

import csv
import datetime as dt
import logging
import math
import re
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import select

from .db import Database, Item, ItemTopic, Lead, _aware, utcnow

log = logging.getLogger(__name__)

HIGH_INTENT = 4.0  # an item scoring at least this counts as "high intent"


@dataclass(frozen=True)
class Signal:
    label: str
    pattern: re.Pattern
    weight: float
    segment: str  # renter | supplier | any


class IntentScorer:
    def __init__(self, signals: list[Signal]):
        self.signals = signals

    @classmethod
    def from_csv(cls, path: Path) -> "IntentScorer":
        if not path.exists():
            raise FileNotFoundError(f"Signals file not found: {path}")
        signals: list[Signal] = []
        with path.open(newline="", encoding="utf-8-sig") as fh:
            for lineno, row in enumerate(csv.DictReader(fh), start=2):
                pattern = (row.get("pattern") or "").strip()
                if not pattern or pattern.startswith("#"):
                    continue
                kind = (row.get("kind") or "phrase").strip().lower()
                try:
                    weight = float(row.get("weight") or 1)
                    if kind == "regex":
                        rx = re.compile(pattern, re.IGNORECASE)
                    else:
                        words = [re.escape(w) for w in pattern.lower().split()]
                        rx = re.compile(r"(?<!\w)" + r"\s+".join(words) + r"(?!\w)", re.IGNORECASE)
                except (ValueError, re.error) as exc:
                    raise ValueError(f"{path.name} line {lineno}: {exc}") from exc
                signals.append(Signal(pattern, rx, weight, (row.get("segment") or "any").strip().lower()))
        log.info("Loaded %d intent signals", len(signals))
        return cls(signals)

    def score(self, title: str | None, body: str | None, topic_segment: str | None = None
              ) -> tuple[float, list[str], str | None]:
        """Return (score, matched signal labels, segment)."""
        text = f"{title or ''}\n{body or ''}"
        if not text.strip() or body in ("[removed]", "[deleted]"):
            return 0.0, [], None
        total = 0.0
        matched: list[str] = []
        per_segment: dict[str, float] = defaultdict(float)
        for sig in self.signals:
            if sig.pattern.search(text):
                total += sig.weight
                matched.append(sig.label)
                if sig.segment != "any" and sig.weight > 0:
                    per_segment[sig.segment] += sig.weight
        if per_segment:
            segment = max(per_segment, key=per_segment.get)
        elif topic_segment and topic_segment != "any":
            segment = topic_segment
        else:
            segment = None
        return round(max(total, 0.0), 2), matched, segment


def refresh_leads(db: Database, *, min_score: float, excluded: frozenset[str]) -> int:
    """Rebuild lead aggregates from scored items. Never touches status/notes/contacted_at."""
    by_author: dict[str, list[Item]] = defaultdict(list)
    topics_by_item: dict[str, set[str]] = defaultdict(set)
    with db.session() as s:
        items = s.scalars(select(Item).where(Item.intent_score > 0)).all()
        for item in items:
            if item.author.lower() in excluded or item.author == "[deleted]":
                continue
            by_author[item.author].append(item)
        item_ids = [i.id for group in by_author.values() for i in group]
        for chunk_start in range(0, len(item_ids), 500):
            chunk = item_ids[chunk_start:chunk_start + 500]
            for item_id, topic in s.execute(
                    select(ItemTopic.item_id, ItemTopic.topic).where(ItemTopic.item_id.in_(chunk))):
                topics_by_item[item_id].add(topic)
        # Comments inherit topics from their post
        post_ids = {i.link_id for g in by_author.values() for i in g if i.kind == "comment" and i.link_id}
        post_ids = list(post_ids)
        for chunk_start in range(0, len(post_ids), 500):
            chunk = post_ids[chunk_start:chunk_start + 500]
            for item_id, topic in s.execute(
                    select(ItemTopic.item_id, ItemTopic.topic).where(ItemTopic.item_id.in_(chunk))):
                topics_by_item[item_id].add(topic)

    now = utcnow()
    upserted = 0
    with db.Session.begin() as s:
        for author, group in by_author.items():
            best = max(group, key=lambda i: (i.intent_score, _aware(i.created_utc)))
            if best.intent_score < min_score:
                continue
            created = [_aware(i.created_utc) for i in group]
            last_seen = max(created)
            age_days = (now - last_seen).total_seconds() / 86400
            recency = 1.5 if age_days <= 7 else 0.75 if age_days <= 30 else 0.0
            extra = math.log1p(max(len(group) - 1, 0)) * 0.75
            lead_score = round(best.intent_score + extra + recency, 2)

            seg_weight: dict[str, float] = defaultdict(float)
            for i in group:
                if i.segment:
                    seg_weight[i.segment] += i.intent_score
            segment = max(seg_weight, key=seg_weight.get) if seg_weight else None
            topics: set[str] = set()
            signals: set[str] = set()
            for i in group:
                topics |= topics_by_item.get(i.id, set()) | topics_by_item.get(i.link_id or "", set())
                signals |= set(i.intent_signals or [])
            snippet = (best.body or best.title or "").strip().replace("\n", " ")[:400]

            lead = s.get(Lead, author)
            if lead is None:
                lead = Lead(username=author, status="new", created_at=now)
                s.add(lead)
            lead.segment = segment
            lead.lead_score = lead_score
            lead.items_count = len(group)
            lead.high_intent_count = sum(1 for i in group if i.intent_score >= HIGH_INTENT)
            lead.first_seen = min(created)
            lead.last_seen = last_seen
            lead.subreddits = sorted({i.subreddit for i in group})
            lead.topics = sorted(topics)
            lead.signals = sorted(signals)
            lead.best_item_id = best.id
            lead.best_item_url = best.permalink
            lead.best_item_title = best.title
            lead.best_item_snippet = snippet
            lead.updated_at = now
            upserted += 1
    log.info("Leads refreshed: %d authors at or above score %.1f", upserted, min_score)
    return upserted


EXPORT_COLUMNS = [
    "username", "profile_url", "segment", "lead_score", "status", "items_count", "high_intent_count",
    "last_seen", "best_item_url", "best_item_title", "best_item_snippet", "signals", "subreddits",
    "topics", "link_karma", "comment_karma", "account_age_days", "accepts_pms", "notes", "contacted_at",
]


def export_leads(db: Database, out: Path, *, min_score: float, statuses: list[str] | None,
                 segment: str | None, limit: int | None) -> int:
    stmt = select(Lead).where(Lead.lead_score >= min_score)
    if statuses:
        stmt = stmt.where(Lead.status.in_(statuses))
    if segment:
        stmt = stmt.where(Lead.segment == segment)
    stmt = stmt.order_by(Lead.lead_score.desc(), Lead.last_seen.desc())
    if limit:
        stmt = stmt.limit(limit)
    now = utcnow()
    out.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with db.session() as s, out.open("w", newline="", encoding="utf-8-sig") as fh:
        writer = csv.DictWriter(fh, fieldnames=EXPORT_COLUMNS)
        writer.writeheader()
        for lead in s.scalars(stmt):
            created = _aware(lead.account_created)
            writer.writerow({
                "username": lead.username,
                "profile_url": f"https://www.reddit.com/user/{lead.username}",
                "segment": lead.segment or "",
                "lead_score": lead.lead_score,
                "status": lead.status,
                "items_count": lead.items_count,
                "high_intent_count": lead.high_intent_count,
                "last_seen": _fmt(lead.last_seen),
                "best_item_url": lead.best_item_url or "",
                "best_item_title": lead.best_item_title or "",
                "best_item_snippet": lead.best_item_snippet or "",
                "signals": "; ".join(lead.signals or []),
                "subreddits": "; ".join(lead.subreddits or []),
                "topics": "; ".join(lead.topics or []),
                "link_karma": lead.link_karma if lead.link_karma is not None else "",
                "comment_karma": lead.comment_karma if lead.comment_karma is not None else "",
                "account_age_days": (now - created).days if created else "",
                "accepts_pms": "" if lead.accepts_pms is None else lead.accepts_pms,
                "notes": lead.notes or "",
                "contacted_at": _fmt(lead.contacted_at),
            })
            count += 1
    return count


def _fmt(value: dt.datetime | None) -> str:
    v = _aware(value)
    return v.strftime("%Y-%m-%d %H:%M UTC") if v else ""
