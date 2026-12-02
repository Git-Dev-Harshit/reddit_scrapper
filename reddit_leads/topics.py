"""Load and validate topics.csv."""
from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from pathlib import Path

VALID_MODES = {"search", "listing", "auto"}
VALID_TIME = {"hour", "day", "week", "month", "year", "all"}
VALID_SORT = {"new", "relevance", "top", "comments", "hot"}
MAX_SUBS_PER_REQUEST = 10  # /r/a+b+c/... multi-subreddit requests
SUBREDDIT_RE = re.compile(r"^[A-Za-z0-9_]{2,21}$")


@dataclass(frozen=True)
class Topic:
    name: str
    segment: str
    keywords: tuple[str, ...]
    query: str
    subreddits: tuple[str, ...]
    mode: str
    sort: str
    time_filter: str
    max_posts: int
    fetch_comments: bool

    def scopes(self) -> list[str | None]:
        """Subreddit groups to query; None = all of Reddit."""
        if not self.subreddits:
            return [None]
        subs = list(self.subreddits)
        return ["+".join(subs[i:i + MAX_SUBS_PER_REQUEST]) for i in range(0, len(subs), MAX_SUBS_PER_REQUEST)]

    def matches(self, text: str) -> bool:
        """Local keyword filter (used in listing mode)."""
        low = text.lower()
        return any(_kw_regex(k).search(low) for k in self.keywords)


_kw_cache: dict[str, re.Pattern] = {}


def _kw_regex(keyword: str) -> re.Pattern:
    pat = _kw_cache.get(keyword)
    if pat is None:
        words = [re.escape(w) for w in re.split(r"[\s\-_]+", keyword.lower()) if w]
        # words may be joined by space/hyphen/underscore or nothing ("fine tune" ~ "fine-tune" ~ "finetune");
        # an optional trailing "s"/"es" lets "gpu" match "gpus".
        pat = re.compile(r"(?<!\w)" + r"[\s\-_]*".join(words) + r"(?:e?s)?(?!\w)")
        _kw_cache[keyword] = pat
    return pat


def build_query(keywords: tuple[str, ...]) -> str:
    parts = [f'"{k}"' if " " in k else k for k in keywords]
    return " OR ".join(parts)


def _split(value: str | None) -> tuple[str, ...]:
    if not value:
        return ()
    return tuple(v.strip() for v in re.split(r"[;|]", value) if v.strip())


def _truthy(value: str | None, default: bool) -> bool:
    if value is None or not value.strip():
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


def load_topics(path: Path, only: list[str] | None = None) -> list[Topic]:
    if not path.exists():
        raise FileNotFoundError(f"Topics file not found: {path}")
    topics: list[Topic] = []
    errors: list[str] = []
    wanted = {o.lower() for o in only} if only else None
    with path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        required = {"topic", "keywords"}
        missing = required - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"{path.name} is missing column(s): {', '.join(sorted(missing))}")
        for lineno, row in enumerate(reader, start=2):
            row = {k.strip().lower(): (v or "").strip() for k, v in row.items() if k}
            name = row.get("topic", "")
            if not name or name.startswith("#"):
                continue
            if not _truthy(row.get("enabled"), True):
                continue
            if wanted and name.lower() not in wanted:
                continue
            keywords = _split(row.get("keywords"))
            query = row.get("query") or build_query(keywords)
            subs = tuple(s.removeprefix("r/").removeprefix("/r/") for s in _split(row.get("subreddits")))
            mode = (row.get("mode") or "auto").lower()
            sort = (row.get("sort") or "new").lower()
            tfilter = (row.get("time_filter") or "month").lower()
            try:
                max_posts = int(row.get("max_posts") or 250)
            except ValueError:
                max_posts = -1

            problems = []
            if not keywords and not row.get("query"):
                problems.append("needs keywords or query")
            if mode not in VALID_MODES:
                problems.append(f"mode must be one of {sorted(VALID_MODES)}")
            if mode == "listing" and not subs:
                problems.append("listing mode needs subreddits")
            if sort not in VALID_SORT:
                problems.append(f"sort must be one of {sorted(VALID_SORT)}")
            if tfilter not in VALID_TIME:
                problems.append(f"time_filter must be one of {sorted(VALID_TIME)}")
            if max_posts <= 0:
                problems.append("max_posts must be a positive integer")
            bad_subs = [s for s in subs if not SUBREDDIT_RE.match(s)]
            if bad_subs:
                problems.append(f"invalid subreddit name(s): {bad_subs}")
            if len(query) > 512:
                problems.append("search query longer than 512 chars; split the topic")
            if problems:
                errors.append(f"line {lineno} ({name}): " + "; ".join(problems))
                continue

            topics.append(Topic(
                name=name,
                segment=(row.get("segment") or "any").lower(),
                keywords=keywords,
                query=query,
                subreddits=subs,
                mode=mode,
                sort=sort,
                time_filter=tfilter,
                max_posts=max_posts,
                fetch_comments=_truthy(row.get("fetch_comments"), True),
            ))
    if errors:
        raise ValueError("Invalid rows in topics file:\n  " + "\n  ".join(errors))
    names = [t.name for t in topics]
    dupes = {n for n in names if names.count(n) > 1}
    if dupes:
        raise ValueError(f"Duplicate topic names: {sorted(dupes)}")
    return topics
