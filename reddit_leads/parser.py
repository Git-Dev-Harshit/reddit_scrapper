"""Turn Reddit JSON objects into flat DB rows (mirrors data-universe's _parse_post/_parse_comment)."""
from __future__ import annotations

import datetime as dt
from typing import Any

REDDIT = "https://www.reddit.com"
DELETED = "[deleted]"


def _ts(value: Any) -> dt.datetime:
    try:
        return dt.datetime.fromtimestamp(float(value), tz=dt.timezone.utc)
    except (TypeError, ValueError):
        return dt.datetime.now(dt.timezone.utc)


def _permalink(p: str | None) -> str:
    if not p:
        return ""
    return p if p.startswith("http") else f"{REDDIT}{p}"


def _media(data: dict) -> list[str]:
    urls: list[str] = []
    link = data.get("url_overridden_by_dest") or data.get("url") or ""
    if any(link.lower().endswith(ext) for ext in (".jpg", ".jpeg", ".png", ".gif", ".mp4", ".webm")):
        urls.append(link)
    video = ((data.get("media") or {}).get("reddit_video") or {}).get("fallback_url")
    if video:
        urls.append(video)
    if data.get("gallery_data"):
        for item in (data.get("media_metadata") or {}).values():
            src = (item.get("s") or {}).get("u")
            if src:
                urls.append(src)
    return urls


def _ensure_fullname(data: dict, prefix: str) -> bool:
    """Archive records may carry only `id`; rebuild the Reddit fullname (t3_/t1_ + id)."""
    if data and not data.get("name") and data.get("id"):
        data["name"] = f"{prefix}{data['id']}"
    return bool(data and data.get("name"))


def parse_post(data: dict) -> dict | None:
    if not _ensure_fullname(data, "t3_"):
        return None
    now = dt.datetime.now(dt.timezone.utc)
    link = data.get("url_overridden_by_dest") or data.get("url")
    permalink = _permalink(data.get("permalink"))
    return {
        "id": data["name"],  # fullname, e.g. t3_abc123
        "kind": "post",
        "subreddit": data.get("subreddit") or "",
        "author": data.get("author") or DELETED,
        "author_fullname": data.get("author_fullname"),
        "title": data.get("title") or "",
        "body": data.get("selftext") or "",
        "permalink": permalink,
        "external_url": link if link and link != permalink else None,
        "parent_id": None,
        "link_id": data["name"],
        "flair": data.get("link_flair_text"),
        "created_utc": _ts(data.get("created_utc")),
        "score": data.get("score"),
        "num_comments": data.get("num_comments"),
        "upvote_ratio": data.get("upvote_ratio"),
        "over_18": bool(data.get("over_18")),
        "media": _media(data) or None,
        "is_removed": bool(data.get("removed_by_category")),
        "first_scraped_at": now,
        "last_scraped_at": now,
    }


def parse_comment(data: dict, *, post_title: str | None = None) -> dict | None:
    if not _ensure_fullname(data, "t1_"):
        return None
    now = dt.datetime.now(dt.timezone.utc)
    body = data.get("body") or ""
    return {
        "id": data["name"],  # t1_...
        "kind": "comment",
        "subreddit": data.get("subreddit") or "",
        "author": data.get("author") or DELETED,
        "author_fullname": data.get("author_fullname"),
        "title": post_title,
        "body": body,
        "permalink": _permalink(data.get("permalink")),
        "external_url": None,
        "parent_id": data.get("parent_id"),
        "link_id": data.get("link_id"),
        "flair": data.get("author_flair_text"),
        "created_utc": _ts(data.get("created_utc")),
        "score": data.get("score"),
        "num_comments": None,
        "upvote_ratio": None,
        "over_18": False,
        "media": None,
        "is_removed": body in ("[removed]", "[deleted]"),
        "first_scraped_at": now,
        "last_scraped_at": now,
    }
