"""Offline tests: no network. Run with  .venv\\Scripts\\python -m pytest -q"""
from __future__ import annotations

import asyncio
import csv
import dataclasses
import time
from pathlib import Path

import pytest

from reddit_leads.client import FetchFailed, NotFound, RedditClient
from reddit_leads.config import PROJECT_ROOT, Settings
from reddit_leads.db import Database, Item, Lead, ScrapeRun
from reddit_leads.leads import IntentScorer, export_leads, refresh_leads
from reddit_leads.proxies import ProxyPool, parse_proxy_line
from reddit_leads.scraper import Scraper
from reddit_leads.topics import Topic, build_query, load_topics


def run(coro):
    return asyncio.run(coro)


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    base = Settings.load()
    return dataclasses.replace(
        base, database_url=f"sqlite:///{(tmp_path / 't.db').as_posix()}", min_interval_per_proxy=0.0,
        max_retries=3, log_dir=tmp_path / "logs")


@pytest.fixture(autouse=True)
def no_backoff(monkeypatch):
    async def _noop(attempt):
        return None
    monkeypatch.setattr(RedditClient, "_backoff", staticmethod(_noop))


# ---------------------------------------------------------------- proxies

def test_parse_proxy_line_formats():
    assert parse_proxy_line("1.2.3.4:8080:user:p@ss") == "http://user:p%40ss@1.2.3.4:8080"
    assert parse_proxy_line("1.2.3.4:8080") == "http://1.2.3.4:8080"
    assert parse_proxy_line("socks5://u:p@h:1") == "socks5://u:p@h:1"
    assert parse_proxy_line("# comment") is None
    assert parse_proxy_line("   ") is None


def test_pool_cools_down_blocked_proxy_and_prefers_healthy():
    pool = ProxyPool(["http://a:1", "http://b:2"], min_interval=0.0)

    async def go():
        first = await pool.acquire()
        pool.report_failure(first, "blocked")
        for _ in range(5):
            p = await pool.acquire()
            assert p is not first
    run(go())


def test_pool_disables_on_proxy_auth_and_ratelimit_header_pauses():
    pool = ProxyPool(["http://a:1", "http://b:2"], min_interval=0.0)
    a, b = pool.proxies
    pool.report_failure(a, "proxy_auth")
    assert a.disabled and pool.active == [b]
    pool.report_success(b, {"x-ratelimit-remaining": "1", "x-ratelimit-reset": "100"})
    assert b.cooldown_until > time.monotonic() + 90


# ---------------------------------------------------------------- client response handling

class FakeResp:
    def __init__(self, status, body=None, ctype="application/json; charset=UTF-8", headers=None):
        self.status_code = status
        self._body = body
        self.headers = {"content-type": ctype, **(headers or {})}

    def json(self):
        if isinstance(self._body, str):
            raise ValueError("not json")
        return self._body


class FakeSession:
    def __init__(self, responses):
        self.responses = responses
        self.calls = 0

    async def get(self, url, params=None):
        self.calls += 1
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    async def close(self):
        pass


def _client_with(settings, responses, n_proxies=2):
    pool = ProxyPool([f"http://p{i}:1" for i in range(n_proxies)], min_interval=0.0)
    client = RedditClient(settings, pool)
    shared = FakeSession(responses)
    client._session = lambda proxy: shared
    return client, pool, shared


def test_client_retries_html_block_then_succeeds(settings):
    ok = {"data": {"children": [], "after": None}}
    client, pool, sess = _client_with(settings, [
        FakeResp(200, "<html>Welcome to Reddit</html>", ctype="text/html"),
        FakeResp(200, ok),
    ])
    assert run(client.get_json("/r/x/new.json")) == ok
    assert client.stats.by_kind == {"blocked": 1}
    assert sum(p.failures for p in pool.proxies) == 1


def test_client_private_subreddit_is_notfound_not_block(settings):
    client, pool, _ = _client_with(settings, [FakeResp(403, {"reason": "private"})])
    with pytest.raises(NotFound):
        run(client.get_json("/r/secret/new.json"))
    assert all(p.failures == 0 for p in pool.proxies)


def test_client_gives_up_after_max_retries(settings):
    # 3 lanes so every retry gets a fresh proxy instead of waiting out a 429 cooldown
    client, _, sess = _client_with(settings, [FakeResp(429, {}, headers={"retry-after": "1"})] * 3,
                                   n_proxies=3)
    with pytest.raises(FetchFailed):
        run(client.get_json("/search.json"))
    assert sess.calls == settings.max_retries


# ---------------------------------------------------------------- topics & scoring

def test_project_topics_and_signals_load():
    topics = load_topics(PROJECT_ROOT / "topics.csv")
    assert len(topics) >= 5
    assert all(t.query for t in topics)
    IntentScorer.from_csv(PROJECT_ROOT / "intent_signals.csv")


def test_topic_validation_reports_bad_rows(tmp_path):
    p = tmp_path / "topics.csv"
    p.write_text("topic,keywords,subreddits,mode\nbad,gpu,not a sub!,listing\nok,gpu,,search\n")
    with pytest.raises(ValueError, match="invalid subreddit"):
        load_topics(p)


def test_build_query_and_scopes():
    assert build_query(("rent gpu", "h100")) == '"rent gpu" OR h100'
    t = Topic("t", "renter", ("gpu",), "gpu", tuple(f"s{i}" for i in range(12)), "auto", "new", "week", 10, True)
    assert t.scopes() == ["+".join(f"s{i}" for i in range(10)), "s10+s11"]
    assert t.matches("Need a GPU!") and not t.matches("gpus2go")


def test_scorer_segments():
    scorer = IntentScorer.from_csv(PROJECT_ROOT / "intent_signals.csv")
    s, sig, seg = scorer.score("Where can I rent H100s by the hour?", "Need 8x H100 for fine-tuning, cheaper than runpod")
    assert s >= 6 and seg == "renter"
    s, sig, seg = scorer.score("Rent out my 4090 when idle?", "I have an idle GPU sitting at home, can I make money from it?")
    assert s >= 5 and seg == "supplier"
    s, _, _ = scorer.score("I built a GPU cloud, check out my referral link", "")
    assert s == 0
    assert scorer.score(None, "[removed]")[0] == 0


# ---------------------------------------------------------------- end-to-end with a fake Reddit

def _post(pid, author, title, body, created, sub="LocalLLaMA", num_comments=2):
    return {"kind": "t3", "data": {"name": f"t3_{pid}", "id": pid, "author": author, "title": title,
                                   "selftext": body, "subreddit": sub, "created_utc": created,
                                   "permalink": f"/r/{sub}/comments/{pid}/x/", "score": 5,
                                   "num_comments": num_comments, "upvote_ratio": 0.9, "over_18": False,
                                   "url": f"https://www.reddit.com/r/{sub}/comments/{pid}/x/"}}


def _comment(cid, author, body, pid, created, replies=None):
    return {"kind": "t1", "data": {"name": f"t1_{cid}", "author": author, "body": body, "subreddit": "LocalLLaMA",
                                   "created_utc": created, "permalink": f"/r/LocalLLaMA/comments/{pid}/x/{cid}/",
                                   "parent_id": f"t3_{pid}", "link_id": f"t3_{pid}", "score": 1,
                                   "replies": {"data": {"children": replies or []}} if replies else ""}}


class FakeReddit(RedditClient):
    def __init__(self, settings, fail_search=False):
        super().__init__(settings, ProxyPool(["http://fake:1"], 0.0))
        now = time.time()
        self.fail_search = fail_search
        self.search_calls = 0
        self.posts = [
            _post("a1", "buyer1", "Where can I rent H100s by the hour?", "Need 8x H100 for fine-tuning a 70B", now - 3600),
            _post("a2", "owner1", "Rent out my 4090 when idle?", "My GPU is sitting idle, can I make money?", now - 7200),
            _post("a3", "AutoModerator", "Weekly thread", "Ask questions here: need a gpu?", now - 9000),
        ]

    async def search(self, query, *, subreddits, sort, time_filter, after=None, limit=100):
        self.search_calls += 1
        if self.fail_search:
            raise FetchFailed("blocked")
        if after is None:
            return self.posts[:2], "t3_a2"
        return self.posts[2:], None

    async def subreddit_new(self, subreddits, *, after=None, limit=100):
        return self.posts, None

    async def comments(self, post_id, *, limit):
        now = time.time()
        post = next(p["data"] for p in self.posts if p["data"]["id"] == post_id)
        reply = _comment(f"{post_id}r", "buyer2", "Same here, we need a cheap cloud GPU for inference too", post_id, now)
        flat = [_comment(f"{post_id}c", "helper", "Try vast", post_id, now, replies=[reply])["data"], reply["data"]]
        return post, flat


def _topic(mode="auto", subs=("LocalLLaMA",)):
    return Topic("gpu_rental", "renter", ("rent gpu", "h100", "rent out"), '"rent gpu" OR h100', subs, mode,
                 "new", "month", 50, True)


def test_end_to_end_scrape_leads_export(settings, tmp_path):
    db = Database(settings.database_url)
    db.create_all()
    scorer = IntentScorer.from_csv(PROJECT_ROOT / "intent_signals.csv")

    async def go():
        client = FakeReddit(settings)
        stats = await Scraper(settings, db, client, scorer).run([_topic()])
        return client, stats
    client, stats = run(go())
    r = stats.by_topic["gpu_rental"]
    assert r.scanned == 3 and r.saved == 3 and r.comments == 6 and not r.errors

    with db.session() as s:
        assert s.query(Item).filter_by(kind="comment").count() == 6
        run_row = s.query(ScrapeRun).one()
        assert run_row.status == "ok" and run_row.items_new == 9

    n = refresh_leads(db, min_score=settings.lead_min_score, excluded=settings.excluded_authors)
    with db.session() as s:
        leads = {l.username: l for l in s.query(Lead)}
    assert {"buyer1", "owner1", "buyer2"} <= set(leads) and "AutoModerator" not in leads
    assert leads["buyer1"].segment == "renter" and leads["owner1"].segment == "supplier"
    assert "gpu_rental" in leads["buyer2"].topics  # comment inherits topic from its post

    # CRM status survives a refresh
    with db.Session.begin() as s:
        s.get(Lead, "buyer1").status = "contacted"
    refresh_leads(db, min_score=settings.lead_min_score, excluded=settings.excluded_authors)
    with db.session() as s:
        assert s.get(Lead, "buyer1").status == "contacted"

    out = tmp_path / "leads.csv"
    assert export_leads(db, out, min_score=0, statuses=["new"], segment=None, limit=None) == n - 1
    rows = list(csv.DictReader(out.open(encoding="utf-8-sig")))
    assert rows[0]["profile_url"].startswith("https://www.reddit.com/user/")

    # Second run is incremental and does not re-fetch unchanged comments
    async def again():
        client = FakeReddit(settings)
        calls = {"n": 0}
        orig = client.comments

        async def counting(post_id, *, limit):
            calls["n"] += 1
            return await orig(post_id, limit=limit)
        client.comments = counting
        stats = await Scraper(settings, db, client, scorer).run([_topic()])
        return stats, calls["n"]
    stats2, comment_calls = run(again())
    assert comment_calls == 0 and stats2.items_new == 0


def test_auto_mode_falls_back_to_listing_when_search_blocked(settings):
    db = Database(settings.database_url)
    db.create_all()
    scorer = IntentScorer.from_csv(PROJECT_ROOT / "intent_signals.csv")

    async def go():
        client = FakeReddit(settings, fail_search=True)
        return await Scraper(settings, db, client, scorer).run([_topic()], with_comments=False)
    stats = run(go())
    r = stats.by_topic["gpu_rental"]
    # listing mode applies the local keyword filter: the AutoModerator thread has no keyword match
    assert r.saved == 2 and not r.errors
