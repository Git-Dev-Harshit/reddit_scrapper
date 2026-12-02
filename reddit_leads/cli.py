"""Command-line entry point:  python -m reddit_leads <command> ..."""
from __future__ import annotations

import argparse
import asyncio
import dataclasses
import datetime as dt
import json
import logging
import signal
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path

from sqlalchemy import func, select

from .arctic import ArcticClient, ArcticScraper
from .client import FetchFailed, NotFound, RedditClient
from .config import PROJECT_ROOT, Settings
from .db import Database, Item, Lead, ScrapeRun, utcnow
from .leads import IntentScorer, export_leads, refresh_leads
from .proxies import ProxyPool
from .scraper import RedditScraper
from .topics import load_topics

log = logging.getLogger("reddit_leads")
LEAD_STATUSES = ("new", "qualified", "contacted", "replied", "meeting", "won", "lost", "not_interested",
                 "do_not_contact")


def setup_logging(settings: Settings, verbose: bool) -> None:
    settings.log_dir.mkdir(parents=True, exist_ok=True)
    level = logging.DEBUG if verbose else getattr(logging, settings.log_level, logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(name)s: %(message)s", "%Y-%m-%d %H:%M:%S")
    root = logging.getLogger()
    root.setLevel(level)
    root.handlers.clear()
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(fmt)
    root.addHandler(console)
    fileh = RotatingFileHandler(settings.log_dir / "scraper.log", maxBytes=10_000_000, backupCount=5,
                                encoding="utf-8")
    fileh.setFormatter(fmt)
    root.addHandler(fileh)
    for noisy in ("curl_cffi", "sqlalchemy.engine"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def run_async(coro):
    if sys.platform == "win32":
        # curl_cffi's async transport needs a selector loop on Windows.
        return asyncio.run(coro, loop_factory=asyncio.SelectorEventLoop)
    return asyncio.run(coro)


def make_pool(settings: Settings) -> ProxyPool:
    return ProxyPool.from_file(settings.proxies_file, include_direct=settings.use_direct,
                               min_interval=settings.min_interval_per_proxy)


# ---------------------------------------------------------------------------- commands

def cmd_init(settings: Settings, args) -> int:
    db = Database(settings.database_url)
    db.create_all()
    topics = load_topics(settings.topics_file)
    scorer = IntentScorer.from_csv(settings.signals_file)
    print(f"Database ready: {settings.database_url}")
    print(f"Data source: {settings.source}")
    print(f"Topics: {len(topics)} enabled ({', '.join(t.name for t in topics)})")
    print(f"Intent signals: {len(scorer.signals)}")
    if settings.source == "arctic":
        subs = {s.lower() for t in topics for s in t.subreddits}
        print(f"Subreddits to crawl: {len(subs)}")
        missing = [t.name for t in topics if not t.subreddits]
        if missing:
            print(f"WARNING: topics without subreddits are skipped by the arctic source: {missing}")
    else:
        print(f"Proxy lanes: {len(make_pool(settings))}")
    return 0


async def _scrape_once(settings: Settings, db: Database, args) -> int:
    topics = load_topics(settings.topics_file, only=args.topic)
    if not topics:
        log.error("No enabled topics matched %s", args.topic or "(all)")
        return 2
    scorer = IntentScorer.from_csv(settings.signals_file)
    pool = None
    if settings.source == "arctic":
        client = ArcticClient(settings)
        scraper = ArcticScraper(settings, db, client, scorer)
    else:
        pool = make_pool(settings)
        client = RedditClient(settings, pool)
        scraper = RedditScraper(settings, db, client, scorer)
    try:
        stats = await scraper.run(topics, full=args.full, with_comments=not args.no_comments)
    finally:
        await client.close()
    for name, r in stats.by_topic.items():
        log.info("  %-28s scanned=%-5d kept=%-5d comments=%-5d new=%-5d errors=%d",
                 name, r.scanned, r.saved, r.comments, r.new, len(r.errors))
    log.info("HTTP [%s]: %s", settings.source, json.dumps(client.stats.__dict__))
    for p in pool.stats() if pool else []:
        log.info("  proxy %-22s req=%-4d ok=%-4d fail=%-3d %s", p["proxy"], p["requests"], p["ok"],
                 p["failed"], p["failure_kinds"] or "")
    n = refresh_leads(db, min_score=settings.lead_min_score, excluded=settings.excluded_authors)
    log.info("Done: %d items saved/updated, %d new, %d errors, %d leads", stats.items_seen,
             stats.items_new, stats.errors, n)
    if args.enrich:
        await _enrich(settings, db, limit=args.enrich, min_score=settings.lead_min_score)
    return 0 if stats.errors == 0 else 1


def cmd_scrape(settings: Settings, args) -> int:
    db = Database(settings.database_url)
    db.create_all()
    if not args.loop:
        return run_async(_scrape_once(settings, db, args))

    stop = {"flag": False}

    def _stop(*_):
        stop["flag"] = True
        log.info("Stop requested; finishing current cycle")

    signal.signal(signal.SIGINT, _stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _stop)
    import time
    while not stop["flag"]:
        started = time.monotonic()
        try:
            run_async(_scrape_once(settings, db, args))
        except Exception:
            log.exception("Cycle failed; will retry next interval")
        args.full = False  # only the first cycle may be a full backfill
        wait = max(0.0, args.interval - (time.monotonic() - started))
        log.info("Sleeping %.0f s until next cycle (Ctrl+C to stop)", wait)
        while wait > 0 and not stop["flag"]:
            time.sleep(min(wait, 1.0))
            wait -= 1.0
    return 0


async def _enrich(settings: Settings, db: Database, *, limit: int, min_score: float) -> int:
    if settings.source == "arctic":
        log.warning("Profile enrichment (karma, account age) needs Reddit's own endpoints; "
                    "it is not available with SCRAPER_SOURCE=arctic. Skipping.")
        return 0
    stale = utcnow() - dt.timedelta(days=7)
    with db.session() as s:
        names = list(s.scalars(
            select(Lead.username)
            .where(Lead.lead_score >= min_score)
            .where((Lead.enriched_at.is_(None)) | (Lead.enriched_at < stale))
            .order_by(Lead.lead_score.desc()).limit(limit)))
    if not names:
        log.info("No leads need enrichment")
        return 0
    log.info("Enriching %d lead profile(s)", len(names))
    pool = make_pool(settings)
    sem = asyncio.Semaphore(max(1, len(pool.active)))
    done = 0

    async with RedditClient(settings, pool) as client:
        async def one(name: str) -> None:
            nonlocal done
            async with sem:
                try:
                    about = await client.user_about(name)
                    gone = False
                except NotFound:
                    about, gone = {}, True
                except FetchFailed as exc:
                    log.warning("enrich %s failed: %s", name, exc)
                    return
            with db.Session.begin() as s:
                lead = s.get(Lead, name)
                if not lead:
                    return
                lead.enriched_at = utcnow()
                if gone or about.get("is_suspended"):
                    lead.is_suspended = True
                    return
                lead.is_suspended = False
                lead.link_karma = about.get("link_karma")
                lead.comment_karma = about.get("comment_karma")
                lead.accepts_pms = about.get("accept_pms")
                if about.get("created_utc"):
                    lead.account_created = dt.datetime.fromtimestamp(about["created_utc"], dt.timezone.utc)
            done += 1

        await asyncio.gather(*(one(n) for n in names))
    log.info("Enriched %d/%d", done, len(names))
    return done


def cmd_leads(settings: Settings, args) -> int:
    db = Database(settings.database_url)
    db.create_all()
    if args.leads_cmd == "refresh":
        min_score = args.min_score if args.min_score is not None else settings.lead_min_score
        n = refresh_leads(db, min_score=min_score, excluded=settings.excluded_authors)
        print(f"{n} leads refreshed")
    elif args.leads_cmd == "enrich":
        run_async(_enrich(settings, db, limit=args.limit, min_score=settings.lead_min_score))
    elif args.leads_cmd == "export":
        out = Path(args.out)
        if not out.is_absolute():
            out = PROJECT_ROOT / out
        statuses = [s.strip() for s in args.status.split(",")] if args.status else None
        n = export_leads(db, out, min_score=args.min_score, statuses=statuses, segment=args.segment,
                         limit=args.limit)
        print(f"Exported {n} leads -> {out}")
    elif args.leads_cmd == "status":
        with db.Session.begin() as s:
            lead = s.get(Lead, args.username)
            if not lead:
                print(f"No lead named {args.username}")
                return 1
            lead.status = args.status
            if args.status == "contacted" and not lead.contacted_at:
                lead.contacted_at = utcnow()
            if args.note:
                stamp = utcnow().strftime("%Y-%m-%d")
                lead.notes = (lead.notes + "\n" if lead.notes else "") + f"[{stamp}] {args.note}"
            lead.updated_at = utcnow()
        print(f"{args.username} -> {args.status}")
    elif args.leads_cmd == "top":
        with db.session() as s:
            stmt = select(Lead).where(Lead.status.in_(["new", "qualified"])).order_by(
                Lead.lead_score.desc()).limit(args.limit)
            if args.segment:
                stmt = stmt.where(Lead.segment == args.segment)
            for lead in s.scalars(stmt):
                print(f"{lead.lead_score:5.1f}  {lead.segment or '-':8}  u/{lead.username:24} "
                      f"{(lead.best_item_title or lead.best_item_snippet or '')[:70]}")
                print(f"       {lead.best_item_url}")
    return 0


def cmd_stats(settings: Settings, args) -> int:
    db = Database(settings.database_url)
    db.create_all()
    with db.session() as s:
        posts = s.scalar(select(func.count()).select_from(Item).where(Item.kind == "post"))
        comments = s.scalar(select(func.count()).select_from(Item).where(Item.kind == "comment"))
        scored = s.scalar(select(func.count()).select_from(Item).where(Item.intent_score > 0))
        print(f"Items: {posts} posts, {comments} comments ({scored} with intent signals)")
        print("Leads by segment/status:")
        for seg, status, n in s.execute(select(Lead.segment, Lead.status, func.count())
                                        .group_by(Lead.segment, Lead.status)):
            print(f"  {seg or '-':10} {status:15} {n}")
        print("Last runs:")
        for run in s.scalars(select(ScrapeRun).order_by(ScrapeRun.id.desc()).limit(5)):
            print(f"  #{run.id} {run.started_at:%Y-%m-%d %H:%M} {run.status:11} req={run.requests} "
                  f"items={run.items_seen} new={run.items_new} errors={run.errors}")
    return 0


def cmd_proxies(settings: Settings, args) -> int:
    """Send one lightweight request through every proxy and report which ones work."""
    pool = make_pool(settings)

    async def check() -> None:
        settings_one_try = dataclasses.replace(settings, max_retries=1)
        for proxy in pool.proxies:
            single = ProxyPool([proxy.url], settings.min_interval_per_proxy)
            async with RedditClient(settings_one_try, single) as client:
                try:
                    await client.get_json("/r/MachineLearning/about.json")
                    verdict = "OK"
                except NotFound as exc:
                    verdict = f"OK (reddit answered: {exc})"
                except FetchFailed as exc:
                    verdict = f"FAIL {str(exc).split(': ', 1)[-1]}"
            print(f"  {proxy.label:24} {verdict}")

    run_async(check())
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="reddit_leads", description="Reddit lead scraper (no API keys needed)")
    p.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    p.add_argument("--env-file", help="path to .env (default: project .env)")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init", help="create DB tables and validate topics/signals/proxies")

    sc = sub.add_parser("scrape", help="scrape topics from topics.csv")
    sc.add_argument("--topic", action="append", help="only this topic (repeatable)")
    sc.add_argument("--full", action="store_true", help="ignore incremental watermark (backfill)")
    sc.add_argument("--no-comments", action="store_true", help="skip comment harvesting")
    sc.add_argument("--enrich", type=int, default=0, metavar="N",
                    help="afterwards enrich up to N top leads with profile data")
    sc.add_argument("--loop", action="store_true", help="run forever, one cycle every --interval seconds")
    sc.add_argument("--interval", type=int, default=3600, help="seconds between cycles in --loop mode")

    ld = sub.add_parser("leads", help="lead management")
    lsub = ld.add_subparsers(dest="leads_cmd", required=True)
    r = lsub.add_parser("refresh", help="recompute leads from scored items")
    r.add_argument("--min-score", type=float)
    e = lsub.add_parser("enrich", help="fetch karma / account age for top leads")
    e.add_argument("--limit", type=int, default=100)
    x = lsub.add_parser("export", help="export leads to CSV")
    x.add_argument("--out", default="exports/leads.csv")
    x.add_argument("--min-score", type=float, default=0.0)
    x.add_argument("--status", help="comma-separated statuses, e.g. new,qualified")
    x.add_argument("--segment", choices=["renter", "supplier"])
    x.add_argument("--limit", type=int)
    st = lsub.add_parser("status", help="update a lead's outreach status")
    st.add_argument("username")
    st.add_argument("status", choices=LEAD_STATUSES)
    st.add_argument("--note")
    t = lsub.add_parser("top", help="print the best uncontacted leads")
    t.add_argument("--limit", type=int, default=20)
    t.add_argument("--segment", choices=["renter", "supplier"])

    sub.add_parser("stats", help="database summary")
    sub.add_parser("proxies", help="check every proxy against Reddit")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    settings = Settings.load(args.env_file)
    setup_logging(settings, args.verbose)
    handlers = {"init": cmd_init, "scrape": cmd_scrape, "leads": cmd_leads, "stats": cmd_stats,
                "proxies": cmd_proxies}
    try:
        return handlers[args.cmd](settings, args)
    except (FileNotFoundError, ValueError) as exc:
        log.error("%s", exc)
        return 2
    except KeyboardInterrupt:
        log.warning("Interrupted")
        return 130
