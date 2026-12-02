# Reddit lead scraper (no client id / secret)

Finds Reddit users who need GPU compute (**renters**) or have idle GPUs (**suppliers**) for
[Rackloom](https://rackloom.in), stores everything in a database, and turns the authors into a
scored lead list you can export and track.

It uses the same method as `RedditJsonScraper` in
[macrocosm-os/data-universe](https://github.com/macrocosm-os/data-universe) (`scraping/reddit/reddit_json_scraper.py`,
unchanged upstream as of commit `588031c`, 2026-11-27): Reddit's public `.json` endpoints, which need
no OAuth app. On top of that it adds proxy rotation, rate-limit handling, block detection, retries,
incremental scraping, comment harvesting, intent scoring and a lead CRM table.

## Current status (tested 2026-12-02)

* Offline test suite: 12/12 passing (`.venv\Scripts\python -m pytest -q`).
* **Live: Reddit is currently refusing anonymous JSON requests from all 10 proxies in `proxies.txt`.**
  `www.reddit.com/*.json` returns 403 from every IP tested, including a direct connection. `old.reddit.com` returned
  HTML block / "Welcome to Reddit" pages instead of JSON on the live run. The scraper detects
  this, cools the proxy down, falls back from search to subreddit listing, and logs the failure,
  so it will start producing data as soon as it is given IPs Reddit serves JSON to.
  Run `python -m reddit_leads proxies` to check each proxy.

## Setup (Windows)

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
.venv\Scripts\python -m reddit_leads init        # creates data\reddit_leads.db, validates config files
```

The package sets `DISABLE_SQLALCHEMY_CEXT_RUNTIME=1`, because Windows Smart App Control blocks SQLAlchemy's
compiled DLLs on this machine.

## Daily use

```powershell
# scrape every enabled topic (incremental after the first run)
.venv\Scripts\python -m reddit_leads scrape
.venv\Scripts\python -m reddit_leads scrape --topic idle_gpu_owners --full   # one topic, ignore watermark
.venv\Scripts\python -m reddit_leads scrape --loop --interval 3600           # run forever, hourly

# leads
.venv\Scripts\python -m reddit_leads leads top --segment renter               # best uncontacted leads
.venv\Scripts\python -m reddit_leads leads enrich --limit 100                 # karma, account age, accepts PMs
.venv\Scripts\python -m reddit_leads leads export --min-score 4 --status new --out exports\leads.csv
.venv\Scripts\python -m reddit_leads leads status some_user contacted --note "replied in thread"

.venv\Scripts\python -m reddit_leads stats
.venv\Scripts\python -m reddit_leads proxies                                  # health-check proxies
```

Lead statuses: `new, qualified, contacted, replied, meeting, won, lost, not_interested, do_not_contact`.
`leads refresh` / every scrape recomputes scores but **never overwrites status, notes or contacted_at**.

To schedule without `--loop`: Windows Task Scheduler → action
`D:\Side_Hustle\new_reddit_scrapper\.venv\Scripts\python.exe`, arguments `-m reddit_leads scrape`,
start in `D:\Side_Hustle\new_reddit_scrapper`.

## topics.csv

| column | meaning |
|---|---|
| `enabled` | `true`/`false` |
| `topic` | unique name |
| `segment` | `renter`, `supplier` or `any` (default segment for matched items) |
| `keywords` | `;`-separated. Builds the search query (`"a b" OR c`) and the local filter in listing mode |
| `query` | optional raw Reddit search query; overrides `keywords` for search |
| `subreddits` | `;`-separated, no `r/`. Empty = search all of Reddit. Grouped 10 per request (`r/a+b+c`) |
| `mode` | `search`, `listing` (scan `/new` and filter locally) or `auto` (search, fall back to listing) |
| `sort` | `new` (needed for incremental), `relevance`, `top`, `comments`, `hot` |
| `time_filter` | `hour, day, week, month, year, all` |
| `max_posts` | posts scanned per subreddit group per run |
| `fetch_comments` | also harvest comment threads (commenters often have the strongest intent) |

The subreddit lists are suggestions. Missing or private subreddits are skipped with a warning.

## intent_signals.csv

`pattern,weight,segment,kind`. `kind` is `phrase` (case-insensitive, whole words) or `regex`. Item
score = sum of matched weights (negative weights penalise self-promotion, sales posts, etc.). The item's
segment is the one with the highest positive weight. Lead score = best item score + bonus for repeated
intent + recency bonus (≤7 days +1.5, ≤30 days +0.75). Authors below `SCRAPER_LEAD_MIN_SCORE` (3) are not leads.

## Database

`items` (posts + comments, upserted), `item_topics`, `leads` (one per author, with CRM fields),
`topic_state` (incremental watermarks), `scrape_runs` (audit log). SQLite by default. For Postgres:
`pip install "psycopg[binary]"` and set `SCRAPER_DATABASE_URL=postgresql+psycopg://user:pass@host/db`.

All settings are in `.env.example` (`SCRAPER_*` variables, all optional).

## Project layout

```
reddit_leads/
  config.py    settings from env
  proxies.py   proxy pool: per-proxy pacing, x-ratelimit headers, cooldowns, 407 disable
  client.py    JSON client: retries, block detection (HTML/403/429), NotFound vs blocked
  parser.py    post/comment -> row (mirrors data-universe parsing)
  topics.py    topics.csv loader + validation
  scraper.py   orchestration: search/listing, pagination, watermarks, comments
  leads.py     intent scoring, lead aggregation, CSV export
  db.py        SQLAlchemy models + upserts
  cli.py       commands
tests/test_offline.py
```

## Outreach

Reddit's rules treat unsolicited bulk DMs as spam, and accounts that send them get suspended. Most
of these leads are better reached by a genuinely helpful reply in the thread they posted, or through
the website/LinkedIn they link. Mark anyone who says no as `do_not_contact`.
