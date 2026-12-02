# Reddit lead scraper (no Reddit API keys, no proxies)

Finds Reddit users who need GPU compute (**renters**) or have idle GPUs (**suppliers**) for
[Rackloom](https://rackloom.in), stores everything in a database, and turns the authors into a
scored lead list you can export and track.

## Data sources

| `SCRAPER_SOURCE` | what it uses | status (2026-12-02) |
|---|---|---|
| `arctic` **(default)** | [Arctic Shift](https://github.com/ArthurHeitmann/arctic_shift), a free public Reddit archive API. No key, no proxies, not affected by Reddit IP blocks | **working**: live test scanned 631 posts and saved 12 matching posts plus 147 comments, 0 errors |
| `reddit` | Reddit's own public `.json` endpoints via `proxies.txt` (the data-universe `RedditJsonScraper` method) | **blocked**: Reddit sends HTML block pages to all 10 proxies, the home connection and the AWS server |

### How the arctic source works

Arctic Shift's rate limit is strict and load-based, and keyword search on busy subreddits times out.
So the scraper does not use server-side search. For every subreddit listed in `topics.csv` it:

1. walks the subreddit's posts once per run (newest first, back to the last run's watermark),
2. matches each post locally against **all** topics that list that subreddit, so a subreddit
   shared by 5 topics is crawled once, not 5 times,
3. fetches the comment threads of matching posts.

Requests are sequential and paced (`SCRAPER_ARCTIC_MIN_INTERVAL`, default 4 s). When the server answers
"slow down", the client waits for the `x-ratelimit-reset` time it sends, then retries. In the live test that cost about 90 s
of waiting across 21 requests. Arctic Shift is a free hobby service ("no uptime guarantees", "be
considerate"), so keep the pacing polite.

Things to know:
* **First run is a backfill.** It reads up to `SCRAPER_ARCTIC_MAX_SCAN_PER_SUB` (2000) posts per subreddit
  back to each topic's `time_filter`. With all ~30 subreddits that can take an hour or more. Later runs
  only read new posts and take minutes.
* Data is archived the moment it is posted. Upvote and comment counts read 0/1 for the first ~36 h, so posts
  younger than 3 days get their comments re-checked every `SCRAPER_COMMENT_REFRESH_HOURS`.
* Every topic needs `subreddits`. Topics without them are skipped with an error in the run log.
* `leads enrich` (karma / account age) needs Reddit's own endpoints, so it is skipped in arctic mode.
* `mode`, `sort` and `query` in `topics.csv` only apply to the `reddit` source. The arctic source always uses
  keyword matching.

## Setup

```bash
python -m venv .venv
# Windows: .venv\Scripts\python ...   Linux: .venv/bin/python ...
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m reddit_leads init        # creates data/reddit_leads.db, validates config files
```

The package sets `DISABLE_SQLALCHEMY_CEXT_RUNTIME=1`, because Windows Smart App Control blocks SQLAlchemy's
compiled DLLs on Windows. The setting has no effect on Linux.

## Daily use

```bash
python -m reddit_leads scrape                          # all enabled topics (incremental after first run)
python -m reddit_leads scrape --topic idle_gpu_owners  # one topic
python -m reddit_leads scrape --full                   # ignore watermarks, re-read the whole time window
python -m reddit_leads scrape --loop --interval 3600   # run forever, hourly

python -m reddit_leads leads top --segment renter      # best uncontacted leads
python -m reddit_leads leads export --min-score 3 --status new --out exports/leads.csv
python -m reddit_leads leads status some_user contacted --note "replied in thread"
python -m reddit_leads leads refresh --min-score 2     # rebuild leads with a different threshold
python -m reddit_leads stats
```

On a Linux server, use cron (`0 * * * * cd /opt/reddit_scrapper && .venv/bin/python -m reddit_leads scrape >> logs/cron.log 2>&1`)
or a systemd service running `scrape --loop`. Don't run both at the same time.

Lead statuses: `new, qualified, contacted, replied, meeting, won, lost, not_interested, do_not_contact`.
Scores are recomputed on every run, but **status, notes and contacted_at are never overwritten**.

## Tuning lead quality

* `SCRAPER_LEAD_MIN_SCORE` (default 3): an author becomes a lead when their best item reaches this score.
  People who merely mention using RunPod or Vast typically score 1–2.5. They are good competitor-switch
  prospects, but they don't ask for anything. Use `2` to include them.
* `intent_signals.csv`: `pattern,weight,segment,kind` (`kind` = `phrase` or `regex`). Item score = sum of
  matched weights. Negative weights penalise self-promotion and sales posts. Segment = the segment with the
  highest positive weight.
* Lead score = best item score + bonus for repeated intent + recency (≤7 days +1.5, ≤30 days +0.75).

## topics.csv

| column | meaning |
|---|---|
| `enabled` | `true`/`false` |
| `topic` | unique name |
| `segment` | `renter`, `supplier` or `any` (fallback segment for matched items) |
| `keywords` | `;`-separated. Matched case-insensitively as whole words. Plurals, hyphens and spacing are tolerant (`fine-tune` ~ `fine tune` ~ `finetune`, `gpu` ~ `gpus`) |
| `subreddits` | `;`-separated, no `r/`. **Required for the arctic source** |
| `time_filter` | how far back the first run reads: `hour, day, week, month, year, all` (all = 365 days) |
| `fetch_comments` | also harvest comment threads of matching posts |
| `query`, `mode`, `sort`, `max_posts` | `reddit` source only |

The subreddit lists are suggestions; prune the ones that produce noise.

## Database

`items` (posts + comments, upserted), `item_topics`, `leads` (one per author, with CRM fields),
`topic_state` (watermarks; arctic uses topic `__arctic__` per subreddit), `scrape_runs` (audit log).
SQLite by default. For Postgres, run `pip install "psycopg[binary]"` and set
`SCRAPER_DATABASE_URL=postgresql+psycopg://user:pass@host/db`.

All settings are listed in `.env.example` (`SCRAPER_*` variables, all optional).

## Project layout

```
reddit_leads/
  arctic.py    Arctic Shift client (paced, honours "slow down") + subreddit-crawl scraper   [default]
  client.py    Reddit .json client: proxies, retries, block detection                         [reddit]
  proxies.py   proxy pool: per-proxy pacing, rate-limit headers, cooldowns                     [reddit]
  scraper.py   BaseScraper (run log, scoring) + RedditScraper
  parser.py    post/comment -> row
  topics.py    topics.csv loader, validation, local keyword matching
  leads.py     intent scoring, lead aggregation, CSV export
  db.py        SQLAlchemy models + upserts
  cli.py       commands
tests/test_offline.py   (python -m pytest -q)
```

## Outreach

Reddit's rules treat unsolicited bulk DMs as spam, and accounts that send them get suspended. Most of these
leads are better reached by a genuinely helpful reply in the thread they posted, or through the
website or LinkedIn they link. Mark anyone who says no as `do_not_contact`.
