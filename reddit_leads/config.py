"""Runtime settings, read from environment variables (and an optional .env file).

Every variable is prefixed with SCRAPER_ so it can live in the same .env as other
projects without clashing. All settings have working defaults.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def _env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(f"SCRAPER_{name}")
    return default if value is None or value.strip() == "" else value.strip()


def _bool(name: str, default: bool) -> bool:
    value = _env(name)
    if value is None:
        return default
    return value.lower() in {"1", "true", "yes", "on"}


def _path(name: str, default: str) -> Path:
    p = Path(_env(name, default))
    return p if p.is_absolute() else PROJECT_ROOT / p


def _sync_db_url(url: str) -> str:
    """Accept async driver URLs (e.g. sqlite+aiosqlite) and map them to sync drivers."""
    replacements = {
        "sqlite+aiosqlite": "sqlite",
        "postgresql+asyncpg": "postgresql+psycopg",
        "postgres://": "postgresql+psycopg://",
    }
    for old, new in replacements.items():
        if url.startswith(old):
            return new + url[len(old):]
    if url.startswith("postgresql://"):
        return "postgresql+psycopg://" + url[len("postgresql://"):]
    return url


@dataclass(frozen=True)
class Settings:
    database_url: str
    source: str  # "arctic" (Arctic Shift archive API) or "reddit" (Reddit's own .json endpoints)
    arctic_base_url: str
    arctic_user_agent: str
    arctic_min_interval: float
    arctic_max_scan_per_sub: int
    arctic_max_waits: int
    base_url: str
    topics_file: Path
    signals_file: Path
    proxies_file: Path
    use_direct: bool
    user_agent: str
    impersonate: str | None
    request_timeout: float
    max_retries: int
    min_interval_per_proxy: float
    max_concurrency: int
    comment_limit: int
    comment_refresh_hours: float
    incremental_overlap_hours: float
    lead_min_score: float
    excluded_authors: frozenset[str]
    log_level: str
    log_dir: Path

    @classmethod
    def load(cls, env_file: str | Path | None = None) -> "Settings":
        load_dotenv(env_file or PROJECT_ROOT / ".env", override=False)

        default_db = f"sqlite:///{(PROJECT_ROOT / 'data' / 'reddit_leads.db').as_posix()}"
        excluded = _env(
            "EXCLUDED_AUTHORS",
            "AutoModerator,[deleted],reddit,RemindMeBot,sneakpeekbot,WikiSummarizerBot,"
            "B0tRank,RepostSleuthBot,SaveVideo,haikusbot,LocalLLaMA-ModTeam",
        )
        impersonate = _env("IMPERSONATE", "chrome")
        source = _env("SOURCE", "arctic").lower()
        if source not in {"arctic", "reddit"}:
            raise ValueError("SCRAPER_SOURCE must be 'arctic' or 'reddit'")
        return cls(
            database_url=_sync_db_url(_env("DATABASE_URL", default_db)),
            source=source,
            # Arctic Shift: free public Reddit archive (https://github.com/ArthurHeitmann/arctic_shift).
            # No key, no proxies. Its rate limit is strict and load-based, so requests are sequential.
            arctic_base_url=_env("ARCTIC_BASE_URL", "https://arctic-shift.photon-reddit.com").rstrip("/"),
            arctic_user_agent=_env("ARCTIC_USER_AGENT", "reddit-leads/1.0"),
            arctic_min_interval=float(_env("ARCTIC_MIN_INTERVAL", "4.0")),
            arctic_max_scan_per_sub=int(_env("ARCTIC_MAX_SCAN_PER_SUB", "2000")),
            arctic_max_waits=int(_env("ARCTIC_MAX_WAITS", "8")),
            # www.reddit.com answers .json with 403 for anonymous clients;
            # old.reddit.com still serves the same JSON payloads.
            base_url=_env("REDDIT_BASE_URL", "https://old.reddit.com").rstrip("/"),
            topics_file=_path("TOPICS_FILE", "topics.csv"),
            signals_file=_path("SIGNALS_FILE", "intent_signals.csv"),
            proxies_file=_path("PROXIES_FILE", "proxies.txt"),
            use_direct=_bool("USE_DIRECT", False),
            user_agent=_env("USER_AGENT", DEFAULT_USER_AGENT),
            impersonate=None if impersonate.lower() in {"none", "off", "false"} else impersonate,
            request_timeout=float(_env("REQUEST_TIMEOUT", "25")),
            max_retries=int(_env("MAX_RETRIES", "5")),
            min_interval_per_proxy=float(_env("MIN_INTERVAL_PER_PROXY", "3.0")),
            max_concurrency=int(_env("MAX_CONCURRENCY", "0")),  # 0 = one worker per proxy
            comment_limit=int(_env("COMMENT_LIMIT", "200")),
            comment_refresh_hours=float(_env("COMMENT_REFRESH_HOURS", "12")),
            incremental_overlap_hours=float(_env("INCREMENTAL_OVERLAP_HOURS", "6")),
            lead_min_score=float(_env("LEAD_MIN_SCORE", "3")),
            excluded_authors=frozenset(a.strip().lower() for a in excluded.split(",") if a.strip()),
            log_level=_env("LOG_LEVEL", "INFO").upper(),
            log_dir=_path("LOG_DIR", "logs"),
        )
