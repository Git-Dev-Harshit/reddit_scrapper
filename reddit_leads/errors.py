"""Exceptions shared by all data sources."""


class NotFound(Exception):
    """Subreddit / user / post does not exist, is banned, private or quarantined."""


class FetchFailed(Exception):
    """All retries exhausted for one request."""


class SourceUnavailable(RuntimeError):
    """The data source cannot be used at all (e.g. every proxy disabled). Aborts the run."""
