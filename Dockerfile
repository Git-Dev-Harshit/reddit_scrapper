FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY reddit_leads/ reddit_leads/
COPY topics.csv intent_signals.csv ./

# SQLite database, logs and CSV exports live here; mount them as volumes to keep them.
RUN mkdir -p data logs exports
VOLUME ["/app/data", "/app/logs", "/app/exports"]

ENTRYPOINT ["python", "-m", "reddit_leads"]
# Default: scrape every hour, forever. Override with any CLI command, e.g. `stats`.
CMD ["scrape", "--loop", "--interval", "3600"]
