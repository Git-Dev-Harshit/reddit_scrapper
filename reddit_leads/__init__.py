"""Reddit lead scraper built on Reddit's public JSON endpoints (no client id / secret)."""
import os

# Windows Smart App Control / WDAC can block SQLAlchemy's compiled Cython DLLs
# ("An Application Control policy has blocked this file"). The pure-Python
# implementation is functionally identical and fast enough for this workload.
os.environ.setdefault("DISABLE_SQLALCHEMY_CEXT_RUNTIME", "1")

__version__ = "1.0.0"
