"""Project filesystem helpers (runtime logs, etc.)."""
from __future__ import annotations

from pathlib import Path

# Relative to process cwd (project root when using main.py / musiclib.py).
LOGS_DIR = Path("logs")


def log_file(name: str) -> Path:
    """Return ``logs/<name>``, creating the logs directory if needed."""
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    return LOGS_DIR / name
