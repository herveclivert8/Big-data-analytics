"""Polite fetching and raw (bronze) storage, adapted from the Assignment 2 starter code.

Rules this module enforces (see "Playing fair with websites and data"):
  * every request says who we are (User-Agent with a contact email),
  * robots.txt is checked and respected,
  * one request at a time, with a pause of at least one second,
  * raw answers are saved as they came, so we never need to re-download.
"""
import gzip
import json
import os
import time
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urlparse
from urllib.robotparser import RobotFileParser

import requests

# Set BDA_USER_AGENT in your shell, e.g.
#   export BDA_USER_AGENT="AIMS-BDA-2026-A2-group4/1.0 (contact: your.name@aims.ac.rw)"
USER_AGENT = os.environ.get(
    "BDA_USER_AGENT",
    "AIMS-BDA-2026-A2-group4/1.0 (contact: set BDA_USER_AGENT)",
)

session = requests.Session()
session.headers["User-Agent"] = USER_AGENT
_robots = {}  # one robots.txt per website, read once


def allowed(url):
    """True if the website's robots.txt lets our User-Agent fetch this url."""
    parts = urlparse(url)
    root = f"{parts.scheme}://{parts.netloc}"
    if root not in _robots:
        parser = RobotFileParser()
        r = session.get(root + "/robots.txt", timeout=30)
        if r.status_code in (401, 403):
            parser.disallow_all = True
        elif r.status_code >= 400:
            parser.allow_all = True
        else:
            parser.parse(r.text.splitlines())
        _robots[root] = parser
    return _robots[root].can_fetch(USER_AGENT, url)


def fetch(url, pause=1.0, **kwargs):
    """Fetch one page politely: check robots.txt, say who we are, then pause."""
    if not allowed(url):
        raise PermissionError(f"robots.txt does not allow {url}")
    response = session.get(url, timeout=30, **kwargs)
    response.raise_for_status()
    time.sleep(pause)
    return response


def save_raw(source, name, payload, root="data/bronze"):
    """Keep the raw answer, with the date we collected it, before any cleaning."""
    folder = Path(root) / f"source={source}" / f"ingest_date={date.today()}"
    folder.mkdir(parents=True, exist_ok=True)
    record = {"collected_at": datetime.now(timezone.utc).isoformat(), "payload": payload}
    path = folder / f"{name}.json.gz"
    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(record, f)
    return path


def find_raw(source, name, root="data/bronze"):
    """Return the newest saved copy of `name` from any ingest date, or None."""
    hits = sorted(Path(root).glob(f"source={source}/ingest_date=*/{name}.json.gz"))
    return hits[-1] if hits else None


def load_raw(path):
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return json.load(f)
