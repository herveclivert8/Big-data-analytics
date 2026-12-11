"""Polite downloading and saving of raw pages (adapted from the course starter code)."""
import gzip
import json
import os
import time
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urlparse
from urllib.robotparser import RobotFileParser

import requests

# Who we are: read from the BDA_USER_AGENT environment variable, so no email is in the code.
USER_AGENT = os.environ.get(
    "BDA_USER_AGENT",
    "AIMS-BDA-2026-A2-group4/1.0 (contact: set BDA_USER_AGENT)",
)

# One reusable connection that sends our User-Agent with every request.
session = requests.Session()
session.headers["User-Agent"] = USER_AGENT

# robots.txt rules of each website, so each one is read only once.
_robots = {}


def allowed(url):
    """True if the website's robots.txt lets us download this url."""
    parts = urlparse(url)
    root = f"{parts.scheme}://{parts.netloc}"           # e.g. https://en.wikipedia.org
    if root not in _robots:
        parser = RobotFileParser()
        r = session.get(root + "/robots.txt", timeout=30)
        if r.status_code in (401, 403):                 # site refuses us: nothing allowed
            parser.disallow_all = True
        elif r.status_code >= 400:                      # no robots.txt: everything allowed
            parser.allow_all = True
        else:
            parser.parse(r.text.splitlines())
        _robots[root] = parser
    return _robots[root].can_fetch(USER_AGENT, url)


def fetch(url, pause=1.0, **kwargs):
    """Download one page politely: check robots.txt, download, then wait 1 second."""
    if not allowed(url):
        raise PermissionError(f"robots.txt does not allow {url}")
    response = session.get(url, timeout=30, **kwargs)
    response.raise_for_status()                         # stop if the download failed
    time.sleep(pause)
    return response


def save_raw(source, name, payload, root="data/bronze"):
    """Save a raw page in data/bronze/source=.../ingest_date=.../name.json.gz."""
    folder = Path(root) / f"source={source}" / f"ingest_date={date.today()}"
    folder.mkdir(parents=True, exist_ok=True)
    record = {"collected_at": datetime.now(timezone.utc).isoformat(), "payload": payload}
    path = folder / f"{name}.json.gz"
    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(record, f)
    return path


def find_raw(source, name, root="data/bronze"):
    """Path of the newest saved copy of a page, or None if we never saved it."""
    hits = sorted(Path(root).glob(f"source={source}/ingest_date=*/{name}.json.gz"))
    return hits[-1] if hits else None


def load_raw(path):
    """Open a page saved by save_raw."""
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return json.load(f)
