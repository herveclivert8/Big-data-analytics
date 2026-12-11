"""Polite fetching and raw storage. Adapted from the instructor's starter code.

Changes from the starter: the session retries failed calls (make_session), and
check_user_agent() stops us from forgetting to put in our real contact details.
"""
import gzip
import json
import os
import re
import time
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urlparse
from urllib.robotparser import RobotFileParser

import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

ROOT = Path(__file__).resolve().parent.parent      # the repository folder
load_dotenv(ROOT / "config" / ".env")              # secrets stay out of the code and of GitHub

# Say who you are and how to reach you. CHANGE THIS LINE for your group
# (or set BDA_USER_AGENT in config/.env to keep the e-mail out of GitHub).
USER_AGENT = os.environ.get("BDA_USER_AGENT",
                            "AIMS-BDA-2026-A2-group1/1.0 (contact: your.name@aims.ac.rw)")


def check_user_agent():
    if "your.name@" in USER_AGENT:
        raise SystemExit("Edit USER_AGENT in src/collect.py (or BDA_USER_AGENT in config/.env): "
                         "put your group name and a real e-mail.")


def make_session(retries=5, backoff=2.0):
    """Session that retries 429 / 5xx / network errors with growing waits.
    POST is listed on purpose: urllib3 does not retry POST by default."""
    retry = Retry(total=retries, connect=retries, read=retries, status=retries,
                  backoff_factor=backoff, status_forcelist=(429, 500, 502, 503, 504),
                  allowed_methods=frozenset(["GET", "POST"]),
                  respect_retry_after_header=True, raise_on_status=False)
    s = requests.Session()
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.headers["User-Agent"] = USER_AGENT
    return s


session = make_session()
_robots = {}   # one robots.txt per website, read once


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
    """Fetch one WEB PAGE politely (Wikipedia, ...): robots.txt, our User-Agent, a pause."""
    if not allowed(url):
        raise PermissionError(f"robots.txt does not allow {url}")
    response = session.get(url, timeout=30, **kwargs)
    response.raise_for_status()
    time.sleep(pause)
    return response


def save_raw(source, name, payload, root=ROOT / "data" / "bronze"):
    """Keep the raw answer, with the date you collected it, before any cleaning."""
    folder = Path(root) / f"source={source}" / f"ingest_date={date.today()}"
    folder.mkdir(parents=True, exist_ok=True)
    record = {"collected_at": datetime.now(timezone.utc).isoformat(), "payload": payload}
    path = folder / f"{name}.json.gz"
    tmp = path.with_name(path.name + ".tmp")          # write, then rename: no half files
    with gzip.open(tmp, "wt", encoding="utf-8") as f:
        json.dump(record, f)
    tmp.replace(path)
    return path


# The lead and categories of a Wikipedia article (starter code, unchanged)

def lead_and_categories(html):
    """Return (first paragraph, list of categories) of a Wikipedia article page."""
    soup = BeautifulSoup(html, "html.parser")
    body = soup.select_one("div.mw-parser-output")
    lead = ""
    if body is not None:
        for p in body.find_all("p"):
            if p.find_parent("table"):          # skip text inside the infobox
                continue
            text = re.sub(r"\s+([.,;:)])", r"\1", p.get_text(" ", strip=True))
            if text:
                lead = text
                break
    links = soup.select("#mw-normal-catlinks ul li a")
    categories = [a.get_text(strip=True) for a in links]
    return lead, categories
