"""Polite fetching and raw (bronze) storage, adapted from the Assignment 2 starter code.

Any of our programs can use this file to download web pages and save them.
It follows the course rules in "Playing fair with websites and data":
  * every request says who we are (User-Agent with a contact email),
  * robots.txt is checked and respected,
  * one request at a time, with a pause of at least one second,
  * raw answers are saved as they came, so we never need to re-download.

Functions in this file:
  fetch(url)                     download one page politely
  allowed(url)                   check robots.txt (fetch uses it for you)
  save_raw(source, name, data)   save a downloaded page in data/bronze
  find_raw(source, name)         look for a page we saved before
  load_raw(path)                 open a saved page
"""

# =============================================================================
# IMPORTS: tools we borrow from Python's libraries
# =============================================================================
import gzip                                   # compresses saved files so they take less space
import json                                   # saves and reads data as JSON text
import os                                     # reads environment variables (BDA_USER_AGENT)
import time                                   # lets us pause between downloads
from datetime import date, datetime, timezone # today's date and the time of collection
from pathlib import Path                      # creates folders and works with file paths
from urllib.parse import urlparse             # splits a web address into its parts
from urllib.robotparser import RobotFileParser  # reads robots.txt and answers "allowed?"

import requests                               # downloads web pages


# =============================================================================
# WHO WE ARE: the User-Agent sent with every request
# =============================================================================

# A User-Agent is a short text sent with every download, telling the website who
# is asking and how to contact us. The course rules require it.
# It is read from an environment variable, so no email is written in the code.
# Set it once in the terminal before running our programs:
#   export BDA_USER_AGENT="AIMS-BDA-2026-A2-group4/1.0 (contact: your.name@aims.ac.rw)"
# If it is not set, the placeholder text below is used instead.
USER_AGENT = os.environ.get(
    "BDA_USER_AGENT",
    "AIMS-BDA-2026-A2-group4/1.0 (contact: set BDA_USER_AGENT)",
)

# A session is like one browser window that we reuse for every download.
# We give it our User-Agent once, and every request it makes carries it.
session = requests.Session()
session.headers["User-Agent"] = USER_AGENT

# A memory of the robots.txt rules of each website, so that we read each
# website's robots.txt only once, not before every page.
#   e.g. {"https://en.wikipedia.org": <Wikipedia's rules>}
_robots = {}


# =============================================================================
# DOWNLOADING POLITELY
# =============================================================================

def allowed(url):
    """Answer True if the website's robots.txt lets us download this url.

    robots.txt is a file every website keeps at its main address
    (e.g. https://en.wikipedia.org/robots.txt). It lists the parts of the
    site that programs like ours must not visit.
    """
    # Find the website's main address:
    #   "https://en.wikipedia.org/wiki/Stata" -> "https://en.wikipedia.org"
    parts = urlparse(url)
    root = f"{parts.scheme}://{parts.netloc}"

    # If we have not read this website's robots.txt yet, read it now (once).
    if root not in _robots:
        parser = RobotFileParser()
        r = session.get(root + "/robots.txt", timeout=30)

        if r.status_code in (401, 403):
            # 401/403 = "you are not allowed in": the site refuses us, so fetch nothing.
            parser.disallow_all = True
        elif r.status_code >= 400:
            # Another error, e.g. 404 = "not found": the site has no robots.txt,
            # which means it sets no rules, so everything is allowed.
            parser.allow_all = True
        else:
            # The site has a robots.txt: read its rules line by line.
            parser.parse(r.text.splitlines())

        _robots[root] = parser   # remember the rules for next time

    # Ask the rules: may our User-Agent download this url?
    return _robots[root].can_fetch(USER_AGENT, url)


def fetch(url, pause=1.0, **kwargs):
    """Download one page politely and give back the response.

    1. Check robots.txt, and refuse if the page is not allowed.
    2. Download it, saying who we are (our session carries the User-Agent).
    3. Pause (1 second by default) so we never send requests too quickly.

    Use .text on the result to get the HTML:   html = fetch(url).text
    (**kwargs passes any extra options on to requests, e.g. headers=...)
    """
    # 1. Respect robots.txt: stop with an error if we are not allowed.
    if not allowed(url):
        raise PermissionError(f"robots.txt does not allow {url}")

    # 2. Download the page. Give up after 30 seconds if the site does not answer.
    response = session.get(url, timeout=30, **kwargs)

    # Stop with an error if the download failed (e.g. 404 = page not found),
    # instead of carrying on with an error page by mistake.
    response.raise_for_status()

    # 3. Wait before the next request: one request at a time, with a pause.
    time.sleep(pause)
    return response


# =============================================================================
# SAVING AND READING RAW DATA (the bronze layer)
# =============================================================================
# "Bronze" means the raw data, kept exactly as it came, before any cleaning.
# Files are saved in folders like:
#   data/bronze/source=wikipedia/ingest_date=2026-12-10/List_of_statistical_software.json.gz
#               ^ where it came from  ^ the day we collected it  ^ the page name
# Spark can later read the whole folder at once and turn "source" and
# "ingest_date" into columns.

def save_raw(source, name, payload, root="data/bronze"):
    """Save one raw answer in data/bronze, with the time we collected it.

    source  - where it came from, e.g. "wikipedia"
    name    - the file name to use, e.g. "List_of_statistical_software"
    payload - what we downloaded (here: the url and the HTML)
    Gives back the path of the saved file.
    """
    # Build the folder path for today, and create it if it does not exist yet.
    folder = Path(root) / f"source={source}" / f"ingest_date={date.today()}"
    folder.mkdir(parents=True, exist_ok=True)

    # Wrap the data together with the exact time of collection (in UTC).
    record = {"collected_at": datetime.now(timezone.utc).isoformat(), "payload": payload}

    # Write it as compressed JSON (.json.gz): the same data, but smaller on disk.
    path = folder / f"{name}.json.gz"
    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(record, f)
    return path


def find_raw(source, name, root="data/bronze"):
    """Look for a page we saved before, on any day.

    Gives back the path of the newest saved copy, or None if we never saved it.
    Our programs call this first, so they never download the same page twice.
    """
    # Search every ingest_date folder for a file with this name.
    # (the * means "any date")
    hits = sorted(Path(root).glob(f"source={source}/ingest_date=*/{name}.json.gz"))

    # Sorted by date, so the last one is the newest. None if nothing was found.
    return hits[-1] if hits else None


def load_raw(path):
    """Open a file saved by save_raw and give back its contents.

    The result looks like {"collected_at": "...", "payload": {...}},
    so the HTML of a page is   load_raw(path)["payload"]["html"]
    """
    with gzip.open(path, "rt", encoding="utf-8") as f:   # open the compressed file as text
        return json.load(f)                               # turn the JSON text back into Python data
