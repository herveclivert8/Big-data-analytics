"""Stage 1 - Collect job adverts from the free Arbeitnow API (bronze layer).

Pages through https://www.arbeitnow.com/api/job-board-api?page=1, 2, 3... (about 300
adverts per page, newest first, no key needed) and keeps every page as it came:

    data/bronze/source=arbeitnow_jobs/ingest_date=YYYY-MM-DD/run<time>_page00001.json.gz

Usage (from the repository folder)
-----
    python src/collect_arbeitnow.py --test      # 2 pages, into data/test_arbeitnow/
    python src/collect_arbeitnow.py             # everything the API has (run once)
    python src/collect_arbeitnow.py --update    # another day: only the new adverts
    python src/collect_arbeitnow.py --check     # count the adverts in two ways

Needs BDA_USER_AGENT (in config/.env or with export): group name and contact e-mail.

Good to know
------------
* Power cut: progress is saved after every page. Run the same command again and it
  continues with the next page.
* The API is a live list: new adverts push the others down, so one advert can appear on
  two pages. We keep the pages as they are; the silver step keeps one row per `slug`.
  An advert removed during the collection can also make us miss one: we cannot see that.
* The API only lists current adverts. --update, run on other days, adds new ones and
  stops at the first page where we already know every advert.
* Some adverts contain e-mails or phone numbers. Bronze stays on our computers (never in
  git); they must be removed before silver.
* Credit: Arbeitnow asks users of the API to link back to https://www.arbeitnow.com
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent      # the repository folder


def load_env(path=ROOT / "config" / ".env"):
    """Read the KEY = value lines of config/.env. Variables already set win."""
    if path.exists():
        for line in path.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


load_env()                                         # before polite.py reads BDA_USER_AGENT
sys.path.insert(0, str(ROOT / "src"))
from polite import USER_AGENT, fetch, load_raw, save_raw  # noqa: E402

API_URL = "https://www.arbeitnow.com/api/job-board-api"
SOURCE = "arbeitnow_jobs"
PAUSE = 2.0                        # seconds between calls: the API asks us not to abuse it
MAX_PAGES = 300                    # safety stop, in case the list never ends


def check_user_agent():
    if any(x in USER_AGENT for x in ("set BDA_USER_AGENT", "your.name@", "<")):
        raise SystemExit("Set BDA_USER_AGENT in config/.env: our group name and a real "
                         "contact e-mail.")


def get_page(page, retries=4):
    """One page of adverts, through polite.fetch (robots.txt, User-Agent, pause).
    Tries again, waiting longer each time, if the network or the server fails."""
    for attempt in range(retries + 1):
        try:
            payload = fetch(f"{API_URL}?page={page}", pause=PAUSE).json()
            if not isinstance(payload.get("data"), list):
                raise SystemExit(f"Page {page} has no list of adverts: did the API change?")
            return payload
        except requests.RequestException as error:
            code = error.response.status_code if error.response is not None else None
            if code is not None and code != 429 and code < 500:
                raise                              # e.g. 403, 404: trying again is useless
            if attempt == retries:
                raise
            wait = 5 * 2 ** attempt
            print(f"  {error}: waiting {wait} s before trying again")
            time.sleep(wait)


# ---------------------------------------------------------------- what we already have
def bronze_files(bronze):
    return sorted((bronze / f"source={SOURCE}").glob("ingest_date=*/*.json.gz"))


def known_slugs(bronze):
    """The slug (unique name) of every advert already in bronze."""
    return {job["slug"] for path in bronze_files(bronze)
            for job in load_raw(path)["payload"]["data"]}


def save_progress(state, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")       # write, then rename: no half files
    tmp.write_text(json.dumps(state, indent=2))
    tmp.replace(path)


# ---------------------------------------------------------------- the collector
def collect(bronze, progress_path, update=False, max_pages=MAX_PAGES):
    state = json.loads(progress_path.read_text()) if progress_path.exists() else None
    if state and state["done"] and not update:
        print("Already collected. Use --update to add the adverts published since then.")
        return state
    if state is None or state["done"]:             # start a new run
        state = {"run": datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S"),
                 "update": state is not None, "next_page": 1, "done": False}
    else:
        print(f"Continuing run {state['run']} at page {state['next_page']}")

    known = known_slugs(bronze)
    while not state["done"]:
        page = state["next_page"]
        if page > max_pages:
            print(f"Stopped after {max_pages} pages: the list is NOT complete.")
            break
        payload = get_page(page)
        jobs = payload["data"]
        new = {job["slug"] for job in jobs} - known
        if jobs:
            save_raw(SOURCE, f"run{state['run']}_page{page:05d}", payload, root=bronze)
        known |= new
        last_page = not jobs or not payload.get("links", {}).get("next")
        state["next_page"] = page + 1
        state["done"] = last_page or (state["update"] and not new)
        save_progress(state, progress_path)
        oldest = min((job["created_at"] for job in jobs), default=None)
        day = datetime.fromtimestamp(oldest, timezone.utc).date() if oldest else "-"
        print(f"page {page}: {len(jobs)} adverts, {len(new)} new, oldest {day}")
    print(f"{len(known)} different adverts in bronze")
    return state


def check_bronze(bronze):
    """Count the adverts in two ways: with plain Python, and with Spark reading the
    bronze folder as in the instructions."""
    n_python = len(known_slugs(bronze))
    sys.path.insert(0, str(ROOT))                  # bda.py lives in the repository folder
    import bda
    from pyspark.sql import functions as F

    spark = bda.spark("a2-arbeitnow-stage1")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    raw = spark.read.json(str(bronze / f"source={SOURCE}"))
    jobs = raw.select("ingest_date", F.explode("payload.data").alias("job"))
    month = F.date_format(F.timestamp_seconds("job.created_at"), "yyyy-MM")
    (jobs.groupBy(month.alias("month"))
     .agg(F.count("*").alias("rows"), F.countDistinct("job.slug").alias("adverts"))
     .orderBy("month").show(200))
    n_spark = jobs.select("job.slug").distinct().count()
    spark.stop()
    print(f"different adverts: {n_python} (Python), {n_spark} (Spark): "
          f"{'OK' if n_python == n_spark else 'THEY DIFFER'}")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--test", action="store_true", help="2 pages, into data/test_arbeitnow/")
    ap.add_argument("--update", action="store_true", help="add adverts published since then")
    ap.add_argument("--check", action="store_true", help="count the adverts, no download")
    ap.add_argument("--max-pages", type=int, default=MAX_PAGES)
    args = ap.parse_args()

    data = ROOT / "data" / ("test_arbeitnow" if args.test else "")
    bronze = data / "bronze"
    if args.check:
        if not bronze_files(bronze):
            raise SystemExit(f"No adverts in {bronze}: collect them first.")
        check_bronze(bronze)
        return
    check_user_agent()
    collect(bronze, data / "state" / "arbeitnow_progress.json", update=args.update,
            max_pages=2 if args.test else args.max_pages)


if __name__ == "__main__":
    main()
