"""Make FAKE ReliefWeb pages to test Stages 3 to 5 before the real data arrives.

The pages have the same shape as the API answers saved by src/collect_jobs.py, and we
plant things the pipeline must find, so that we can check it independently:
  * reposts: copies of earlier adverts with a few words changed, sometimes in another
    country; their ids are written to truth.json;
  * personal data: a "How to apply" section with a fake e-mail and phone number, and an
    e-mail in the middle of the text: none of it may reach silver;
  * a trend: Python appears more and more often over the years, Excel stays flat;
  * a trap: "candidates who excel at teamwork" (the verb) must not count as Excel.

NOT REAL DATA: everything goes to data/test/, never to data/bronze/.

    python tests/make_fake_bronze.py --adverts 3000
"""
import argparse
import csv
import json
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
from polite import save_raw  # noqa: E402

COUNTRIES = [("Rwanda", "RWA"), ("Kenya", "KEN"), ("Uganda", "UGA"), ("Ethiopia", "ETH"),
             ("Somalia", "SOM"), ("South Sudan", "SSD"), ("Democratic Republic of the Congo", "COD"),
             ("Nigeria", "NGA"), ("Syrian Arab Republic", "SYR"), ("Afghanistan", "AFG"),
             ("Yemen", "YEM"), ("Bangladesh", "BGD"), ("Colombia", "COL"), ("Ukraine", "UKR"),
             ("Switzerland", "CHE")]
ORGS = ["Org A", "Org B", "Org C", "Org D", "Org E", "Org F", "Org G", "Org H"]
CATEGORIES = ["Information Management", "Monitoring and Evaluation", "Program/Project Management",
              "Administration/Finance", "Logistics/Procurement", "Human Resources",
              "Information and Communications Technology", "Advocacy/Communications"]
EXPERIENCE = ["0-2 years", "3-4 years", "5-9 years", "10+ years"]
TITLES = ["Data Analyst", "Information Management Officer", "M&E Officer", "GIS Specialist",
          "Programme Manager", "Finance Assistant", "Logistics Officer", "HR Officer",
          "Communications Officer", "Database Administrator", "Statistician"]
SKILLS = ["Excel", "Power BI", "Kobo", "ODK", "DHIS2", "SPSS", "Stata", "QGIS", "ArcGIS",
          "SQL", "Tableau", "monitoring and evaluation", "data analysis", "machine learning"]
LANGS = ["English", "French", "Arabic", "Swahili", "Portuguese", "Spanish"]

# a pool of filler words, so that two different adverts share few words
WORDS = ("support team project community partner report field office coordinate ensure "
         "provide develop manage review plan budget health water shelter protection food "
         "security education nutrition emergency response recovery government local staff "
         "training capacity quality strategy donor proposal meeting district region camp "
         "refugee displaced livelihood cash market gender child youth women risk disaster "
         "climate assessment survey indicator target activity output outcome impact system "
         "process policy procedure guideline standard tool document record supply vehicle "
         "warehouse contract payment audit finance account cluster sector review visit").split()


def advert_text(rng, year, title):
    """Markdown text: filler words, some skills (Python rises over time), contacts."""
    k = rng.randint(120, 220)
    words = [rng.choice(WORDS) for _ in range(k)]
    skills = rng.sample(SKILLS, rng.randint(1, 4))
    if rng.random() < 0.05 + 0.04 * (year - 2011):          # 5% in 2011 -> 65% in 2026
        skills.append("Python")
    if rng.random() < 0.6:
        skills.append("R")
    langs = rng.sample(LANGS, rng.randint(1, 2))
    words[10:10] = ["**Requirements:**", "experience", "with"] + [s + "," for s in skills]
    words[40:40] = ["fluent", "in"] + langs + ["."]
    words[60:60] = ["questions", "to", "hr.team@example.org", "."]          # e-mail in text
    if rng.random() < 0.3:
        words[80:80] = ["candidates", "who", "excel", "at", "teamwork", "."]  # the verb
    return (f"## {title}\n\n" + " ".join(words) +
            "\n\n## How to apply\n\nSend your CV to Jane Doe, jane.doe@example.org, "
            "phone +250 788 123 456, before the closing date.")


def edit_words(rng, text, n):
    """Change n words of the advert, not of its "How to apply" part."""
    main, apply = text.split("\n\n## How to apply", 1)
    words = main.split(" ")
    for _ in range(n):
        words[rng.randrange(len(words))] = rng.choice(WORDS)
    return " ".join(words) + "\n\n## How to apply" + apply


def job(job_id, title, body, created, country, rng, collected):
    closing = created + timedelta(days=rng.randint(14, 45))
    return {"id": job_id, "href": f"https://api.reliefweb.int/v2/jobs/{job_id}",
            "fields": {
                "id": job_id, "title": title, "body": body,
                "status": "published" if closing.date() >= collected.date() else "expired",
                "date": {"created": created.isoformat(), "changed": created.isoformat(),
                         "closing": closing.isoformat()},
                "country": [{"id": 1, "name": country[0], "iso3": country[1],
                             "primary": True}],
                "source": [{"id": 1, "name": rng.choice(ORGS),
                            "type": {"id": 1, "name": "Non-governmental Organization"}}],
                "career_categories": [{"id": 1, "name": rng.choice(CATEGORIES)}],
                "experience": [{"id": 1, "name": rng.choice(EXPERIENCE)}],
                "type": [{"id": 1, "name": "Job"}],
                "theme": [{"id": 1, "name": "Coordination"}],
                "language": [{"id": 267, "name": "English", "code": "en"}],
                "url": f"https://reliefweb.int/job/{job_id}"}}


def write_vocabulary(path):
    """A small vocabulary in the Stage 2 format (skill, report_as, ambiguous, source_page)."""
    same = {"microsoft excel": "excel", "kobotoolbox": "kobo", "open data kit": "odk"}
    ambiguous = {"r", "excel", "go", "mean"}
    names = sorted({s.lower() for s in SKILLS} | {"python", "r", "go", "mean"} | set(same))
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["skill", "report_as", "ambiguous", "source_page"])
        for name in names:
            w.writerow([name, same.get(name, name), name in ambiguous, "test vocabulary"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--adverts", type=int, default=3000)
    ap.add_argument("--repost-share", type=float, default=0.08)
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args()
    rng = random.Random(args.seed)
    out = ROOT / "data" / "test"
    collected = datetime(2026, 12, 11, tzinfo=timezone.utc)

    jobs, reposts = [], []
    next_id = 100_000
    for _ in range(args.adverts):
        year = rng.randint(2011, 2026)
        created = datetime(year, 1, 1, tzinfo=timezone.utc) + timedelta(
            days=rng.randint(0, 364 if year < 2026 else 340))
        title = rng.choice(TITLES)
        if jobs and rng.random() < args.repost_share:          # a repost of an earlier advert
            original = rng.choice(jobs)
            f = original["fields"]
            body = edit_words(rng, f["body"], rng.randint(0, 4))
            created = min(datetime.fromisoformat(f["date"]["created"]) +
                          timedelta(days=rng.randint(1, 60)), collected - timedelta(days=1))
            country = ((f["country"][0]["name"], f["country"][0]["iso3"]) if rng.random() < 0.6
                       else rng.choice(COUNTRIES))
            title = f["title"]
            reposts.append({"dup_id": next_id, "original_id": original["id"]})
        else:
            body = advert_text(rng, year, title)
            country = rng.choice(COUNTRIES)
        jobs.append(job(next_id, title, body, created, country, rng, collected))
        next_id += rng.randint(1, 5)

    # save as the API would answer: by year, pages of 1000, sorted by date
    by_year = {}
    for j in jobs:
        by_year.setdefault(j["fields"]["date"]["created"][:4], []).append(j)
    pages = 0
    for year, items in sorted(by_year.items()):
        items.sort(key=lambda j: (j["fields"]["date"]["created"], j["id"]))
        for offset in range(0, len(items), 1000):
            page = items[offset:offset + 1000]
            payload = {"href": "https://api.reliefweb.int/v2/jobs?appname=<appname>",
                       "time": 10, "totalCount": len(items), "count": len(page), "data": page}
            save_raw("reliefweb_jobs", f"jobs_{year}_offset{offset:06d}", payload,
                     root=out / "bronze")
            pages += 1
    write_vocabulary(out / "vocab" / "skills.csv")
    (out / "truth.json").write_text(json.dumps({"adverts": len(jobs), "reposts": reposts},
                                               indent=1))
    print(f"FAKE data: {len(jobs)} adverts ({len(reposts)} planted reposts) "
          f"in {pages} pages under {out / 'bronze'}")


if __name__ == "__main__":
    main()
