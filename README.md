# The humanitarian job market (Assignment 2, project 4)

Which skills do humanitarian employers want, and which jobs fit your CV?
We study ReliefWeb job adverts since 2011 and build a job recommender that reads a CV.

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# say who we are in every web request (see src/polite.py)
export BDA_USER_AGENT="AIMS-BDA-2026-A2-group4/1.0 (contact: your.name@aims.ac.rw)"
```

## Stages

| Stage | Command | Output |
|---|---|---|
| 2. Scrape skills from Wikipedia | `python3 src/scrape_skills.py` | `data/vocab/skills.csv` (about 1,000 skills from 20 Wikipedia pages) |
| 3a. Bronze to silver | `python3 src/silver_jobs.py` | `data/silver/jobs/`: one clean row per advert, no personal data |
| 3b. Process with Spark | `python3 src/processing.py` | `data/gold/`: reposts, skills, trends, TF-IDF (see `data/README.md`), and timings and query plans in `docs/evidence/` |

## Files

- `src/polite.py`: polite fetcher (User-Agent, robots.txt, 1 s pause) and bronze storage, adapted from the starter code.
- `src/scrape_skills.py`: Stage 2, the skills vocabulary. See `data/README.md` for its columns.
- `src/silver_jobs.py`: Stage 3, bronze to silver with Spark (started with `bda.spark()` from `bda.py`).
- `src/processing.py`: Stage 3, MinHash reposts, skills join, trends with window functions, TF-IDF.
- `bda.py`: course helpers; `bda.spark()` starts a local Spark session.
