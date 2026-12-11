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
| 2. Scrape skills from Wikipedia | `python3 src/scrape_skills.py` | `data/vocab/skills.csv` (about 320 skills from 20 Wikipedia pages) |

## Files

- `src/polite.py`: polite fetcher (User-Agent, robots.txt, 1 s pause) and bronze storage, adapted from the starter code.
- `src/scrape_skills.py`: Stage 2, the skills vocabulary. See `data/README.md` for its columns.
- `src/not_skills.txt`: scraped names we checked by hand and rejected (not skills, too obscure, or duplicates).
