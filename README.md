# The humanitarian job market (Assignment 2, project 4)

Which skills do humanitarian employers want, and which jobs fit your CV?
We study job adverts and build a job recommender that reads a CV.

The brief uses the ReliefWeb API. Our access was refused and, with our instructor's agreement, we use the free
[Arbeitnow](https://www.arbeitnow.com) API instead. It lists about a week of current adverts, mostly from
Germany, the United Kingdom, France, the Netherlands and Switzerland, and very few are humanitarian.

## Setup

Tested with Python 3.14 and the versions in `requirements.txt`. PySpark also needs Java (17 or later).

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# say who we are in every web request (see src/polite.py)
export BDA_USER_AGENT="AIMS-BDA-2026-A2-group4/1.0 (contact: your.name@aims.ac.rw)"
```

## Our three questions

The questions of the brief need ReliefWeb (jobs since 2011, East Africa). With Arbeitnow we ask the closest ones:

1. Which data skills do employers ask for most, and did that change during the period?
2. What do employers ask of data roles in Germany, compared with the other countries (experience, languages, tools)?
3. How many adverts are reposts, and how does removing them change the answers?

## Stages

| Stage | Command | Output |
|---|---|---|
| 1. Collect job adverts from Arbeitnow | `python3 src/collect_arbeitnow.py` | `data/bronze/source=arbeitnow_jobs/`: the API pages, as they came |
| 2. Scrape skills from Wikipedia | `python3 src/scrape_skills.py` | `data/vocab/skills.csv` (about 1,000 skills from 20 Wikipedia pages) |
| 3a. Bronze to silver | `python3 src/silver_jobs.py` | `data/silver/jobs/`: one clean row per advert, no personal data |
| 3b. Process with Spark | `python3 src/processing.py` | `data/gold/`: reposts, skills, trends, TF-IDF (see `data/README.md`), and timings and query plans in `docs/evidence/` |
| 4a. Answer the three questions | `python3 src/answers.py` | `docs/answers/`: `answers.md`, charts and tables |
| 4b. Check the answers | `python3 src/check_answers.py` | `docs/answers/checks.md`, and samples to read by hand in `data/reading_samples/` |
| 4c. Notebook | `jupyter nbconvert --to notebook --execute --inplace notebooks/stage4_answers.ipynb` | the same answers, with outputs visible |
| 5. Recommend jobs for a CV | `python3 src/recommend.py examples/cv_data_scientist.txt` | `docs/recommendations/`: the 10 best open jobs and the skills they share with the CV |
| 5. The same, with an interface | `streamlit run app.py` | opens in the browser: jobs for a CV, skills to learn, the Stage 4 answers |

## Files

- `src/polite.py`: polite fetcher (User-Agent, robots.txt, 1 s pause) and bronze storage, adapted from the starter code.
- `src/collect_arbeitnow.py`: Stage 1, pages through the free Arbeitnow API; continues after a power cut.
- `src/scrape_skills.py`: Stage 2, the skills vocabulary. See `data/README.md` for its columns.
- `src/silver_arbeitnow.py`: Stage 3, the cleaning rules for Arbeitnow (country, experience, language, contact details).
- `src/silver_jobs.py`: Stage 3, bronze to silver with Spark (started with `bda.spark()` from `bda.py`).
- `src/processing.py`: Stage 3, MinHash reposts, skills join, trends with window functions, TF-IDF.
- `src/answers.py`: Stage 4, tables, charts and sentences for the three questions, with 95% intervals.
- `src/check_answers.py`: Stage 4, checks with other methods (all pairs without MinHash, skills in the raw pages).
- `src/recommend.py`: Stage 5, CV text to the 10 closest open jobs. Options: `--languages`, `--levels`, `--check` (tests), `--summary` (count the judgements).
- `app.py`: the Streamlit interface of the recommender (only this computer can open it; CVs are not saved). Screenshots in `docs/app/`.
- `examples/`: two invented CVs to try. Put your own in `data/cvs/` (never sent to GitHub), without name or contact details.
- `notebooks/`: Stages 4 and 5 with their outputs.
- `tests/`: fake adverts with known reposts and trends, to test Stage 3.
- `bda.py`: course helpers; `bda.spark()` starts a local Spark session.
