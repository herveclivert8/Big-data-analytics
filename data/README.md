# Data

No data is stored in this repository. Every file below is rebuilt by our code.

## Bronze: raw data, kept exactly as collected

| Folder | Source | Made by |
|---|---|---|
| `data/bronze/source=wikipedia/ingest_date=YYYY-MM-DD/*.json.gz` | Wikipedia list pages (HTML), one file per page, with the time it was collected | `python src/scrape_skills.py` |
| `data/bronze/source=arbeitnow_jobs/ingest_date=YYYY-MM-DD/*.json.gz` | [Arbeitnow](https://www.arbeitnow.com) job board API, one file per page of about 300 adverts | `python src/collect_arbeitnow.py` |
| `data/bronze/source=reliefweb_jobs/ingest_date=YYYY-MM-DD/*.json.gz` | ReliefWeb `/v2/jobs` API answers, one file per page of up to 1,000 adverts | Stage 1 collector |

## Vocabulary

`data/vocab/skills.csv` is the skills vocabulary (about 1,000 rows, from 20 Wikipedia pages), built from the bronze Wikipedia pages.

| Column | Meaning |
|---|---|
| `skill` | the cleaned skill name to look for in adverts (lower case, no brackets), e.g. `r`, `stata`, `kobotoolbox` |
| `report_as` | the one name to count it under, so different spellings are counted together (`kobotoolbox`, `kobocollect` → `kobo`) |
| `ambiguous` | True if the name is also an ordinary word (`r`, `go`, `excel`, `mean`): match it with care |
| `source_page` | the Wikipedia page the skill came from, or `added by hand` for humanitarian tools such as Kobo, ODK and DHIS2 |

Running `python3 src/scrape_skills.py` again reuses the saved pages and downloads nothing new.

## Silver: one clean table of adverts

`data/silver/jobs/` (Parquet) is made by `python src/silver_jobs.py` from the Arbeitnow bronze pages: one row per advert. The "How to apply" part, e-mail addresses, phone numbers and lines naming a contact person are removed before saving; a name written in another way can remain.

Columns worked out by our own rules, so not perfect: `countries`, `career_categories`, `experience`, `advert_languages`, `is_data_role`. `period` is the day the advert was published.

## Gold: results of Stage 3

Made by `python src/processing.py` from silver and the vocabulary, all in `data/gold/` (Parquet).

| Folder | What is in it |
|---|---|
| `jobs_terms` | every advert as plain text, words and word pairs |
| `repost_pairs`, `repost_detail`, `repost_summary` | reposted adverts found with MinHash, and how many per period |
| `jobs_dedup` | the adverts without their reposts |
| `job_skills`, `job_skills_with_reposts` | the skills found in each advert |
| `skill_trends`, `skill_trends_with_reposts` | share of adverts asking for each skill, per period (day) and career category, with growth |
| `tfidf_model`, `tfidf_features` | TF-IDF of every advert, for the recommender |

## Sources and licences

- Wikipedia text is available under [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/). Skill names come from the pages listed in `source_page`.
- Job adverts come from the free API of [Arbeitnow](https://www.arbeitnow.com), which asks its users to link back to the site.
- ReliefWeb content: see the [ReliefWeb terms](https://reliefweb.int/terms-conditions); job adverts belong to the organisations that posted them.
