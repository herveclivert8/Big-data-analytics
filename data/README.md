# Data

No data is stored in this repository. Every file below is rebuilt by our code.

## Bronze: raw data, kept exactly as collected

| Folder | Source | Made by |
|---|---|---|
| `data/bronze/source=wikipedia/ingest_date=YYYY-MM-DD/*.json.gz` | Wikipedia list pages (HTML), one file per page, with the time it was collected | `python src/scrape_skills.py` |

## Vocabulary

`data/vocab/skills.csv` is the skills vocabulary (about 950 rows), built from the bronze Wikipedia pages:

| Column | Meaning |
|---|---|
| `skill` | the cleaned skill name (lower case, no brackets), e.g. `r`, `stata`, `logistic regression` |
| `source_page` | the Wikipedia page the skill came from, or `added by hand` for humanitarian tools such as Kobo, ODK and DHIS2 |

Watch out in Stage 3: some skill names are also ordinary words (`r`, `go`, `excel`, `mean`), so they may match text that is not about the skill.

Running `python3 src/scrape_skills.py` again reuses the saved pages and downloads nothing new.

## Sources and licences

- Wikipedia text is available under [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/). Skill names come from the pages listed in `source_page`.
