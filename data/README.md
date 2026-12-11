# Data

No data is stored in this repository. Every file below is rebuilt by our code.

## Bronze: raw data, kept exactly as collected

| Folder | Source | Made by |
|---|---|---|
| `data/bronze/source=wikipedia/ingest_date=YYYY-MM-DD/*.json.gz` | Wikipedia list pages (HTML), one file per page, with the time it was collected | `python src/scrape_skills.py` |

## Vocabulary

`data/vocab/skills.csv` is the skills vocabulary (about 320 rows, from 20 Wikipedia pages), built from the bronze Wikipedia pages. Every scraped name was checked by hand; the rejected ones are listed in `src/not_skills.txt`.

| Column | Meaning |
|---|---|
| `skill` | the cleaned skill name to look for in adverts (lower case, no brackets), e.g. `r`, `stata`, `kobotoolbox` |
| `report_as` | the one name to count it under, so different spellings are counted together (`kobotoolbox`, `kobocollect` → `kobo`) |
| `ambiguous` | True if the name is also an ordinary word (`r`, `go`, `excel`, `mean`): match it with care |
| `source_page` | the Wikipedia page the skill came from, or `added by hand` for humanitarian tools such as Kobo, ODK and DHIS2 |

Running `python3 src/scrape_skills.py` again reuses the saved pages and downloads nothing new.

## Sources and licences

- Wikipedia text is available under [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/). Skill names come from the pages listed in `source_page`.
