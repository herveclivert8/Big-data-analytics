# Data

No data is stored in this repository. Every file below is rebuilt by our code.

## Bronze: raw data, kept exactly as collected

| Folder | Source | Made by |
|---|---|---|
| `data/bronze/source=wikipedia/ingest_date=YYYY-MM-DD/*.json.gz` | Wikipedia list pages (HTML), one file per page, with the time it was collected | `python src/scrape_skills.py` |

## Vocabulary

`data/vocab/skills.csv` is the skills vocabulary (about 970 rows), built from the bronze Wikipedia pages:

| Column | Meaning |
|---|---|
| `skill` | the cleaned name to look for in adverts (lower case, no brackets) |
| `canonical` | the name to report it under (e.g. `kobotoolbox` → `kobo`, `ms excel` → `excel`) |
| `kind` | programming language, statistical software, machine learning, statistical method, database, gis software, visualisation software, or added by hand |
| `n_words` | number of words (adverts are matched on words and word pairs) |
| `ambiguous` | 1 if the name is also an ordinary word or very short (`r`, `go`, `excel`, `mean`): match it with care |
| `source_page` | the Wikipedia page the skill came from, or `manual` |
| `wiki_title`, `section` | the linked article and the section of the source page it was found in |

To rebuild it without downloading anything again: `python src/scrape_skills.py --offline`.

## Sources and licences

- Wikipedia text is available under [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/). Skill names come from the pages listed in `source_page`.
