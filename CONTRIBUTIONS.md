# Contributions

Group 4, Big Data Analytics, Assignment 2, Project 4. Each stage had one or two leads.

| Stage | Lead | Main files |
|---|---|---|
| 1. Collect | Jeremiah Nartey | `src/collect_arbeitnow.py` |
| 2. Scrape | Namu Fiona Mwende | `src/scrape_skills.py`, `src/polite.py` |
| 3. Process with Spark | Herve Clivert RATEFISON | `src/silver_jobs.py`, `src/silver_arbeitnow.py`, `src/processing.py`, `tests/` |
| 4. Answer the questions | Esther NIKWIGIZE and KAMGA TAGNE Joel Arnauld | `src/answers.py`, `src/check_answers.py`, `notebooks/stage4_answers.ipynb` |
| 5. Recommender | ABDULRASAQ Faheez Olanrewaju | `src/recommend.py`, `app.py`, `notebooks/stage5_recommender.ipynb` |

## Jeremiah Nartey: stage 1, collect

- Job adverts from the Arbeitnow API, page by page, each page saved as it came (bronze layer).
- Progress saved after every page, so the collection continues after a power cut.
- Number of adverts counted in two ways, with Python and with Spark: 4,561 both times.

## Namu Fiona Mwende: stage 2, scrape

- Polite scraper for 20 Wikipedia list pages: `robots.txt`, User-Agent and pauses.
- Vocabulary of 996 skills, cleaned, each with the page it came from.
- Different spellings grouped under one name, and ambiguous names (such as "go" and "excel") marked for stage 3.

## Herve Clivert RATEFISON: stage 3, process with Spark

- Cleaning of the adverts into one row each, without contact details (silver layer).
- Reposts found with MinHash, skills matched with a broadcast join, trends with window functions, and TF-IDF features.
- Timings, query plans, Spark UI screenshots, and a test on 10 times more (simulated) data.

## Esther NIKWIGIZE and KAMGA TAGNE Joel Arnauld: stage 4, answer the questions

- Tables, charts and written answers for the three questions, with 95% intervals.
- Independent checks: all pairs of adverts compared without MinHash, and skills counted again in the raw pages.

## ABDULRASAQ Faheez Olanrewaju: stage 5, recommender

- From the text of a CV to the 10 closest open jobs, with the skills they share.
- Streamlit interface with filters for language, level and country.
- Tests of the ranking, including a second calculation in plain Python.
