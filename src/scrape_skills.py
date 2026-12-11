"""Stage 2: build a list of skills from Wikipedia.

Run from the repository folder:   python3 src/scrape_skills.py
Result:                           data/vocab/skills.csv (skill, report_as, ambiguous, source_page)
"""
import os
import re                          # finds patterns in text
import sys
from pathlib import Path
from urllib.parse import unquote   # turns codes in web addresses into characters: 'C%2B%2B' -> 'C++'

import pandas as pd
from bs4 import BeautifulSoup

os.chdir(Path(__file__).parent.parent)   # work from the repository folder, wherever we run from
sys.path.insert(0, "src")          # so Python finds polite.py in the src folder
from polite import fetch, find_raw, load_raw, save_raw

# STEP 1. The Wikipedia pages we start from; each one is a list of skills.
SEED_PAGES = [
    "Comparison_of_programming_languages",
    "List_of_statistical_software",
    "Outline_of_machine_learning",
    "Outline_of_statistics",
    "List_of_geographic_information_systems_software",
    "List_of_information_graphics_software",
    "Comparison_of_relational_database_management_systems",
    "List_of_survey_software",
    "Comparison_of_survey_software",
    "List_of_statistical_tests",
    "Comparison_of_statistical_packages",
    "List_of_text_mining_software",
    "Comparison_of_geographic_information_systems_software",
    "List_of_programming_languages_for_artificial_intelligence",
    "Comparison_of_optimization_software",
    "Notebook_interface",
    "List_of_relational_database_management_systems",
    "Comparison_of_spreadsheet_software",
]

# Sections to skip: not skills ("persons" and "people" remove people's names), or theory.
SKIP_SECTIONS = ["see also", "references", "notes", "further reading", "external links",
                 "history", "people", "persons", "books", "journals", "conferences",
                 "other", "applications", "projects", "inference", "probability",
                 "random variables", "hardware"]

# Names that are not skills: too general, company names, or a person.
TOO_GENERAL = ["data", "software", "algorithm", "programming language", "free software",
               "open source", "open source software", "software license", "software developer",
               "science", "formal science", "applied science", "academic discipline",
               "windows", "average", "saas", "paas", "daas", "us census",
               "microsoft", "google", "ibm", "oracle", "andrew s. tanenbaum"]

# STEP 4. Tools the brief names, and other tools humanitarian adverts often ask for.
EXTRA_SKILLS = ["excel", "power bi", "kobo", "odk", "dhis2",
                "nvivo", "commcare", "surveycto", "activityinfo",
                "gis", "data analysis", "data visualization", "data management",
                "information management", "monitoring and evaluation", "machine learning"]

# Similar names: different spellings of one skill -> the name we count it under.
SAME_SKILL = {"kobotoolbox": "kobo", "kobo toolbox": "kobo", "open data kit": "odk",
              "dhis 2": "dhis2", "microsoft excel": "excel", "ms excel": "excel",
              "powerbi": "power bi", "rstudio": "r", "data visualisation": "data visualization",
              "m&e": "monitoring and evaluation"}

# Ambiguity: skill names that are also ordinary words, for Stage 3 to match carefully.
AMBIGUOUS = ["r", "c", "d", "go", "basic", "julia", "ruby", "swift", "rust", "excel",
             "mean", "median", "mode", "average", "variance", "sampling", "boosting"]


def get_page(title):
    """HTML of a Wikipedia page: our saved copy if we have one, otherwise download and save it."""
    saved = find_raw("wikipedia", title)
    if saved:
        return load_raw(saved)["payload"]["html"]
    url = "https://en.wikipedia.org/wiki/" + title
    print("  downloading", url)
    html = fetch(url).text
    save_raw("wikipedia", title, {"url": url, "html": html})
    return html


def find_links(html):
    """STEP 2. The first link of every bullet point (<li>) and table row (<tr>)."""
    soup = BeautifulSoup(html, "lxml")
    article = soup.select("div.mw-parser-output")[-1]        # the main text of the page
    for junk in article.select(".navbox, .sidebar, .reflist"):
        junk.decompose()                                       # remove menus and footnotes

    links = []
    section = ""
    for tag in article.find_all(["h2", "h3", "li", "tr"]):
        if tag.name in ["h2", "h3"]:                           # a new section starts
            section = tag.get_text().strip().lower()
            continue
        if any(word in section for word in SKIP_SECTIONS):
            continue
        first_link = tag.find("a", href=True)
        if first_link is None or "/wiki/" not in first_link["href"]:
            continue
        if "redlink" in first_link["href"]:                    # page does not exist
            continue
        title = first_link["href"].split("/wiki/")[-1]         # e.g. R_(programming_language)
        if ":" not in title and "?" not in title:              # skip File:, Category:, broken links
            links.append(title)
    return links


def should_follow(title):
    """True if a link goes to another list of software or of regression methods."""
    is_list = title.startswith(("List_of", "Outline_of", "Comparison_of"))
    return is_list and ("software" in title or "regression" in title)


def clean(title):
    """STEP 3. 'R_(programming_language)' -> 'r'."""
    name = unquote(title)
    name = name.split("#")[0].replace("_", " ")
    name = re.sub(r"\(.*?\)", "", name)                        # remove brackets
    return name.strip().lower()


def is_skill(name):
    """False for names that are too general, too long, years, lists or organisations."""
    if name in TOO_GENERAL:
        return False
    if len(name) > 40 or len(name.split()) > 3:
        return False
    if name.isdigit():
        return False
    if name.startswith(("list of", "outline of", "comparison of", "history of")):
        return False
    if re.search(r"\b(ltd|inc|corporation|company|university)\b", name):
        return False
    return True


skills = {}                         # skill name -> the page it came from
pages_to_visit = list(SEED_PAGES)
visited = []

while pages_to_visit:
    page = pages_to_visit.pop(0)
    visited.append(page)
    links = find_links(get_page(page))

    for title in links:
        # Follow links: a seed page's link to another list is added to the pages to visit.
        if page in SEED_PAGES and should_follow(title):
            if title not in visited and title not in pages_to_visit:
                pages_to_visit.append(title)
            continue
        name = clean(title)
        if is_skill(name) and name not in skills:
            skills[name] = "https://en.wikipedia.org/wiki/" + page

    print(page, "->", len(skills), "skills so far")

# STEP 4. Add the hand-picked tools and all spellings from SAME_SKILL.
for name in EXTRA_SKILLS + list(SAME_SKILL):
    if name not in skills:
        skills[name] = "added by hand"

# STEP 5. Save the table, with the page each skill came from.
table = pd.DataFrame({"skill": list(skills.keys()), "source_page": list(skills.values())})
table["report_as"] = [SAME_SKILL.get(s, s) for s in table["skill"]]   # similar names: kobotoolbox -> kobo
table["ambiguous"] = [s in AMBIGUOUS for s in table["skill"]]        # ambiguity: True for r, excel, mean...
table = table[["skill", "report_as", "ambiguous", "source_page"]]
Path("data/vocab").mkdir(parents=True, exist_ok=True)
table.to_csv("data/vocab/skills.csv", index=False)
print("Saved", len(table), "skills from", len(visited), "pages to data/vocab/skills.csv")
