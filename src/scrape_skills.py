"""Stage 2: build a list of skills from Wikipedia.

Run from the repository folder:   python3 src/scrape_skills.py
Result:                           data/vocab/skills.csv  (columns: skill, source_page)
"""
import re
import sys
from pathlib import Path
from urllib.parse import unquote

import pandas as pd
from bs4 import BeautifulSoup

sys.path.insert(0, "src")
from polite import fetch, find_raw, load_raw, save_raw   # the course's polite fetcher

# STEP 1. The Wikipedia pages we start from (each one is a list of skills).
SEED_PAGES = [
    "Comparison_of_programming_languages",
    "List_of_statistical_software",
    "Outline_of_machine_learning",
    "Outline_of_statistics",
    "List_of_geographic_information_systems_software",
    "List_of_information_graphics_software",
    "List_of_relational_database_management_systems",
]

# Sections of a page whose links are not skills.
SKIP_SECTIONS = ["see also", "references", "notes", "further reading", "external links",
                 "history", "people", "persons", "researchers", "books", "organizations", "journals", "conferences",
                 "other", "applications", "projects", "competitions"]

# Names that are too general to be a skill.
TOO_GENERAL = ["statistics", "mathematics", "computer science", "software", "data",
               "programming language", "machine learning", "probability", "algorithm",
               "database", "relational database", "artificial intelligence", "linux",
               "microsoft windows", "macos", "unix", "free software", "microsoft",
               "google", "ibm", "oracle", "plus", "andrew s. tanenbaum"]

# STEP 4. Tools that humanitarian job adverts often ask for, added by hand.
EXTRA_SKILLS = ["excel", "power bi", "kobo", "kobotoolbox", "odk", "open data kit",
                "dhis2", "spss", "stata", "tableau", "arcgis", "qgis", "nvivo",
                "commcare", "surveycto", "epi info", "cspro", "microsoft access",
                "activityinfo", "gis", "remote sensing", "spark", "hadoop", "git",
                "data analysis", "data visualization", "data management",
                "information management", "monitoring and evaluation", "survey design"]

# Different spellings of the same skill -> the one name we report it under.
SAME_SKILL = {"kobotoolbox": "kobo", "kobo toolbox": "kobo", "kobocollect": "kobo",
              "open data kit": "odk", "dhis 2": "dhis2", "microsoft excel": "excel",
              "ms excel": "excel", "powerbi": "power bi", "rstudio": "r",
              "apache spark": "spark", "pyspark": "spark", "apache hadoop": "hadoop",
              "data visualisation": "data visualization", "m&e": "monitoring and evaluation"}

# Skill names that are also ordinary English words: Stage 3 must match them carefully.
AMBIGUOUS = ["r", "c", "d", "go", "basic", "julia", "ruby", "swift", "rust", "excel",
             "access", "mean", "median", "mode", "average", "variance", "origin",
             "orange", "root", "numbers", "visit", "universe", "panorama", "paradox",
             "leverage", "smoothing", "sampling", "kernel", "boosting", "spark", "git"]


def get_page(title):
    """Download a Wikipedia page, or read it from data/bronze if we saved it before."""
    saved = find_raw("wikipedia", title)
    if saved:
        return load_raw(saved)["payload"]["html"]
    url = "https://en.wikipedia.org/wiki/" + title
    print("  downloading", url)
    html = fetch(url).text
    save_raw("wikipedia", title, {"url": url, "html": html})   # keep the raw page (bronze)
    return html


def find_links(html):
    """STEP 2. Return the first link of every bullet point and table row.

    On a list page, the first link of a line is the thing the line is about,
    e.g. "Stata - a statistics package" -> the link "Stata".
    """
    soup = BeautifulSoup(html, "lxml")
    article = soup.select("div.mw-parser-output")[-1]        # the main text of the page
    for junk in article.select(".navbox, .sidebar, .reflist, .references, .hatnote"):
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
        if "redlink" in first_link["href"]:                    # red link: page does not exist
            continue
        if first_link.find_parent(tag.name) is not tag:        # link belongs to a nested list
            continue
        title = first_link["href"].split("/wiki/")[-1]         # e.g. R_(programming_language)
        if ":" not in title:                                   # skip File:, Category:, ...
            links.append(title)
    return links


def clean(title):
    """STEP 3. 'R_(programming_language)' -> 'r'."""
    name = unquote(title)                                      # 'C%2B%2B' -> 'C++'
    name = name.split("#")[0].replace("_", " ")
    name = re.sub(r"\(.*?\)", "", name)                        # remove brackets
    return name.strip().lower()


def is_skill(name):
    if name in TOO_GENERAL:
        return False
    if len(name) > 40 or len(name.split()) > 4:                # too long to be a skill
        return False
    if name.isdigit():                                         # years like 1995
        return False
    if name.startswith(("list of", "outline of", "comparison of", "history of")):
        return False
    if re.search(r"\b(ltd|inc|corporation|company|university)\b", name):
        return False                                           # organisations
    return True


# Main program

skills = {}                     # skill name -> the page it came from
pages_to_visit = list(SEED_PAGES)
visited = []

while pages_to_visit:
    page = pages_to_visit.pop(0)
    visited.append(page)
    links = find_links(get_page(page))

    for title in links:
        # Follow links from a seed page to other lists of software (one level only).
        if (page in SEED_PAGES and title.startswith(("List_of", "Outline_of", "Comparison_of"))
                and ("software" in title or "regression" in title)
                and title not in visited and title not in pages_to_visit):
            pages_to_visit.append(title)
            continue
        name = clean(title)
        if is_skill(name) and name not in skills:
            skills[name] = "https://en.wikipedia.org/wiki/" + page

    print(page, "->", len(skills), "skills so far")

for name in EXTRA_SKILLS + list(SAME_SKILL):
    if name not in skills:
        skills[name] = "added by hand"

# STEP 5. Save the list, with the page each skill came from.
table = pd.DataFrame({"skill": list(skills.keys()), "source_page": list(skills.values())})
table["report_as"] = [SAME_SKILL.get(s, s) for s in table["skill"]]   # kobotoolbox -> kobo
table["ambiguous"] = [s in AMBIGUOUS for s in table["skill"]]        # True for r, go, excel...
table = table[["skill", "report_as", "ambiguous", "source_page"]]
Path("data/vocab").mkdir(parents=True, exist_ok=True)
table.to_csv("data/vocab/skills.csv", index=False)
print("Saved", len(table), "skills from", len(visited), "pages to data/vocab/skills.csv")
