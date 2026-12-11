"""Stage 2: build a list of skills from Wikipedia.

Run from the repository folder:   python3 src/scrape_skills.py
Result:                           data/vocab/skills.csv
                                  (columns: skill, report_as, ambiguous, source_page)

The program works in 5 steps:
  STEP 1. Start from a few Wikipedia pages that are lists of skills (SEED_PAGES).
  STEP 2. On each page, take the first link of every bullet point and table row.
  STEP 3. Clean each name: lower case, no brackets.
  STEP 4. Add tools that humanitarian adverts ask for but Wikipedia misses.
  STEP 5. Save the list, with the page each skill came from.
"""

# =============================================================================
# IMPORTS: tools we borrow from other Python libraries
# =============================================================================
import re                          # finds patterns in text (used to remove brackets)
import sys                         # lets us tell Python where to find our own files
from pathlib import Path           # creates folders and works with file paths
from urllib.parse import unquote   # turns codes in web addresses into normal characters,
                                   # e.g. 'C%2B%2B' -> 'C++'

import pandas as pd                # builds the final table and saves it as CSV
from bs4 import BeautifulSoup      # reads HTML so we can find bullet points and links

# Put the src folder first in Python's search list, so it finds polite.py there.
sys.path.insert(0, "src")
# The course's polite fetcher (src/polite.py):
#   fetch     - downloads a page politely (checks robots.txt, waits 1 second)
#   save_raw  - saves a downloaded page in data/bronze (the raw copy)
#   find_raw  - looks for a page we already saved
#   load_raw  - opens a saved page
from polite import fetch, find_raw, load_raw, save_raw


# =============================================================================
# SETTINGS: the lists the program uses. To change what is scraped, edit these.
# =============================================================================

# STEP 1. The first Wikipedia pages the program visits. Each one is a list of skills.
# A name here is the end of the page's web address:
#   https://en.wikipedia.org/wiki/List_of_statistical_software
#                                 ^^^^^^^^^^^^^^^^^^^^^^^^^^^^
SEED_PAGES = [
    "Comparison_of_programming_languages",               # Python, R, Java, ...
    "List_of_statistical_software",                      # Stata, SPSS, SAS, ...
    "Outline_of_machine_learning",                       # random forest, neural network, ...
    "Outline_of_statistics",                             # regression, sampling, ...
    "List_of_geographic_information_systems_software",   # QGIS, ArcGIS, ...
    "List_of_information_graphics_software",             # charts and visualisation tools
    "List_of_relational_database_management_systems",    # MySQL, PostgreSQL, ...
]

# Sections of a page whose links are NOT skills, so we skip them.
# If a section heading contains any of these words, every link under it is ignored.
# This is the main way people's names are removed: the machine learning page has a
# section called "Persons influential in machine learning", which "persons" catches.
SKIP_SECTIONS = ["see also", "references", "notes", "further reading", "external links",
                 "history", "people", "persons", "researchers", "books", "organizations",
                 "journals", "conferences", "other", "applications", "projects",
                 "competitions"]

# Names that are too general to be a skill, or that slipped through and are not
# skills ("andrew s. tanenbaum" is a person found in a programming languages table).
TOO_GENERAL = ["statistics", "mathematics", "computer science", "software", "data",
               "programming language", "machine learning", "probability", "algorithm",
               "database", "relational database", "artificial intelligence", "linux",
               "microsoft windows", "macos", "unix", "free software", "microsoft",
               "google", "ibm", "oracle", "plus", "andrew s. tanenbaum"]

# STEP 4. Tools that humanitarian job adverts often ask for, added by hand,
# because Wikipedia's lists do not include them all.
EXTRA_SKILLS = ["excel", "power bi", "kobo", "kobotoolbox", "odk", "open data kit",
                "dhis2", "spss", "stata", "tableau", "arcgis", "qgis", "nvivo",
                "commcare", "surveycto", "epi info", "cspro", "microsoft access",
                "activityinfo", "gis", "remote sensing", "spark", "hadoop", "git",
                "data analysis", "data visualization", "data management",
                "information management", "monitoring and evaluation", "survey design"]

# >>> SIMILAR NAMES (part 1 of 2): the list. Used again at the bottom, in STEP 5. <<<
# Different spellings of the same skill, and the ONE name to count them under.
# Read it as  "spelling found in adverts": "name we report".
# Without this, Stage 3 would count "kobo" and "kobotoolbox" as two different skills.
# To add a spelling, add one more  "spelling": "name"  pair.
SAME_SKILL = {"kobotoolbox": "kobo", "kobo toolbox": "kobo", "kobocollect": "kobo",
              "open data kit": "odk", "dhis 2": "dhis2", "microsoft excel": "excel",
              "ms excel": "excel", "powerbi": "power bi", "rstudio": "r",
              "apache spark": "spark", "pyspark": "spark", "apache hadoop": "hadoop",
              "data visualisation": "data visualization", "m&e": "monitoring and evaluation"}

# >>> AMBIGUITY (part 1 of 2): the list. Used again at the bottom, in STEP 5. <<<
# Skill names that are also ordinary English words or single letters, e.g.
#   "you will EXCEL in this role", "the MEAN age", "GO to the field", "R" in "R&D".
# They stay in the list, but are marked so that Stage 3 matches them carefully.
# To mark another word, add it here.
AMBIGUOUS = ["r", "c", "d", "go", "basic", "julia", "ruby", "swift", "rust", "excel",
             "access", "mean", "median", "mode", "average", "variance", "origin",
             "orange", "root", "numbers", "visit", "universe", "panorama", "paradox",
             "leverage", "smoothing", "sampling", "kernel", "boosting", "spark", "git"]


# =============================================================================
# FUNCTIONS: small jobs the main program uses again and again
# =============================================================================

def get_page(title):
    """Give back the HTML of one Wikipedia page.

    If we downloaded the page before, read our saved copy (no new download).
    If not, download it politely and save a copy in data/bronze first.
    This follows the course rule "collect once, save everything".
    """
    # 1. Do we already have this page saved?
    saved = find_raw("wikipedia", title)
    if saved:
        return load_raw(saved)["payload"]["html"]

    # 2. No: download it (fetch checks robots.txt and waits 1 second).
    url = "https://en.wikipedia.org/wiki/" + title
    print("  downloading", url)
    html = fetch(url).text

    # 3. Save the raw page, exactly as it came (our bronze layer).
    save_raw("wikipedia", title, {"url": url, "html": html})
    return html


def find_links(html):
    """STEP 2. Give back the first link of every bullet point and table row.

    On a list page, the first link of a line is the thing the line is about:
        "Stata - a statistics package used in economics"  ->  the link "Stata"
    In HTML, a bullet point is <li>, a table row is <tr>, a link is <a>,
    and section headings are <h2> and <h3>.
    """
    # Turn the HTML text into an object we can search.
    soup = BeautifulSoup(html, "lxml")

    # Keep only the article itself (not the menus around it).
    article = soup.select("div.mw-parser-output")[-1]

    # Delete boxes that are not part of the list: menus at the bottom (navbox),
    # side panels (sidebar), footnotes (reflist, references) and notes at the top (hatnote).
    for junk in article.select(".navbox, .sidebar, .reflist, .references, .hatnote"):
        junk.decompose()

    links = []          # the page titles we find
    section = ""        # the heading of the section we are in now

    # Go through the page from top to bottom: headings, bullet points and table rows.
    for tag in article.find_all(["h2", "h3", "li", "tr"]):

        # A heading: remember which section we are in, then move on.
        if tag.name in ["h2", "h3"]:
            section = tag.get_text().strip().lower()
            continue

        # Skip everything in sections like "References" or "Persons influential in ..."
        # (see SKIP_SECTIONS above). This is where people's names are removed.
        if any(word in section for word in SKIP_SECTIONS):
            continue

        # Find the first link in this bullet point or table row.
        first_link = tag.find("a", href=True)

        # No link, or a link that does not go to a Wikipedia article: skip.
        if first_link is None or "/wiki/" not in first_link["href"]:
            continue

        # A "red link" points to a page that does not exist yet: skip.
        if "redlink" in first_link["href"]:
            continue

        # The link is inside a smaller list nested in this one: it will be
        # handled when we reach that smaller list, so skip it here.
        if first_link.find_parent(tag.name) is not tag:
            continue

        # Keep the page title from the link address:
        #   "https://en.wikipedia.org/wiki/R_(programming_language)" -> "R_(programming_language)"
        title = first_link["href"].split("/wiki/")[-1]

        # Titles with ":" are special pages (File:, Category:, Help:), not articles.
        if ":" not in title:
            links.append(title)

    return links


def clean(title):
    """STEP 3. Turn a page title into a clean skill name.

    Example: 'R_(programming_language)' -> 'r'
    """
    name = unquote(title)                         # 'C%2B%2B' -> 'C++'
    name = name.split("#")[0]                     # drop "#part-of-page" endings
    name = name.replace("_", " ")                 # 'Power_BI' -> 'Power BI'
    name = re.sub(r"\(.*?\)", "", name)           # remove brackets: 'R (programming language)' -> 'R '
    return name.strip().lower()                   # remove spaces at the ends, lower case


def is_skill(name):
    """Answer True if the name looks like a skill, False if it should be thrown away."""
    # Too general, or a non-skill we found by checking the output (see TOO_GENERAL).
    if name in TOO_GENERAL:
        return False
    # Too long to be a skill: more than 40 letters or more than 4 words.
    if len(name) > 40 or len(name.split()) > 4:
        return False
    # Only digits, like the year 1995.
    if name.isdigit():
        return False
    # Links to other lists, not to a skill.
    if name.startswith(("list of", "outline of", "comparison of", "history of")):
        return False
    # Organisations, not skills: names containing these whole words.
    if re.search(r"\b(ltd|inc|corporation|company|university)\b", name):
        return False
    return True


# =============================================================================
# MAIN PROGRAM: this is what runs, using the settings and functions above
# =============================================================================

skills = {}                         # skill name -> the page it came from
pages_to_visit = list(SEED_PAGES)   # pages still to read (starts with the seeds)
visited = []                        # pages already read

# Keep going until there are no pages left to visit.
while pages_to_visit:
    page = pages_to_visit.pop(0)            # take the next page from the front of the list
    visited.append(page)
    links = find_links(get_page(page))      # STEP 2: get the first link of every line

    for title in links:
        # Following links: if a seed page links to another list of software or of
        # regression methods, add that page to the pages to visit (one level only).
        if (page in SEED_PAGES and title.startswith(("List_of", "Outline_of", "Comparison_of"))
                and ("software" in title or "regression" in title)
                and title not in visited and title not in pages_to_visit):
            pages_to_visit.append(title)
            continue

        # Otherwise the link is a skill: clean it (STEP 3), check it, and keep it
        # with the page it came from. If we already have it, keep the first page.
        name = clean(title)
        if is_skill(name) and name not in skills:
            skills[name] = "https://en.wikipedia.org/wiki/" + page

    print(page, "->", len(skills), "skills so far")

# STEP 4. Add the hand-picked tools, and every spelling in SAME_SKILL,
# so Stage 3 searches adverts for all of them.
for name in EXTRA_SKILLS + list(SAME_SKILL):
    if name not in skills:
        skills[name] = "added by hand"

# STEP 5. Build the table and save it.
table = pd.DataFrame({"skill": list(skills.keys()), "source_page": list(skills.values())})

# >>> SIMILAR NAMES (part 2 of 2): fill the "report_as" column. <<<
# For each skill, look it up in SAME_SKILL. If it is there, use the name it maps to;
# if not, the skill is its own name.   "kobotoolbox" -> "kobo",  "stata" -> "stata"
table["report_as"] = [SAME_SKILL.get(s, s) for s in table["skill"]]

# >>> AMBIGUITY (part 2 of 2): fill the "ambiguous" column. <<<
# True if the skill is in the AMBIGUOUS list ("r", "excel", "mean", ...), otherwise False.
table["ambiguous"] = [s in AMBIGUOUS for s in table["skill"]]

# Put the columns in a sensible order and save the table as a CSV file.
table = table[["skill", "report_as", "ambiguous", "source_page"]]
Path("data/vocab").mkdir(parents=True, exist_ok=True)     # create the folder if needed
table.to_csv("data/vocab/skills.csv", index=False)
print("Saved", len(table), "skills from", len(visited), "pages to data/vocab/skills.csv")
