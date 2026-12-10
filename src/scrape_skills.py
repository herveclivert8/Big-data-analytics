"""Stage 2: build a skills vocabulary from Wikipedia list pages.

What it does
  1. Fetches a few seed pages (lists of programming languages, statistical
     software, machine-learning topics, ...) politely, and saves the raw HTML in
     data/bronze/source=wikipedia/. Pages already saved are never re-downloaded.
  2. Follows links from the seeds to related list pages ("List of ...",
     "Outline of ...", "Comparison of ...") one level deep, up to a cap.
  3. From every page, takes the item each list line or table row is about
     (the first link of a list item, or the first cell of a table row).
  4. Cleans the names (lower case, no brackets), drops generic words and
     non-skills, and adds tools humanitarian adverts often ask for.
  5. Writes data/vocab/skills.csv: one row per skill, with the page it came from.

Run from the repository root:
    python src/scrape_skills.py              # fetch what is missing, then build
    python src/scrape_skills.py --offline    # build from saved pages only
"""
import argparse
import csv
import re
import sys
from collections import OrderedDict
from pathlib import Path
from urllib.parse import unquote, urljoin, urlparse

from bs4 import BeautifulSoup
from bs4.element import Tag

sys.path.insert(0, str(Path(__file__).resolve().parent))
from polite import fetch, find_raw, load_raw, save_raw  # noqa: E402

WIKI = "https://en.wikipedia.org/wiki/"
SOURCE = "wikipedia"
OUT = Path("data/vocab/skills.csv")

# Seed pages and the kind of skill each one gives.
SEEDS = OrderedDict([
    ("Comparison_of_programming_languages", "programming language"),
    ("List_of_statistical_software", "statistical software"),
    ("Outline_of_machine_learning", "machine learning"),
    ("Outline_of_statistics", "statistical method"),
    ("List_of_geographic_information_systems_software", "gis software"),
    ("List_of_information_graphics_software", "visualisation software"),
    ("List_of_relational_database_management_systems", "database"),
])

MAX_FOLLOWED = 25  # linked list pages to follow, over all seeds

# Linked list pages are followed only if they look like lists of skills ...
FOLLOW_PREFIX = ("List_of_", "Outline_of_", "Comparison_of_")
FOLLOW_TOPIC = re.compile(
    r"software|programming_language|regression|deep_learning|text_mining|"
    r"database|visuali|gis", re.I)
# ... and never if they list people, organisations or publications.
NOT_SKILLS = re.compile(
    r"people|statisticians|scientists|programmers|researchers|compan|"
    r"organi[sz]ation|journal|conference|publication|book|award|"
    r"universit|countr|histor|timeline|glossary|dataset|application|"
    r"distribution|by_type|generational", re.I)

# Sections whose links are not skills.
SKIP_SECTIONS = re.compile(
    r"see also|references|notes|further reading|external links|bibliography|"
    r"sources|history|people|persons|organi[sz]ations|journals|publications|"
    r"conferences|competitions|awards|books|courses|lists?$|^other|"
    r"applications|projects|hardware|companies|vendors|datasets", re.I)

# Parts of the page that are navigation or footnotes, not content.
NOISE = ("table.navbox", "div.navbox", "table.sidebar", "table.vertical-navbox",
         "table.infobox", "div.reflist", "ol.references", "div.mw-references-wrap",
         "sup.reference", "div.hatnote", "div.toc", "#toc", "div.shortdescription",
         "span.mw-editsection", "table.metadata", "div.thumb", "figure")

# Names too generic to be a skill in a job advert.
GENERIC = {
    "statistics", "mathematics", "computer science", "software", "data",
    "programming language", "machine learning", "statistical software",
    "probability", "algorithm", "computer", "computing", "information",
    "science", "research", "analysis", "model", "method", "theory",
    "free software", "open source", "open-source software", "proprietary software",
    "freeware", "commercial software", "microsoft windows", "linux", "macos",
    "unix", "windows", "web browser", "gnu general public license", "license",
    "artificial intelligence", "database", "relational database", "sql database",
    "geographic information system", "mathematical optimization", "graph",
    "microsoft", "google", "ibm", "oracle", "list", "outline", "plus", "andrew s. tanenbaum", "main page", "wikipedia", "isbn", "doi", "issn",
}

# Tools that job adverts mention often, added by hand, with their common
# spellings (canonical name first).
HUMANITARIAN = [
    ("excel", ["excel", "microsoft excel", "ms excel"]),
    ("power bi", ["power bi", "powerbi", "microsoft power bi"]),
    ("kobo", ["kobo", "kobotoolbox", "kobo toolbox", "kobocollect"]),
    ("odk", ["odk", "open data kit", "odk collect"]),
    ("dhis2", ["dhis2", "dhis 2", "dhis"]),
    ("spss", ["spss", "ibm spss"]),
    ("stata", ["stata"]),
    ("r", ["r programming", "r studio", "rstudio"]),
    ("python", ["python"]),
    ("sql", ["sql"]),
    ("tableau", ["tableau"]),
    ("arcgis", ["arcgis", "esri arcgis"]),
    ("qgis", ["qgis"]),
    ("nvivo", ["nvivo"]),
    ("atlas.ti", ["atlas.ti", "atlas ti"]),
    ("commcare", ["commcare"]),
    ("surveycto", ["surveycto"]),
    ("ona", ["ona data", "ona.io"]),
    ("epi info", ["epi info"]),
    ("cspro", ["cspro"]),
    ("microsoft access", ["microsoft access", "ms access"]),
    ("google sheets", ["google sheets"]),
    ("sharepoint", ["sharepoint"]),
    ("activityinfo", ["activityinfo"]),
    ("hdx", ["hdx", "humanitarian data exchange"]),
    ("gis", ["gis"]),
    ("remote sensing", ["remote sensing"]),
    ("data visualisation", ["data visualisation", "data visualization"]),
    ("data analysis", ["data analysis", "data analytics"]),
    ("data management", ["data management"]),
    ("information management", ["information management"]),
    ("database management", ["database management"]),
    ("monitoring and evaluation", ["monitoring and evaluation", "m&e", "meal"]),
    ("survey design", ["survey design", "questionnaire design"]),
    ("needs assessment", ["needs assessment"]),
    ("mobile data collection", ["mobile data collection"]),
    # common data-engineering tools that the Wikipedia seeds miss
    ("hadoop", ["hadoop", "apache hadoop"]),
    ("spark", ["spark", "apache spark", "pyspark"]),
    ("git", ["git", "github"]),
    ("docker", ["docker"]),
]

# Clearly technical names, never flagged even if a dictionary lists the word.
NOT_AMBIGUOUS = {"python", "java", "javascript", "matlab", "perl", "php", "kotlin",
                 "scala", "erlang", "fortran", "cobol", "haskell", "clojure",
                 "sql", "stata", "spss", "sas", "tableau", "hadoop", "mysql",
                 "pandas", "numpy", "keras", "tensorflow", "pytorch", "qgis",
                 "postgresql", "mariadb", "sqlite", "libreoffice", "sharepoint",
                 "ingres", "prolog", "ocaml", "lisp", "elixir", "pyspark", "github"}

# Skill names that are also ordinary words: flagged for care when matching.
AMBIGUOUS_EXTRA = {"go", "r", "c", "d", "e", "j", "s", "basic", "logo", "julia",
                   "ruby", "swift", "rust", "scratch", "excel", "access", "ona",
                   "meal", "chef", "hope", "joy", "self", "red", "ring", "pure",
                   "clean", "io", "dart", "pascal", "ada", "simula", "elm", "boo"}


def english_words():
    """Lower-case English words, if the system has a word list (optional)."""
    for p in ("/usr/share/dict/words", "/usr/share/dict/american-english"):
        if Path(p).exists():
            return {w.strip().lower() for w in Path(p).read_text(errors="ignore").split()}
    return set()


# Fetching (with the bronze cache)

def get_page(title, offline=False):
    """Return the HTML of a Wikipedia page, from bronze if we already have it."""
    name = title.replace("/", "_")
    saved = find_raw(SOURCE, name)
    if saved:
        return load_raw(saved)["payload"]["html"]
    if offline:
        return None
    url = WIKI + title
    print(f"  fetching {url}")
    html = fetch(url).text
    save_raw(SOURCE, name, {"url": url, "title": title, "html": html})
    return html


# Parsing

def wiki_title(href, base=WIKI):
    """'/wiki/R_(programming_language)' or a full URL -> 'R_(programming_language)'."""
    url = urlparse(urljoin(base, href))
    if url.netloc != "en.wikipedia.org" or not url.path.startswith("/wiki/"):
        return None
    title = unquote(url.path[len("/wiki/"):])
    if not title or ":" in title:           # File:, Category:, Help:, ...
        return None
    return title


def article_body(html):
    soup = BeautifulSoup(html, "lxml")
    bodies = soup.select("div.mw-parser-output")
    if not bodies:
        return None
    body = max(bodies, key=lambda b: len(b.find_all("a")))   # the article, not a notice
    for selector in NOISE:
        for el in body.select(selector):
            el.decompose()
    return body


def items(body):
    """Yield (section heading, wiki title) for the main link of each list item / table row."""
    section = ""
    for el in body.descendants:
        if not isinstance(el, Tag):
            continue
        if el.name in ("h2", "h3", "h4"):
            section = el.get_text(" ", strip=True)
            continue
        if SKIP_SECTIONS.search(section):
            continue
        cell = None
        if el.name == "li":
            cell = el
        elif el.name == "tr":
            cell = el.find(["td", "th"])
        if cell is None:
            continue
        # The first link of an item is what the item is about. Links in nested
        # lists belong to those lists, so stop at them.
        for a in cell.find_all("a", href=True):
            if a.find_parent(el.name) is not el:  # belongs to a nested list/table
                break
            if "new" in (a.get("class") or []):   # red link: no article
                continue
            title = wiki_title(a["href"])
            if title:
                yield section, title
            break


def clean(title):
    """'R_(programming_language)' -> 'r'; 'Power BI' -> 'power bi'."""
    name = title.split("#")[0].replace("_", " ")
    name = re.sub(r"\s*\([^)]*\)", "", name)        # no brackets
    name = re.sub(r"\s*\[[^\]]*\]", "", name)
    name = name.replace("–", "-").replace("—", "-")
    name = re.sub(r"\s+", " ", name).strip().lower()
    return name


def keep(name):
    if not name or name in GENERIC:
        return False
    if len(name) > 40 or len(name.split()) > 4:
        return False
    if re.search(r"\b(ltd|inc|corporation|company|gmbh|foundation|university)\b", name):
        return False                                  # organisations, not skills
    if re.fullmatch(r"[\d\s.,-]+", name):          # years and numbers
        return False
    if re.match(r"(list|outline|comparison|history|glossary|index|timeline) of ", name):
        return False
    return True


def should_follow(title):
    return (title.startswith(FOLLOW_PREFIX) and FOLLOW_TOPIC.search(title)
            and not NOT_SKILLS.search(title))


# Main

def build(offline=False):
    words = english_words()
    vocab = OrderedDict()   # skill -> row; the first page a skill was seen on wins
    queue = [(t, kind, t) for t, kind in SEEDS.items()]
    seen_pages = set(SEEDS)
    followed = 0

    while queue:
        title, kind, seed = queue.pop(0)
        html = get_page(title, offline=offline)
        if html is None:
            print(f"  (not saved yet, skipped: {title})")
            continue
        body = article_body(html)
        if body is None:
            continue
        n_before = len(vocab)
        for section, target in items(body):
            if target in seen_pages:
                continue
            if title in SEEDS and should_follow(target) and followed < MAX_FOLLOWED:
                seen_pages.add(target)
                queue.append((target, kind, seed))
                followed += 1
                continue
            if target.startswith(FOLLOW_PREFIX):
                continue
            skill = clean(target)
            if not keep(skill) or skill in vocab:
                continue
            vocab[skill] = {
                "skill": skill,
                "canonical": skill,
                "kind": kind,
                "wiki_title": target,
                "source_page": WIKI + title,
                "section": section[:60],
            }
        print(f"{title}: +{len(vocab) - n_before} skills (total {len(vocab)})")

    for canonical, variants in HUMANITARIAN:
        for v in variants:
            row = vocab.get(v)
            if row:                                   # already from Wikipedia
                row["canonical"] = canonical
            else:
                vocab[v] = {"skill": v, "canonical": canonical, "kind": "added by hand",
                            "wiki_title": "", "source_page": "manual", "section": ""}

    for row in vocab.values():
        s = row["skill"]
        row["n_words"] = len(s.split())
        row["ambiguous"] = int(s not in NOT_AMBIGUOUS and (
            len(s) <= 2 or s in AMBIGUOUS_EXTRA or (row["n_words"] == 1 and s in words)))

    OUT.parent.mkdir(parents=True, exist_ok=True)
    cols = ["skill", "canonical", "kind", "n_words", "ambiguous",
            "source_page", "wiki_title", "section"]
    with OUT.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(vocab.values())
    print(f"\nWrote {len(vocab)} skills to {OUT} "
          f"({sum(r['ambiguous'] for r in vocab.values())} flagged ambiguous)")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--offline", action="store_true",
                    help="do not fetch; build from pages already in data/bronze")
    build(**vars(ap.parse_args()))
