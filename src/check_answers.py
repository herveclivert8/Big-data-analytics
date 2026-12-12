"""
Stage 4 - Check the answers in independent ways, and prepare samples to read by hand.

    python src/check_answers.py                # after src/answers.py; about a minute

1. Reposts: compare EVERY pair of adverts in plain Python, without Spark or MinHash.
2. Skills: count a few skills again in the raw (bronze) pages with other code.
3. Shares: the shares of question 1 against the trends table made with window functions.
4. Samples: CSV files in <data>/reading_samples/ with an empty column to fill in by hand.
   Run the script again when they are filled in: it reports how many rows were right.

Writes docs/answers/checks.md (or <data>/answers/checks.md for other data).
"""
import argparse
import gzip
import html
import json
import re
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))                    # bda.py lives in the repository folder
import bda  # noqa: E402
from answers import DATA_SKILLS, load_facts, output_folder, skill_flags  # noqa: E402
from processing import JACCARD_MIN  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

# Skills counted again with a simple pattern on the raw text (case matters for names
# that are also ordinary words).
PATTERNS = {"python": r"(?i:python)", "sql": r"(?i:sql)", "aws": r"(?i:aws|amazon web services)",
            "power bi": r"(?i:power bi)", "databricks": r"(?i:databricks)",
            "machine learning": r"(?i:machine[ -]learning)", "tableau": r"Tableau",
            "snowflake": r"Snowflake", "excel": r"Excel"}
SAMPLE_SIZE = 40


def check_reposts(spark, gold):
    """All pairs, one by one. Two sets can only be 80% the same if the smaller one has at
    least 80% of the size of the larger one, which lets us skip most pairs."""
    rows = (spark.read.parquet(str(gold / "jobs_terms")).filter(F.size("terms") > 0)
            .select("job_id", "terms").collect())
    ids = {}                                     # words -> numbers: faster to compare
    sets = sorted(((r.job_id, {ids.setdefault(t, len(ids)) for t in r.terms}) for r in rows),
                  key=lambda x: len(x[1]))
    exact = set()
    for i, (a, terms_a) in enumerate(sets):
        for b, terms_b in sets[i + 1:]:
            if len(terms_a) < JACCARD_MIN * len(terms_b):
                break                            # sorted by size: all the next ones are larger
            common = len(terms_a & terms_b)
            if common >= JACCARD_MIN * (len(terms_a) + len(terms_b) - common):
                exact.add((min(a, b), max(a, b)))
    found = {(r.kept_id, r.dup_id) for r in
             spark.read.parquet(str(gold / "repost_pairs")).select("kept_id", "dup_id").collect()}
    dups_exact, dups_found = {b for _, b in exact}, {b for _, b in found}
    return (f"- **Reposts.** All {len(sets) * (len(sets) - 1) // 2:,} pairs compared one by one: {len(exact):,} pairs and "
            f"{len(dups_exact):,} reposts. MinHash: {len(found):,} pairs and {len(dups_found):,} reposts. MinHash missed "
            f"{len(dups_exact - dups_found)} reposts and invented {len(dups_found - dups_exact)}.")


def raw_texts(bronze):
    """slug -> text of the latest copy of each advert, from the raw pages, without Spark."""
    latest = {}
    for path in bronze.rglob("*.json.gz"):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            page = json.load(f)
        for job in page["payload"]["data"]:
            if job["slug"] not in latest or page["collected_at"] > latest[job["slug"]][0]:
                latest[job["slug"]] = (page["collected_at"], job["description"])
    return {slug: re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(html.unescape(d or ""))))
            for slug, (_, d) in latest.items()}


def check_skills(spark, gold, bronze):
    texts = raw_texts(bronze)
    in_gold = {r.skill: r["count"] for r in
               spark.read.parquet(str(gold / "job_skills_with_reposts")).groupBy("skill").count().collect()}
    lines = ["| Skill | Spark | Raw pages | Difference |", "|---|---|---|---|"]
    for skill, pattern in PATTERNS.items():
        rx = re.compile(rf"(?<!\w)(?:{pattern})(?!\w)")
        again, ours = sum(bool(rx.search(t)) for t in texts.values()), in_gold.get(skill, 0)
        lines.append(f"| {skill} | {ours} | {again} | {100 * (ours - again) / max(again, 1):+.1f}% |")
    return ("- **Skills.** Adverts that name a skill, counted by Spark and counted again in the raw pages "
            f"({len(texts):,} adverts). Names that are also ordinary words (tableau, snowflake, excel) count only with a capital "
            "letter in mid-sentence in Spark, so a lower number is expected.\n\n" + "\n".join(lines))


def check_shares(spark, gold, facts):
    """Two routes to the same shares: pandas (answers.py) and Spark windows (processing.py)."""
    kept = facts[~facts["repost"]]
    ours = skill_flags(kept, DATA_SKILLS).groupby(kept["period"]).mean().stack()
    trends = (spark.read.parquet(str(gold / "skill_trends")).filter("career_category = 'All categories'")
              .filter(F.col("skill").isin(*DATA_SKILLS)).select("period", "skill", "share").toPandas())
    theirs = trends.set_index(["period", "skill"])["share"]
    gap = (ours.reindex(theirs.index) - theirs).abs().max()
    return (f"- **Shares.** {len(theirs)} shares (skill and day) computed twice, in pandas and with Spark: "
            f"largest difference {gap:.6f}.")


def write_samples(spark, gold, folder):
    """Random samples with an empty column. Existing files are kept: they may be filled in."""
    folder.mkdir(parents=True, exist_ok=True)
    jobs = spark.read.parquet(str(gold / "jobs_terms"))
    skills = (spark.read.parquet(str(gold / "job_skills")).groupBy("job_id")
              .agg(F.array_join(F.array_sort(F.collect_set("skill")), ", ").alias("skills")))
    roles = (spark.read.parquet(str(gold / "jobs_dedup")).filter("is_data_role").join(skills, "job_id", "left")
             .select("title", F.array_join("countries", ", ").alias("country"), "experience",
                     F.array_join("advert_languages", ", ").alias("written_in"),
                     F.array_join("languages_asked", ", ").alias("languages_found"), "skills", "url",
                     F.lit("").alias("really_a_data_role"), F.lit("").alias("experience_right"),
                     F.lit("").alias("languages_really_asked"), F.lit("").alias("skills_right"))
             .orderBy(F.rand(7)).limit(SAMPLE_SIZE))
    detail = spark.read.parquet(str(gold / "repost_detail"))
    link = jobs.select("job_id", "url")
    pairs = (detail.filter("not same_title").orderBy(F.rand(7)).limit(SAMPLE_SIZE)
             .join(link.toDF("kept_id", "kept_url"), "kept_id").join(link.toDF("dup_id", "dup_url"), "dup_id")
             .select("kept_title", "dup_title", F.array_join("kept_cities", ", ").alias("kept_place"),
                     F.array_join("dup_cities", ", ").alias("dup_place"), F.round("jaccard", 2).alias("jaccard"),
                     "kept_url", "dup_url", F.lit("").alias("same_job")))
    for name, table in [("data_roles", roles), ("reposts_other_title", pairs)]:
        if not (folder / f"{name}.csv").exists():
            table.toPandas().to_csv(folder / f"{name}.csv", index=False)


def report_samples(folder):
    """How many rows were marked 'yes', for the columns that somebody filled in."""
    lines = []
    for name, columns in [("data_roles", ["really_a_data_role", "experience_right",
                                          "languages_really_asked", "skills_right"]),
                          ("reposts_other_title", ["same_job"])]:
        table = pd.read_csv(folder / f"{name}.csv", dtype=str, keep_default_na=False)
        for c in columns:
            answers = table[c].str.strip().str.lower()
            done = answers.isin(["yes", "no"]).sum()
            result = f"{(answers == 'yes').sum()} yes out of {done} read" if done else "not read yet"
            lines.append(f"    - `{name}.csv`, {c}: {result}")
    return "- **Samples read by hand.**\n" + "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data", help="data folder (default: data)")
    ap.add_argument("--bronze", help="raw adverts (default: <data>/bronze/source=arbeitnow_jobs)")
    args = ap.parse_args()
    data, gold = ROOT / args.data, ROOT / args.data / "gold"
    bronze = Path(args.bronze) if args.bronze else data / "bronze" / "source=arbeitnow_jobs"

    spark = bda.spark("a2-humanitarian-checks", memory="4g")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    folder = data / "reading_samples"
    write_samples(spark, gold, folder)
    parts = [check_reposts(spark, gold), check_skills(spark, gold, bronze),
             check_shares(spark, gold, load_facts(spark, gold)), report_samples(folder)]
    text = ("<!-- written by src/check_answers.py: run the script again, do not edit -->\n"
            "# Independent checks of the results\n\n" + "\n\n".join(parts) + "\n")
    out = output_folder(args.data)
    out.mkdir(parents=True, exist_ok=True)
    (out / "checks.md").write_text(text)
    print(text)
    print(f"samples to read by hand: {folder}")
    spark.stop()


if __name__ == "__main__":
    main()
