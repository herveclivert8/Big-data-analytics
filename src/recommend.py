"""
Stage 5 - Job recommender: the text of a CV in, the 10 best open jobs out.

The CV goes through exactly the same steps as the adverts (src/processing.py): same words
and word pairs, same TF-IDF model, same skills vocabulary. Jobs that were open on the day we
collected them are ranked by cosine similarity with the CV.

Usage (from the repository folder, after src/processing.py)
-----
    python src/recommend.py examples/cv_data_scientist.txt
    python src/recommend.py data/cvs/member1.txt --languages english french --levels junior
    python src/recommend.py --summary       # after the judging: how many would we apply to?
    python src/recommend.py --check         # test the recommender itself

Your CV: plain text (.txt), in English, without your name, address, email or phone number.
Put it in data/cvs/, which is never sent to GitHub.

Output: docs/recommendations/<name of the CV>.csv. Open each job and write yes or no in the
column `would_apply`. Your answers are kept when you run the same CV again.
"""
import argparse
import math
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))                    # bda.py lives in the repository folder
import bda  # noqa: E402
from processing import load_stop_words, load_vocabulary, match_skills, prepare_text  # noqa: E402
from pyspark.ml import PipelineModel  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

OUT = ROOT / "docs" / "recommendations"
LEVELS = {"junior": ["Student or intern", "Entry level", "Not stated"],
          "experienced": ["Experienced", "Senior", "Not stated"],
          "lead": ["Senior", "Lead or manager", "Not stated"]}
# adverts written in, or asking for, one of these are hidden if you do not speak it (--languages)
LANGUAGE_CHOICES = ["english", "french", "german", "dutch", "italian", "spanish", "portuguese"]


class Recommender:
    """Loads the gold tables once; recommend() can then be called for many CVs."""

    def __init__(self, spark, data):
        gold = data / "gold"
        load_stop_words()
        self.spark = spark
        self.model = PipelineModel.load(str(gold / "tfidf_model"))
        self.vocab = load_vocabulary(spark, data / "vocab" / "skills.csv").cache()
        skills = (spark.read.parquet(str(gold / "job_skills"))
                  .groupBy("job_id").agg(F.sort_array(F.collect_set("skill")).alias("job_skills")))
        facts = (spark.read.parquet(str(gold / "jobs_dedup"))
                 .select("job_id", "url", "experience", "languages_asked",
                         F.element_at("organisations", 1).alias("company"),
                         F.array_join("countries", ", ").alias("country"),
                         F.element_at("advert_languages", 1).alias("written_in")))
        self.jobs = (spark.read.parquet(str(gold / "tfidf_features")).filter("is_open")
                     .join(facts, "job_id").join(skills, "job_id", "left").cache())

    def read_cv(self, text):
        """CV text -> (TF-IDF vector, skills), with the functions used for the adverts."""
        # a new line or a bullet starts a new item, not a new sentence: with a comma in front,
        # 'Excel' at the start of a line is still recognised as the tool
        lines = [line.strip(" -*•\t") for line in text.splitlines()]
        body = ", ".join(line for line in lines if line)
        cv = prepare_text(self.spark.createDataFrame([(0, body)], "job_id long, body string")).cache()
        vector = self.model.transform(cv).first()["tfidf"]
        return vector, sorted(r.skill for r in match_skills(cv, self.vocab).collect())

    def recommend(self, text, n=10, languages=None, levels=None, countries=None):
        vector, cv_skills = self.read_cv(text)
        if vector.numNonzeros() == 0:
            raise ValueError("No word of this CV appears in the adverts: is it a text file, in English?")
        jobs = self.jobs
        if languages:
            unknown = [x for x in LANGUAGE_CHOICES if x not in languages]
            jobs = jobs.filter(F.lower("written_in").isin(*languages, "unknown"))
            jobs = jobs.filter(~F.arrays_overlap("languages_asked", F.array(*map(F.lit, unknown))))
        if levels:
            jobs = jobs.filter(F.col("experience").isin(*levels))
        if countries:
            jobs = jobs.filter(F.col("country").isin(*countries))

        # every vector has length 1, so the dot product is the cosine similarity
        cosine = F.udf(lambda v: float(v.dot(vector)), "double")
        mine = F.array(*map(F.lit, cv_skills)) if cv_skills else F.array().cast("array<string>")
        theirs = F.coalesce("job_skills", F.array().cast("array<string>"))
        top = (jobs.withColumn("similarity", cosine("tfidf"))
               .orderBy(F.desc("similarity"), "job_id").limit(n)
               .select("job_id", "title", "company", "country", "written_in", "experience",
                       F.round("similarity", 3).alias("similarity"),
                       F.array_join(F.array_intersect(theirs, mine), ", ").alias("shared_skills"),
                       F.array_join(F.array_except(theirs, mine), ", ").alias("other_skills_asked"),
                       "url").toPandas())
        top.insert(0, "rank", range(1, len(top) + 1))
        return top, cv_skills


def save(top, path):
    """Write the list for the judging; keep the answers already given for the same jobs."""
    top = top.drop(columns="job_id").assign(would_apply="", why="")
    if path.exists():
        old = pd.read_csv(path, dtype=str, keep_default_na=False).set_index("url")
        for column in ("would_apply", "why"):
            top[column] = [old[column].get(url, "") for url in top["url"]]
    path.parent.mkdir(parents=True, exist_ok=True)
    top.to_csv(path, index=False)
    return top


def summary(folder):
    """Share of the recommended jobs that each person would really apply to."""
    lines = ["# Would we apply? Each top 10 judged by hand", "",
             "| CV | Jobs read | Would apply | Share |", "|---|---|---|---|"]
    for path in sorted(folder.glob("*.csv")):
        answers = pd.read_csv(path, dtype=str, keep_default_na=False)["would_apply"].str.strip().str.lower()
        read, yes = answers.isin(["yes", "no"]).sum(), (answers == "yes").sum()
        lines.append(f"| {path.stem} | {read} of {len(answers)} | {yes} | "
                     + (f"{100 * yes / read:.0f}% |" if read else "not judged yet |"))
    text = "\n".join(lines) + "\n"
    (folder / "summary.md").write_text(text)
    print(text)


def check(rec, data, n=20):
    """Two independent tests.
    1. Give the recommender the text of an advert as if it were a CV: that advert must come
       first, with a similarity close to 1.
    2. Compute the cosine again in plain Python, with the full formula, for every open job."""
    texts = (rec.spark.read.parquet(str(data / "gold" / "jobs_dedup"))
             .orderBy(F.rand(5)).limit(n).select("job_id", "plain_text").collect())
    first, scores = 0, []
    for r in texts:
        top, _ = rec.recommend(r.plain_text, n=1)
        first += top.job_id[0] == r.job_id
        scores.append(top.similarity[0])
    print(f"1. advert given as a CV: it comes first {first} times out of {n} "
          f"(lowest similarity {min(scores)})")

    text = (ROOT / "examples" / "cv_data_scientist.txt").read_text()
    vector, _ = rec.read_cv(text)
    cv = dict(zip(vector.indices.tolist(), vector.values.tolist()))
    again = {}
    for r in rec.jobs.select("job_id", "tfidf").collect():
        job = dict(zip(r.tfidf.indices.tolist(), r.tfidf.values.tolist()))
        dot = sum(x * cv[i] for i, x in job.items() if i in cv)
        size = math.sqrt(sum(x * x for x in job.values())) * math.sqrt(sum(x * x for x in cv.values()))
        again[r.job_id] = dot / size if size else 0.0
    best = sorted(again, key=lambda i: (-again[i], i))[:10]
    top, _ = rec.recommend(text)
    same = best == list(top.job_id)
    print(f"2. top 10 computed again in plain Python over {len(again):,} jobs: {'same' if same else 'DIFFERENT'}")
    if first < n or not same:
        raise SystemExit("CHECK FAILED")
    print("ALL CHECKS PASSED")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cv", nargs="*", help="one or more CVs, as .txt files")
    ap.add_argument("--data", default="data", help="data folder (default: data)")
    ap.add_argument("--languages", nargs="+", choices=LANGUAGE_CHOICES,
                    help="languages you speak: hides adverts that are in, or name, another one")
    ap.add_argument("--levels", nargs="+", choices=list(LEVELS), help="hide the other levels")
    ap.add_argument("--check", action="store_true", help="test the recommender")
    ap.add_argument("--summary", action="store_true", help="count the judgements")
    args = ap.parse_args()
    if args.summary:
        return summary(OUT)
    if not args.cv and not args.check:
        ap.error("give a CV file, or --check, or --summary")
    for path in args.cv:
        if not Path(path).is_file():
            raise SystemExit(f"{path} does not exist")

    data = ROOT / args.data
    spark = bda.spark("a2-humanitarian-stage5", memory="4g")
    spark.sparkContext.setLogLevel("ERROR")
    rec = Recommender(spark, data)
    if args.check:
        check(rec, data)
    levels = sorted({x for name in args.levels or [] for x in LEVELS[name]})
    for path in map(Path, args.cv):
        try:
            top, cv_skills = rec.recommend(path.read_text(encoding="utf-8"), languages=args.languages, levels=levels)
        except ValueError as problem:
            print(f"\n=== {path.name}: {problem}")
            continue
        save(top, OUT / f"{path.stem}.csv")
        print(f"\n=== {path.name}\nskills found in the CV: {', '.join(cv_skills) or 'none'}\n")
        for r in top.itertuples():
            print(f"{r.rank:2}. {r.title} | {r.company} | {r.country} | {r.experience}\n"
                  f"    similarity {r.similarity}   shared skills: {r.shared_skills or '-'}\n    {r.url}")
        print(f"\nsaved in {OUT / (path.stem + '.csv')}: write yes or no in the column would_apply")
    spark.stop()


if __name__ == "__main__":
    main()
