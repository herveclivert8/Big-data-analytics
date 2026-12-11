"""
Stage 3 - Process the ReliefWeb adverts at scale with Spark (silver -> gold).

    0. (src/silver_jobs.py) bronze -> silver: one clean row per advert, no personal data
    1. clean text (no HTML / Markdown) -> words and word pairs
    2. find reposted adverts with MinHash, keep one, count the rest
    3. match the skills vocabulary against every advert (+ languages asked for)
    4. skills by year and career category, growth with window functions,
       computed twice: without reposts and with them (question 3)
    5. TF-IDF features for the recommender

Evidence for "thinking about scale" is written as we go: the time of every step, rows and
sizes on disk, and the query plan (explain) of the heavy steps. Spark UI screenshots:
run with --hold, open the address printed at the start, and take them before pressing Enter.

Usage (from the repository folder)
-----
    python src/processing.py --sample 2000          # try on a small sample
    python src/processing.py                        # everything
    python src/processing.py --data data/test       # the fake test data

Inputs
    <data>/silver/jobs                      Parquet written by src/silver_jobs.py
    <data>/vocab/skills.csv                 written by src/scrape_skills.py (Stage 2)
Outputs
    <data>/gold/...                         one Parquet folder per table (listed in main)
    docs/evidence/ (or <data>/evidence/ for test data)   timings, sizes, query plans
"""
import argparse
import contextlib
import io
import json
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))                    # bda.py lives in the repository folder
import bda  # noqa: E402
from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.feature import (CountVectorizer, HashingTF, IDF, MinHashLSH,  # noqa: E402
                                NGram, Normalizer, RegexTokenizer, StopWordsRemover)
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

# MinHash settings: BANDS x ROWS hash functions. Two adverts become "candidates" if ALL
# the ROWS hashes of at least one band agree. Then we check the real Jaccard similarity.
BANDS, ROWS = 10, 4
JACCARD_MIN = 0.80            # >= 80% of the same words/word pairs = same advert

# Names that are also everyday English words, matched with care (see load_vocabulary),
# on top of those flagged `ambiguous` in the Stage 2 vocabulary. Extend this after you
# look at the most frequent matched skills (see the sanity check in main()).
AMBIGUOUS = {"go", "basic", "processing", "scratch", "swift", "rust", "julia", "ada",
             "logo", "self", "pure", "max", "io", "mercury"}

# Languages an advert may ask for (question 2). A mention is not always a requirement:
# Stage 4 reads a sample of adverts by hand to see how often it is.
LANGUAGES = {"english", "french", "arabic", "spanish", "portuguese", "russian", "chinese",
             "swahili", "kiswahili", "amharic", "somali", "kinyarwanda", "tigrinya", "oromo",
             "luganda", "lingala", "hausa", "dari", "pashto", "urdu", "ukrainian", "turkish",
             "kurdish", "burmese", "bengali", "hindi"}


# =============================================================== evidence for the report
class Evidence:
    """Timings, row counts, sizes on disk and query plans, saved for the report."""

    def __init__(self, folder, spark):
        self.folder = Path(folder)
        (self.folder / "plans").mkdir(parents=True, exist_ok=True)
        conf = spark.sparkContext.getConf()
        self.data = {"started": datetime.now(timezone.utc).isoformat(), "steps": {},
                     "rows": {}, "sizes_mb": {},
                     "spark": {"version": spark.version,
                               "master": conf.get("spark.master"),
                               "driver_memory": conf.get("spark.driver.memory"),
                               "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
                               "cores": spark.sparkContext.defaultParallelism}}

    @contextlib.contextmanager
    def step(self, name):
        print(f"== {name}")
        t0 = time.perf_counter()
        yield
        seconds = round(time.perf_counter() - t0, 1)
        self.data["steps"][name] = seconds
        print(f"   {name}: {seconds} s")

    def plan(self, name, df):
        """Save the physical plan (explain) of a DataFrame: joins, shuffles, broadcasts."""
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            df.explain(mode="formatted")
        (self.folder / "plans" / f"{name}.txt").write_text(out.getvalue())

    def rows(self, name, n):
        self.data["rows"][name] = int(n)
        print(f"   {name}: {n:,} rows")

    def size(self, name, path):
        mb = sum(f.stat().st_size for f in Path(path).rglob("*") if f.is_file()) / 1e6
        self.data["sizes_mb"][name] = round(mb, 2)

    def save(self):
        self.data["finished"] = datetime.now(timezone.utc).isoformat()
        path = self.folder / "stage3_metrics.json"
        path.write_text(json.dumps(self.data, indent=2))
        print(f"evidence saved in {self.folder}")


def write(df, path, ev, name):
    """Write one gold table and note its size and rows."""
    df.write.mode("overwrite").parquet(str(path))
    ev.size(name, path)
    ev.rows(name, df.sparkSession.read.parquet(str(path)).count())


# =============================================================== 1. text cleaning
def strip_markup(col):
    """HTML + Markdown -> plain text (case kept, so it stays readable)."""
    c = F.regexp_replace(col, r"<[^>]+>", " ")                              # HTML tags
    c = F.regexp_replace(c, r"&(?:#\d+|#x[0-9a-fA-F]+|[a-zA-Z]+);", " ")    # &nbsp; &amp; ...
    c = F.regexp_replace(c, r"!?\[([^\]]*)\]\([^)]*\)", "$1")               # [text](url)
    c = F.regexp_replace(c, r"(?:https?://|www\.)\S+", " ")                 # bare URLs
    c = F.regexp_replace(c, r"\S+@\S+", " ")                                # e-mails
    c = F.regexp_replace(c, r"(?m)^\s{0,3}#{1,6}\s*", " ")                  # # headings
    c = F.regexp_replace(c, r"[*_`~|>]+", " ")                              # bold, code, quotes
    return F.trim(F.regexp_replace(c, r"\s+", " "))


def tokenise(df, text_col, out_col="tokens"):
    """Lower-case words. Same function is used for adverts AND the vocabulary, so a
    skill like 'Monitoring and Evaluation' is spelt the same way on both sides."""
    # a lone capital R (the language) would be lost as a 1-letter word: protect it
    protected = F.regexp_replace(F.coalesce(F.col(text_col), F.lit("")),
                                 r"(?<![A-Za-z0-9&/(])R(?![A-Za-z0-9&/)])", "rlang")
    df = df.withColumn("_t", F.lower(protected))
    # words may end in ++ or # (c++, c#, f#); 1-letter words are dropped
    df = RegexTokenizer(inputCol="_t", outputCol="_w", pattern=r"[a-z0-9]+(?:\+\+|#)?",
                        gaps=False, minTokenLength=2).transform(df)
    df = StopWordsRemover(inputCol="_w", outputCol="_s").transform(df)
    df = df.withColumn(out_col, F.filter("_s", lambda t: ~t.rlike(r"^[0-9]+$")))  # no numbers
    return df.drop("_t", "_w", "_s")


def add_terms(df):
    """terms = single words + word pairs ('machine learning')."""
    df = NGram(n=2, inputCol="tokens", outputCol="bigrams").transform(df)
    return df.withColumn("terms", F.concat("tokens", "bigrams"))


# A word written with a capital letter in the middle of a sentence ("skills in Excel"),
# not after a full stop ("Excel in your work..."). Used for ambiguous skill names.
MID_SENTENCE_CAPITAL = r"(?<=[a-z0-9,;:)]\s)([A-Z][A-Za-z0-9+#]*)"


def prepare_text(jobs):
    jobs = jobs.withColumn("plain_text", strip_markup(F.coalesce("body", F.lit(""))))
    jobs = tokenise(jobs, "plain_text")
    jobs = jobs.withColumn("capitalised", F.array_distinct(F.transform(
        F.regexp_extract_all("plain_text", F.lit(MID_SENTENCE_CAPITAL), 1), F.lower)))
    return add_terms(jobs).drop("body")


# =============================================================== 2. reposts (MinHash)
def drop_reposts(jobs):
    """Keep the earliest advert of every group of near-identical adverts.

    Plain approxSimilarityJoin treats two adverts as candidates when ANY single hash
    matches - far too many pairs on 100k+ texts. So we use MinHash signatures and
    'band' them: candidates must agree on ROWS hashes at once in at least one band.
    Candidates are then checked with the exact Jaccard similarity.
    """
    nonempty = jobs.filter(F.size("terms") > 0)
    n_empty = jobs.count() - nonempty.count()

    tf = HashingTF(inputCol="terms", outputCol="tf", numFeatures=1 << 20,
                   binary=True).transform(nonempty.select("job_id", "terms"))
    lsh = MinHashLSH(inputCol="tf", outputCol="sig", numHashTables=BANDS * ROWS, seed=42)
    sig = lsh.fit(tf).transform(tf).withColumn(
        "h", F.transform("sig", lambda v: vector_to_array(v)[0]))

    bands = F.explode(F.array(*[
        F.struct(F.lit(b).alias("band"),
                 F.concat_ws("_", F.slice("h", b * ROWS + 1, ROWS).cast("array<string>")).alias("key"))
        for b in range(BANDS)])).alias("bk")
    buckets = (sig.select("job_id", bands)
               .groupBy("bk.band", "bk.key").agg(F.collect_list("job_id").alias("ids"))
               .filter(F.size("ids") > 1))
    candidates = (buckets.select(F.explode("ids").alias("a"), "ids")
                  .select("a", F.explode("ids").alias("b"))
                  .filter("a < b").distinct())

    sets = nonempty.select("job_id", F.array_distinct("terms").alias("t"))
    da = sets.withColumnRenamed("job_id", "a").withColumnRenamed("t", "ta")
    db = sets.withColumnRenamed("job_id", "b").withColumnRenamed("t", "tb")
    pairs = (candidates.join(da, "a").join(db, "b")
             .withColumn("jaccard", F.size(F.array_intersect("ta", "tb")) /
                                    F.size(F.array_union("ta", "tb")))
             .filter(F.col("jaccard") >= JACCARD_MIN)
             .select(F.col("a").alias("kept_id"), F.col("b").alias("dup_id"), "jaccard")
             .cache())

    # earlier id = earlier advert. An advert is a repost if ANY earlier advert matches it.
    dup_ids = pairs.select(F.col("dup_id").alias("job_id")).distinct()
    kept = nonempty.join(dup_ids, "job_id", "left_anti")
    n_removed = dup_ids.count()
    print(f"adverts with no text (dropped): {n_empty}")
    print(f"reposts removed: {n_removed}  |  adverts kept: {kept.count()}")
    return kept, pairs, n_removed


# =============================================================== 3. skills match
def load_vocabulary(spark, vocab_csv):
    """The Stage 2 vocabulary (data/vocab/skills.csv: skill, report_as, ambiguous,
    source_page) -> one row per term to look for:
        term     the skill name, tokenised exactly like the adverts
        skill    the name we count it under (report_as: kobotoolbox -> kobo)
        careful  True for names that are also ordinary words (excel, go, mean...):
                 they only count when written with a capital in mid-sentence
    """
    v = spark.read.option("header", True).csv(str(vocab_csv)).dropna(subset=["skill"])
    if "report_as" not in v.columns:
        v = v.withColumn("report_as", F.col("skill"))
    if "ambiguous" not in v.columns:
        v = v.withColumn("ambiguous", F.lit("false"))
    if "skill_group" not in v.columns:
        v = v.withColumn("skill_group", F.lit(None).cast("string"))
    # the vocabulary is lower case, but tokenise() only protects a capital R (-> 'rlang'),
    # which is already a careful match: the lower-case letter r is never counted
    v = v.withColumn("_name", F.when(F.trim("skill") == "r", F.lit("R")).otherwise(F.col("skill")))
    v = tokenise(v, "_name")
    v = (v.filter(F.size("tokens").between(1, 2))            # words and word pairs only
          .withColumn("term", F.array_join("tokens", " "))
          .withColumn("careful", (F.size("tokens") == 1) & (F.col("term") != "rlang") &
                      ((F.lower("ambiguous") == "true") | F.col("term").isin(*AMBIGUOUS)))
          .dropDuplicates(["term"])
          .select("term", F.coalesce("report_as", "skill").alias("skill"), "skill_group",
                  "careful"))
    return v


def match_skills(jobs, vocab):
    """Join (advert, term) with the vocabulary -> (advert, skill).
    Ordinary names are matched on all words and word pairs; careful names only on the
    words written with a capital letter in mid-sentence."""
    vocab = F.broadcast(vocab)
    plain = (jobs.select("job_id", F.explode(F.array_distinct("terms")).alias("term"))
             .join(vocab.filter(~F.col("careful")), "term"))
    careful = (jobs.select("job_id", F.explode("capitalised").alias("term"))
               .join(vocab.filter(F.col("careful")), "term"))
    return (plain.unionByName(careful)
            .select("job_id", "skill", "skill_group").distinct())


# =============================================================== 4. trends
def skill_trends(jobs, job_skills, min_year=None):
    """Share of adverts mentioning each skill, per year and career category,
    plus growth measured with window functions (lag, rank)."""
    cats = F.when(F.size("career_categories") > 0, F.col("career_categories")) \
            .otherwise(F.array(F.lit("Unspecified")))
    by_cat = jobs.select("job_id", "posted_year",
                         F.explode(cats).alias("career_category"))
    overall = jobs.select("job_id", "posted_year",
                          F.lit("All categories").alias("career_category"))
    base = by_cat.unionByName(overall).filter(F.col("posted_year").isNotNull())

    n_ads = base.groupBy("career_category", "posted_year") \
                .agg(F.countDistinct("job_id").alias("n_ads"))
    counts = (base.join(job_skills, "job_id")
              .groupBy("career_category", "posted_year", "skill")
              .agg(F.countDistinct("job_id").alias("n_with_skill")))

    # full grid (category x skill x every year) so missing years count as 0
    spark = jobs.sparkSession
    lo, hi = jobs.agg(F.min("posted_year"), F.max("posted_year")).first()
    years = spark.range(lo, hi + 1).select(F.col("id").cast("int").alias("posted_year"))
    grid = (counts.select("career_category", "skill").distinct()
            .crossJoin(years)
            .join(n_ads, ["career_category", "posted_year"], "left")
            .join(counts, ["career_category", "posted_year", "skill"], "left")
            .fillna({"n_ads": 0, "n_with_skill": 0})
            .withColumn("share", F.when(F.col("n_ads") > 0,
                                        F.col("n_with_skill") / F.col("n_ads"))))

    w = Window.partitionBy("career_category", "skill").orderBy("posted_year")
    w_rank = Window.partitionBy("career_category", "posted_year") \
                   .orderBy(F.desc("n_with_skill"), "skill")
    return (grid
            .withColumn("share_prev_year", F.lag("share", 1).over(w))
            .withColumn("share_3y_ago", F.lag("share", 3).over(w))
            .withColumn("change_1y", F.col("share") - F.col("share_prev_year"))
            .withColumn("change_3y", F.col("share") - F.col("share_3y_ago"))
            .withColumn("rel_growth_1y", F.when(F.col("share_prev_year") > 0,
                        F.col("share") / F.col("share_prev_year") - 1))
            .withColumn("rank_in_year", F.when(F.col("n_with_skill") > 0,
                                               F.rank().over(w_rank))))


# =============================================================== 5. TF-IDF
def fit_tfidf(jobs, vocab_size=100_000, min_df=5):
    """Counts -> IDF -> L2-normalised, so cosine similarity = dot product.
    The fitted model keeps the vocabulary: Stage 4 transforms the CV with it."""
    pipe = Pipeline(stages=[
        CountVectorizer(inputCol="terms", outputCol="tf", vocabSize=vocab_size, minDF=min_df),
        IDF(inputCol="tf", outputCol="tfidf_raw", minDocFreq=min_df),
        Normalizer(inputCol="tfidf_raw", outputCol="tfidf", p=2.0)])
    model = pipe.fit(jobs)
    return model, model.transform(jobs).select("job_id", "title", "posted_year",
                                                "is_open", "tfidf")


def top_terms(model, features_row, k=10):
    """Debug helper: the k heaviest terms of one advert."""
    vocab = model.stages[0].vocabulary
    v = features_row["tfidf"]
    best = sorted(zip(v.indices, v.values), key=lambda x: -x[1])[:k]
    return [(vocab[i], round(float(s), 3)) for i, s in best]


# =============================================================== question 3 helpers
def repost_summary(jobs, pairs):
    """Per year: adverts, reposts removed, and how many reposts were in another country."""
    facts = jobs.select("job_id", "posted_year", "created", F.array_sort("countries").alias("c"))
    a = facts.select(F.col("job_id").alias("kept_id"), F.col("created").alias("kept_created"),
                     F.col("c").alias("kept_countries"))
    b = facts.select(F.col("job_id").alias("dup_id"), "posted_year", "created",
                     F.col("c").alias("dup_countries"))
    # one row per removed advert: the closest earlier advert it repeats
    w = Window.partitionBy("dup_id").orderBy(F.desc("jaccard"), "kept_id")
    detail = (pairs.join(a, "kept_id").join(b, "dup_id")
              .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
              .withColumn("other_country", F.col("kept_countries") != F.col("dup_countries"))
              .withColumn("days_apart", F.datediff("created", "kept_created")))
    per_year = (jobs.groupBy("posted_year").agg(F.count("*").alias("n_ads"))
                .join(detail.groupBy("posted_year").agg(
                          F.count("*").alias("n_reposts"),
                          F.sum(F.col("other_country").cast("int")).alias("n_other_country"),
                          F.expr("percentile_approx(days_apart, 0.5)").alias("median_days_apart")),
                      "posted_year", "left")
                .fillna({"n_reposts": 0, "n_other_country": 0})
                .withColumn("share_reposts", F.col("n_reposts") / F.col("n_ads"))
                .orderBy("posted_year"))
    return detail, per_year


def languages_asked(jobs):
    """Languages named in the advert (a mention, not always a requirement)."""
    langs = F.array(*[F.lit(x) for x in sorted(LANGUAGES)])
    return F.array_sort(F.array_distinct(
        F.transform(F.array_intersect("tokens", langs),
                    lambda x: F.when(x == "kiswahili", "swahili").otherwise(x))))


# =============================================================== main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data", help="data folder (default: data)")
    ap.add_argument("--vocab", help="skills vocabulary CSV "
                    "(default: <data>/vocab/skills.csv)")
    ap.add_argument("--sample", type=int, help="only use this many adverts (for testing)")
    ap.add_argument("--memory", default="4g")
    ap.add_argument("--partitions", type=int, default=16, help="spark.sql.shuffle.partitions")
    ap.add_argument("--hold", action="store_true",
                    help="keep Spark (and its UI) alive at the end, for screenshots")
    args = ap.parse_args()

    data = ROOT / args.data
    silver = data / "silver" / "jobs"
    vocab_csv = Path(args.vocab) if args.vocab else data / "vocab" / "skills.csv"
    gold = data / "gold"
    for need, step in ((silver, "src/silver_jobs.py"), (vocab_csv, "src/scrape_skills.py")):
        if not need.exists():
            raise SystemExit(f"{need} is missing: run {step} first.")

    spark = bda.spark("a2-humanitarian-stage3", memory=args.memory,
                      shuffle_partitions=args.partitions)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    print("Spark UI:", spark.sparkContext.uiWebUrl)
    real_run = args.data == "data" and not args.sample
    ev = Evidence(ROOT / "docs" / "evidence" if real_run else data / "evidence", spark)
    ev.size("silver_jobs", silver)

    jobs = spark.read.parquet(str(silver))
    if args.sample:
        jobs = jobs.orderBy("job_id").limit(args.sample)
    ev.rows("silver_jobs", jobs.count())

    # 1. text -> words and word pairs. Written to disk once, then read back: every later
    # step starts from this file instead of recomputing the regular expressions.
    with ev.step("1_text"):
        terms = prepare_text(jobs).withColumn("languages_asked", languages_asked(jobs))
        write(terms, gold / "jobs_terms", ev, "jobs_terms")
        terms = spark.read.parquet(str(gold / "jobs_terms"))

    # 2. reposts
    with ev.step("2_reposts"):
        kept, pairs, n_removed = drop_reposts(terms)
        ev.plan("2_repost_candidates_join", pairs)
        write(pairs, gold / "repost_pairs", ev, "repost_pairs")
        pairs = spark.read.parquet(str(gold / "repost_pairs"))
        detail, per_year = repost_summary(terms, pairs)
        write(detail, gold / "repost_detail", ev, "repost_detail")
        write(per_year, gold / "repost_summary", ev, "repost_summary")
        write(kept.drop("tokens", "bigrams"), gold / "jobs_dedup", ev, "jobs_dedup")
        kept = spark.read.parquet(str(gold / "jobs_dedup"))
        per_year.show(50)

    # 3. skills: matched once on ALL adverts; the de-duplicated set is a semi-join
    with ev.step("3_skills"):
        vocab = load_vocabulary(spark, vocab_csv)
        ev.rows("vocabulary_terms", vocab.count())
        skills_all = match_skills(terms, vocab)
        ev.plan("3_skills_join", skills_all)
        write(skills_all, gold / "job_skills_with_reposts", ev, "job_skills_with_reposts")
        skills_all = spark.read.parquet(str(gold / "job_skills_with_reposts"))
        skills = skills_all.join(kept.select("job_id"), "job_id", "left_semi")
        write(skills, gold / "job_skills", ev, "job_skills")
        skills = spark.read.parquet(str(gold / "job_skills"))
        print("most frequent matches (look for false positives, extend AMBIGUOUS):")
        skills.groupBy("skill").count().orderBy(F.desc("count")).show(25, truncate=False)

    # 4. trends with window functions, without and with the reposts (question 3)
    with ev.step("4_trends"):
        trends = skill_trends(kept, skills)
        ev.plan("4_trends_windows", trends)
        write(trends, gold / "skill_trends", ev, "skill_trends")
        write(skill_trends(terms, skills_all), gold / "skill_trends_with_reposts",
              ev, "skill_trends_with_reposts")

    # 5. TF-IDF, fitted on the de-duplicated adverts (open and closed: more text, better IDF)
    with ev.step("5_tfidf"):
        model, feats = fit_tfidf(kept)
        model.write().overwrite().save(str(gold / "tfidf_model"))
        ev.size("tfidf_model", gold / "tfidf_model")
        write(feats, gold / "tfidf_features", ev, "tfidf_features")
        first = spark.read.parquet(str(gold / "tfidf_features")).first()
        print("example:", first["title"], top_terms(model, first))

    ev.data["reposts_removed"] = int(n_removed)
    ev.save()
    if args.hold:
        input(f"Spark UI at {spark.sparkContext.uiWebUrl} - take your screenshots, "
              "then press Enter to stop.")
    spark.stop()


if __name__ == "__main__":
    main()
