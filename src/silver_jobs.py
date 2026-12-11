"""Stage 3, step 0 - From raw ReliefWeb pages (bronze) to one clean table (silver).

As in the instructions ("From raw files to Spark"): start Spark with bda.spark(), give Spark
the bronze FOLDER (it reads every file and adds ingest_date as a column), keep one row per
advert, and write Parquet.

What happens on the way:
* one row per advert; an advert collected on several days keeps its latest copy;
* personal data is removed BEFORE anything is saved in silver: the "how to apply" fields
  are not kept (Stage 1 does not even request them), and in the advert text we cut any
  "How to apply" section and remove e-mail addresses and phone numbers;
* columns the next stages need: dates, open/closed, countries (+ East Africa flags),
  organisations, career categories, experience, and a first "data role" flag.

Usage (from the repository folder)
-----
    python src/silver_jobs.py                    # data/bronze -> data/silver/jobs
    python src/silver_jobs.py --data data/test   # the fake test data (tests/make_fake_bronze.py)
"""
import argparse
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))                    # bda.py lives in the repository folder
import bda  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql.types import ArrayType, StructType  # noqa: E402

SOURCE = "reliefweb_jobs"

# East Africa, two definitions (Stage 4 says which one it uses):
#   UN M49 "Eastern Africa" region, and the East African Community (EAC, 8 members).
EAST_AFRICA_M49 = ["BDI", "COM", "DJI", "ERI", "ETH", "KEN", "MDG", "MWI", "MUS", "MYT",
                   "MOZ", "REU", "RWA", "SYC", "SOM", "SSD", "UGA", "TZA", "ZMB", "ZWE"]
EAC = ["BDI", "COD", "KEN", "RWA", "SOM", "SSD", "TZA", "UGA"]

# A first definition of a "data role": the title, or a ReliefWeb career category.
DATA_TITLE = (r"(?i)\b(data|statistic\w*|information management|m\s?&\s?e|meal|"
              r"monitoring,? (and|&) evaluation|gis|database|analyst|analytics|"
              r"business intelligence|knowledge management|survey)\b")
DATA_CATEGORIES = ["Information Management", "Monitoring and Evaluation"]

# Personal data in the advert text (Java regular expressions, run by Spark).
HOW_TO_APPLY = r"(?is)(^|\n)\s*(#{1,6}\s*|\*\*\s*)?how to apply\b.*$"   # to the end
EMAIL = r"[\w.+-]+@[\w-]+\.[\w.-]+"
PHONE = (r"(?i)((\+|\b00)\d[\d\s().-]{7,}\d"                            # +250 788 ...
         r"|\b(tel|phone|telephone|mobile|cell|whatsapp)\b\.?:?\s*\d[\d\s().-]{6,}\d)")


# ---------------------------------------------------------------- schema helpers
def _type_at(schema, path):
    """The Spark type at 'a.b.c' (looking inside arrays), or None if it does not exist.
    Pages that never contain a field (e.g. no 'city' anywhere) must not crash the job."""
    t = schema
    for name in path.split("."):
        while isinstance(t, ArrayType):
            t = t.elementType
        if not isinstance(t, StructType) or name not in t.fieldNames():
            return None
        t = t[name].dataType
    return t


def field(df, path, cast="string"):
    return F.col(path) if _type_at(df.schema, path) is not None else F.lit(None).cast(cast)


def names(df, path):
    """List of names (e.g. country.name). Always an array, maybe empty."""
    if _type_at(df.schema, path) is None:
        return F.array().cast("array<string>")
    c = F.col(path)
    if not _in_a_list(df.schema, path):          # one object instead of a list
        c = F.array(c)
    return F.coalesce(c, F.array().cast("array<string>"))


def _in_a_list(schema, path):
    """True if a list appears anywhere on the path (then Spark already returns a list)."""
    t = schema
    for name in path.split("."):
        if isinstance(t, ArrayType):
            return True
        t = t[name].dataType
    return isinstance(t, ArrayType)


def remove_personal_data(col):
    c = F.regexp_replace(col, HOW_TO_APPLY, "")
    c = F.regexp_replace(c, EMAIL, " ")
    return F.regexp_replace(c, PHONE, " ")


# ---------------------------------------------------------------- bronze -> silver
def build_silver(spark, bronze_folder):
    raw = spark.read.json(str(bronze_folder))          # the folder, not a pattern with *
    pages = raw.select("ingest_date", "collected_at", "payload.*")
    jobs = pages.select("ingest_date", "collected_at", F.explode("data").alias("j"))

    f = "j.fields."
    df = jobs.select(
        F.col("j.id").cast("long").alias("job_id"),
        field(jobs, f + "title").alias("title"),
        remove_personal_data(field(jobs, f + "body")).alias("body"),
        F.to_timestamp(field(jobs, f + "date.created")).alias("created"),
        F.to_timestamp(field(jobs, f + "date.closing")).alias("closing"),
        F.lower(field(jobs, f + "status")).alias("status"),
        names(jobs, f + "country.name").alias("countries"),
        names(jobs, f + "country.iso3").alias("country_iso3"),
        names(jobs, f + "city.name").alias("cities"),
        names(jobs, f + "source.name").alias("organisations"),
        names(jobs, f + "source.type.name").alias("organisation_types"),
        names(jobs, f + "career_categories.name").alias("career_categories"),
        names(jobs, f + "experience.name").alias("experience_list"),
        names(jobs, f + "type.name").alias("job_types"),
        names(jobs, f + "theme.name").alias("themes"),
        names(jobs, f + "language.name").alias("advert_languages"),
        field(jobs, f + "url").alias("url"),
        F.to_timestamp("collected_at").alias("collected_at"),
        F.col("ingest_date").cast("string").alias("ingest_date"),
    )

    # one row per advert: the latest copy we collected
    latest = Window.partitionBy("job_id").orderBy(F.desc("collected_at"))
    df = df.withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1").drop("_rn")

    iso = F.col("country_iso3")
    return (df
            .withColumn("posted_year", F.year("created"))
            .withColumn("experience", F.col("experience_list")[0]).drop("experience_list")
            # open on the day we collected it: ReliefWeb says "published" and the closing
            # date (if any) is not passed
            .withColumn("is_open", (F.col("status") == "published") &
                        (F.col("closing").isNull() |
                         (F.to_date("closing") >= F.to_date("collected_at"))))
            .withColumn("east_africa", F.arrays_overlap(iso, F.array(*map(F.lit, EAST_AFRICA_M49))))
            .withColumn("eac", F.arrays_overlap(iso, F.array(*map(F.lit, EAC))))
            .withColumn("is_data_role",
                        F.coalesce(F.col("title"), F.lit("")).rlike(DATA_TITLE) |
                        F.arrays_overlap("career_categories",
                                         F.array(*map(F.lit, DATA_CATEGORIES)))))


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--data", default="data", help="data folder (default: data)")
    ap.add_argument("--memory", default="4g")
    args = ap.parse_args()
    data = ROOT / args.data
    bronze = data / "bronze" / f"source={SOURCE}"
    out = data / "silver" / "jobs"
    if not bronze.exists():
        raise SystemExit(f"No bronze data in {bronze}: run Stage 1 first.")

    spark = bda.spark("a2-humanitarian-silver", memory=args.memory)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    t0 = time.perf_counter()
    silver = build_silver(spark, bronze)
    silver.write.mode("overwrite").partitionBy("posted_year").parquet(str(out))
    seconds = time.perf_counter() - t0

    s = spark.read.parquet(str(out))
    n = s.count()
    print(f"silver: {n} adverts written to {out} in {seconds:.1f} s")
    s.groupBy("posted_year").agg(F.count("*").alias("adverts"),
                                 F.sum(F.col("is_open").cast("int")).alias("open"),
                                 F.sum(F.col("east_africa").cast("int")).alias("east_africa"),
                                 F.sum(F.col("is_data_role").cast("int")).alias("data_roles")
                                 ).orderBy("posted_year").show(50)
    left = s.filter(F.col("body").rlike(EMAIL)).count()
    print(f"adverts with an e-mail address left in the text: {left} (should be 0)")
    spark.stop()


if __name__ == "__main__":
    main()
