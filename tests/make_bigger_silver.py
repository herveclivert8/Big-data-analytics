"""Make a silver table N times larger, to measure how src/processing.py behaves with more data.

    python tests/make_bigger_silver.py 10                  # -> data/scale_x10/
    python src/processing.py --data data/scale_x10

SIMULATED data, only for timings: each extra copy keeps the real adverts but replaces about 30% of
the different words by words of its own. So a copy is not a repost of the original, while the
reposts inside each copy stay: the work per advert is close to the real one.
"""
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import bda  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402


def main():
    n = int(sys.argv[1])
    out = ROOT / "data" / f"scale_x{n}"
    spark = bda.spark("a2-bigger-silver", memory="4g")
    jobs = spark.read.parquet(str(ROOT / "data" / "silver" / "jobs"))
    copies = jobs.crossJoin(spark.range(n).withColumnRenamed("id", "copy"))
    changed = F.expr("""array_join(transform(split(body, ' '), w ->
        if(copy > 0 and pmod(hash(lower(w), copy), 10) < 3, concat('w', copy, 'x', abs(hash(lower(w)))), w)), ' ')""")
    bigger = (copies.withColumn("body", changed).withColumn("job_id", F.col("job_id") + F.col("copy")).drop("copy"))
    bigger.repartition(16).write.mode("overwrite").parquet(str(out / "silver" / "jobs"))
    written = spark.read.parquet(str(out / "silver" / "jobs"))
    assert written.select("job_id").distinct().count() == written.count() == n * jobs.count()
    (out / "vocab").mkdir(parents=True, exist_ok=True)
    shutil.copy(ROOT / "data" / "vocab" / "skills.csv", out / "vocab" / "skills.csv")
    print(f"{written.count():,} adverts in {out}")
    spark.stop()


if __name__ == "__main__":
    main()
