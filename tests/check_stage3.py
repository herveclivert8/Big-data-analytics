"""Check Stage 3 on the FAKE data against what tests/make_fake_bronze.py planted.

    python tests/make_fake_bronze.py && python src/silver_jobs.py --source reliefweb --data data/test \
        && python src/processing.py --data data/test && python tests/check_stage3.py

An independent check, as the marking asks: the generator knows the true reposts, the true
contact details and the true trend; the pipeline does not.
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import bda  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

DATA = ROOT / "data" / "test"


def main():
    truth = json.loads((DATA / "truth.json").read_text())
    spark = bda.spark("a2-check-stage3", memory="2g")
    ok = True

    # 1. reposts: precision and recall against the planted ones
    planted = {r["dup_id"] for r in truth["reposts"]}
    found = {r.dup_id for r in spark.read.parquet(str(DATA / "gold" / "repost_detail"))
             .select("dup_id").collect()}
    tp = len(planted & found)
    precision = tp / len(found) if found else 0.0
    recall = tp / len(planted) if planted else 1.0
    print(f"reposts planted {len(planted)}, found {len(found)}, right {tp}: "
          f"precision {precision:.3f}, recall {recall:.3f}")
    ok &= precision >= 0.95 and recall >= 0.90

    # 2. counts done two ways: silver rows = adverts generated; dedup + removed = silver
    silver = spark.read.parquet(str(DATA / "silver" / "jobs"))
    dedup = spark.read.parquet(str(DATA / "gold" / "jobs_dedup")).count()
    n = silver.count()
    print(f"adverts generated {truth['adverts']}, in silver {n}; "
          f"kept {dedup} + removed {len(found)} = {dedup + len(found)}")
    ok &= n == truth["adverts"] and dedup + len(found) == n

    # 3. no personal data in silver
    leaks = silver.filter(F.col("body").rlike(r"@example\.org|788 123 456|Jane Doe|How to apply"))
    print(f"adverts with planted contact details left in silver: {leaks.count()}")
    ok &= leaks.count() == 0

    # 4. the planted trend: Python rises, Excel stays flat
    t = (spark.read.parquet(str(DATA / "gold" / "skill_trends"))
         .filter((F.col("career_category") == "All categories") &
                 F.col("skill").isin("python", "excel"))
         .groupBy("period").pivot("skill").agg(F.first("share")).orderBy("period"))
    t.show(20)
    rows = t.collect()
    rise = rows[-1]["python"] - rows[0]["python"]
    print(f"python share: {rows[0]['python']:.2f} -> {rows[-1]['python']:.2f}")
    ok &= rise > 0.4

    # 5. careful matching: "Excel" (the tool) counts, "excel at teamwork" (the verb) does not
    silver_text = spark.read.parquet(str(DATA / "gold" / "jobs_dedup")).select("job_id", "plain_text")
    truth_excel = {r.job_id for r in silver_text.filter(F.col("plain_text").contains("Excel"))
                   .collect()}
    found_excel = {r.job_id for r in spark.read.parquet(str(DATA / "gold" / "job_skills"))
                   .filter(F.col("skill") == "excel").collect()}
    verb_only = silver_text.filter(F.col("plain_text").contains("excel at") &
                                   ~F.col("plain_text").contains("Excel")).count()
    print(f"Excel the tool: in {len(truth_excel)} adverts, found in {len(found_excel)}, "
          f"wrong {len(found_excel - truth_excel)}; adverts with only the verb: {verb_only}")
    ok &= found_excel == truth_excel and verb_only > 0

    spark.stop()
    print("ALL CHECKS PASSED" if ok else "SOME CHECKS FAILED")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
