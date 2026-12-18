#!/usr/bin/env python
"""Test 3d: PlanGuardExtension — collect_list in aggregation logs warning.

Run from the repository root with:
  python \
      tests/test_03d_planguard_collect_list.py
"""
import os
import sys
from pathlib import Path

# planguard checkout: PLANGUARD_DIR, or ../planguard next to this repository.
PLANGUARD_DIR = Path(os.environ.get("PLANGUARD_DIR") or Path(__file__).resolve().parents[2] / "planguard")
JAR = str(PLANGUARD_DIR / "target/planguard-0.1.0-shaded.jar")
# Not --jars: spark-submit 4.1.1 (Hadoop 3.4.2) crashes on it with Java 24+.
os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.functions import collect_list  # noqa: E402

spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("planguard-collect-test")
    .config("spark.sql.extensions",
            "dev.cdelmonte.planguard.PlanGuardExtension")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

df = spark.createDataFrame([(1, "a"), (1, "b"), (2, "c")], ["k", "v"])
agg = df.groupBy("k").agg(collect_list("v").alias("vs"))

try:
    agg.explain()
    out = agg.collect()
    print(f"aggregation with collect_list executed, rows = {len(out)}")
    print("RESULT: PASS  (must observe stderr WARN about collect_* in aggregation)")
    spark.stop()
    sys.exit(0)
except Exception as e:
    print("RESULT: FAIL  (collect_list aggregation must not block)",
          str(e).splitlines()[0])
    spark.stop()
    sys.exit(1)
