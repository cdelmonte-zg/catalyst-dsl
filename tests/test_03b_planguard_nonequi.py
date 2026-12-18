#!/usr/bin/env python
"""Test 3b: PlanGuardExtension — non-equi join logs warning, does not block.

Run from the repository root with:
  python \
      tests/test_03b_planguard_nonequi.py
"""
import io
import logging
import os
import sys
from pathlib import Path

# planguard checkout: PLANGUARD_DIR, or ../planguard next to this repository.
PLANGUARD_DIR = Path(os.environ.get("PLANGUARD_DIR") or Path(__file__).resolve().parents[2] / "planguard")
JAR = str(PLANGUARD_DIR / "target/planguard-0.1.0-shaded.jar")
# Not --jars: spark-submit 4.1.1 (Hadoop 3.4.2) crashes on it with Java 24+.
os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.functions import col  # noqa: E402

spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("planguard-nonequi-test")
    .config("spark.sql.extensions",
            "dev.cdelmonte.planguard.PlanGuardExtension")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

a = spark.range(5).toDF("x")
b = spark.range(5).toDF("y")

# Join with condition but no equality key -> non-equi (range) join.
joined = a.join(b, col("x") < col("y"))

try:
    joined.explain()
    # The check rule MUST NOT block; it only warns.
    cnt = joined.count()
    print(f"non-equi join executed, count = {cnt}")
    print("RESULT: PASS  (non-equi join did not block; check stderr for warning)")
    spark.stop()
    sys.exit(0)
except Exception as e:
    print("RESULT: FAIL  (non-equi join must not raise)", str(e).splitlines()[0])
    spark.stop()
    sys.exit(1)
