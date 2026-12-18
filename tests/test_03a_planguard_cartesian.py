#!/usr/bin/env python
"""Test 3a: PlanGuardExtension — Inner join without condition must throw.

Run from the repository root with:
  PYSPARK_PYTHON=python \
  python \
      tests/test_03a_planguard_cartesian.py

Expected: PASS — the analyzer-time CheckRule raises an exception that
contains the string "cartesian product".
"""
import os
import sys
import traceback
from pathlib import Path

# planguard checkout: PLANGUARD_DIR, or ../planguard next to this repository.
PLANGUARD_DIR = Path(os.environ.get("PLANGUARD_DIR") or Path(__file__).resolve().parents[2] / "planguard")
JAR = str(PLANGUARD_DIR / "target/planguard-0.1.0-shaded.jar")
# Not --jars: spark-submit 4.1.1 (Hadoop 3.4.2) crashes on it with Java 24+.
os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"

from pyspark.sql import SparkSession  # noqa: E402

spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("planguard-cartesian-test")
    .config("spark.sql.extensions",
            "dev.cdelmonte.planguard.PlanGuardExtension")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

a = spark.range(5).toDF("x")
b = spark.range(5).toDF("y")

# Inner join with NO condition — must trigger the check rule.
try:
    a.join(b).explain()
    print("RESULT: FAIL  (expected SparkException with 'cartesian product')")
    spark.stop()
    sys.exit(1)
except Exception as e:
    msg = str(e)
    if "cartesian product" in msg.lower() or "without condition" in msg.lower():
        print("Caught expected exception:", msg.splitlines()[0])
        print("RESULT: PASS")
        spark.stop()
        sys.exit(0)
    print("RESULT: FAIL  (unexpected exception)")
    traceback.print_exc()
    spark.stop()
    sys.exit(1)
