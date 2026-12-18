#!/usr/bin/env python
"""Test 3c: PlanGuardExtension — Python UDF inside Filter logs warning.

Run from the repository root with:
  python \
      tests/test_03c_planguard_python_udf.py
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
from pyspark.sql.functions import udf  # noqa: E402
from pyspark.sql.types import BooleanType  # noqa: E402

spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("planguard-pyudf-test")
    .config("spark.sql.extensions",
            "dev.cdelmonte.planguard.PlanGuardExtension")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

is_even = udf(lambda x: x % 2 == 0, BooleanType())

df = spark.range(10).toDF("x")
filtered = df.filter(is_even("x"))

try:
    filtered.explain()
    cnt = filtered.count()
    print(f"filter with python udf executed, count = {cnt}")
    print("RESULT: PASS  (must observe stderr WARN about Python UDF in filter)")
    spark.stop()
    sys.exit(0)
except Exception as e:
    print("RESULT: FAIL  (Python UDF filter must not block)", str(e).splitlines()[0])
    spark.stop()
    sys.exit(1)
