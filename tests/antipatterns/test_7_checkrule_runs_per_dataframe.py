#!/usr/bin/env python
"""§2 — A check rule runs again for each new DataFrame.

We register `CountingCheckExtension` (a check rule that only counts its
calls) and measure three steps on an existing DataFrame:
  A) `filter` creates a new DataFrame: the rule runs.
  B) `select` on the result creates another one: the rule runs again.
  C) `explain` creates no DataFrame: the rule does not run.

Expected: PASS if A >= 1, B >= 1 and C == 0.
"""
import os, sys
from pathlib import Path

JAR = str(Path(__file__).resolve().parent / "probe-rules/target/probe-rules-0.1.0.jar")
# Not --jars: spark-submit 4.1.1 (Hadoop 3.4.2) crashes on it with Java 24+.
os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.functions import col  # noqa: E402

spark = (SparkSession.builder
         .master("local[1]")
         .appName("antipatterns-7")
         .config("spark.sql.extensions",
                 "dev.cdelmonte.probes.CountingCheckExtension")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
jvm = spark._jvm
counters = jvm.dev.cdelmonte.probes.Counters


def read(name):
    return int(jvm.System.getProperty("probes." + name, "0"))

base = spark.range(100).toDF("x")

counters.reset()
filtered = base.filter(col("x") > 10)
a = read("checkCalls")

counters.reset()
selected = filtered.select("x")
b = read("checkCalls")

counters.reset()
selected.explain()
c = read("checkCalls")

print(f"check rule calls: filter={a}, select={b}, explain={c}")
ok = a >= 1 and b >= 1 and c == 0
print("RESULT:", "PASS" if ok else "FAIL")
spark.stop(); sys.exit(0 if ok else 1)
