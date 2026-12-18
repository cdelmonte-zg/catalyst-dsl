#!/usr/bin/env python
"""§2 — Caching a DataFrame does not skip the check rule.

We register `CountingCheckExtension`, persist a DataFrame and fill the cache.

  A) Collecting the same DataFrame again analyzes nothing: the rule does
     not run.
  B) Building the same query again creates a new DataFrame: the rule runs,
     although the plan then reads from the cache (`InMemoryRelation`).

Expected: PASS if A == 0, B >= 1 and the new plan reads from the cache.
"""
import os, sys, tempfile
from pathlib import Path

JAR = str(Path(__file__).resolve().parent / "probe-rules/target/probe-rules-0.1.0.jar")
# Not --jars: spark-submit 4.1.1 (Hadoop 3.4.2) crashes on it with Java 24+.
os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.functions import col  # noqa: E402

spark = (SparkSession.builder
         .master("local[1]")
         .appName("antipatterns-10")
         .config("spark.sql.extensions",
                 "dev.cdelmonte.probes.CountingCheckExtension")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
jvm = spark._jvm
counters = jvm.dev.cdelmonte.probes.Counters


def read(name):
    return int(jvm.System.getProperty("probes." + name, "0"))

base = spark.range(100).toDF("x")
first = base.filter(col("x") > 10)
first.persist()
first.collect()

counters.reset()
first.collect()
a = read("checkCalls")

counters.reset()
again = base.filter(col("x") > 10)
b = read("checkCalls")
cached = "InMemoryRelation" in again._jdf.queryExecution().withCachedData().toString()
again.collect()

print(f"check rule calls: same DataFrame collected again={a}, same query built again={b}")
print(f"new plan reads from the cache: {cached}")
ok = a == 0 and b >= 1 and cached
print("RESULT:", "PASS" if ok else "FAIL")
spark.stop(); sys.exit(0 if ok else 1)
