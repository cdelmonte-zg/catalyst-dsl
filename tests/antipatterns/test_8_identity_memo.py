#!/usr/bin/env python
"""§3 — The identity of a plan does not identify a query.

We register `IdentityMemoExtension`: an optimizer rule that remembers the
last plan it received and compares the next one with `eq`. If identity were
a reliable key, one query would give exactly one miss.

We measure two queries:
  A) a join with filters: every call receives a new object.
  B) an aggregation with a sort: some calls receive the same object again.

Expected: PASS if A gives 2 or more misses and B gives at least one hit and
one miss. The rule therefore sees neither "always the same plan" nor "always
a new plan".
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
         .appName("antipatterns-8")
         .config("spark.sql.extensions",
                 "dev.cdelmonte.probes.IdentityMemoExtension")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
jvm = spark._jvm
counters = jvm.dev.cdelmonte.probes.Counters


def read(name):
    return int(jvm.System.getProperty("probes." + name, "0"))

left  = spark.range(100).toDF("x").withColumn("k", col("x") % 7)
right = spark.range(100).toDF("y").withColumn("k", col("y") % 5)
df = (left.alias("l").join(right.alias("r"), on="k")
          .filter(col("x") > 10)
          .filter(col("y") < 90)
          .select("k", "x", "y"))

base = spark.range(100).toDF("x")
agg = (base.groupBy("x").count()
           .join(base.filter(col("x") > 2).groupBy("x").count(), "x")
           .filter(col("x") > 3)
           .orderBy("x"))


def measure(frame):
    counters.reset()
    jvm.dev.cdelmonte.probes.IdentityMemoRule.reset()
    frame.collect()
    return read("memoHits"), read("memoMisses")


hits_a, misses_a = measure(df)
hits_b, misses_b = measure(agg)

print(f"A) join with filters:      {misses_a} misses, {hits_a} hits")
print(f"B) aggregation with sort:  {misses_b} misses, {hits_b} hits")
ok = misses_a >= 2 and hits_b >= 1 and misses_b >= 1
print("RESULT:", "PASS" if ok else "FAIL")
spark.stop(); sys.exit(0 if ok else 1)
