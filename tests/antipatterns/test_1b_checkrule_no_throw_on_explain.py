#!/usr/bin/env python
"""§1 — CheckRule does NOT fire on explain() (it fires at construction).

Counter-claim: with injectCheckRule the throw happens at DataFrame
*construction* (df.join → Dataset.ofRows → checkAnalysis), so by
the time we get a `joined` value, explain is irrelevant.

We measure two things:
  A) `a.join(b)` already raises (construction-time fail-fast).
  B) explain on a SAFE plan does not raise.

Expected: PASS.
"""
import os, sys, traceback
from pathlib import Path

JAR = str(Path(__file__).resolve().parent / "probe-rules/target/probe-rules-0.1.0.jar")
# Not --jars: spark-submit 4.1.1 (Hadoop 3.4.2) crashes on it with Java 24+.
os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"

from pyspark.sql import SparkSession  # noqa: E402

spark = (SparkSession.builder
         .master("local[1]")
         .appName("antipatterns-1b")
         .config("spark.sql.extensions",
                 "dev.cdelmonte.probes.ThrowCheckExtension")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

a = spark.range(3).toDF("x")
b = spark.range(3).toDF("y")

# A) construction-time failure
construction_threw = False
try:
    joined = a.join(b)
    print("STEP A: FAIL  (construction did not raise)")
except Exception as e:
    msg = str(e)
    if "BlockCartesian(check)" in msg or "cartesian product" in msg.lower():
        construction_threw = True
        print("STEP A: PASS — construction raised:", msg.splitlines()[0])

# B) explain on a safe plan must not raise
safe = a.join(b, a["x"] == b["y"])
try:
    safe.explain()
    print("STEP B: PASS — explain on equi-join did not raise")
except Exception as e:
    print("STEP B: FAIL  unexpected:", e)
    traceback.print_exc()
    spark.stop(); sys.exit(1)

spark.stop()
sys.exit(0 if construction_threw else 1)
