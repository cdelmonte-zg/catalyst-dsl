#!/usr/bin/env python
"""§1 — OptimizerRule throw fires on explain().

Empirical claim: registering BlockCartesian as `injectOptimizerRule`
makes `df.explain()` already raise — because explain triggers
QueryExecution.optimizedPlan.

Expected: PASS — exception with 'BlockCartesian(optimizer)' raised
from `joined.explain()`.
"""
import os, sys, traceback
from pathlib import Path

JAR = str(Path(__file__).resolve().parent / "probe-rules/target/probe-rules-0.1.0.jar")
# Not --jars: spark-submit 4.1.1 (Hadoop 3.4.2) crashes on it with Java 24+.
os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"

from pyspark.sql import SparkSession  # noqa: E402

spark = (SparkSession.builder
         .master("local[1]")
         .appName("antipatterns-1a")
         .config("spark.sql.extensions",
                 "dev.cdelmonte.probes.ThrowOptimizerExtension")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

a = spark.range(3).toDF("x")
b = spark.range(3).toDF("y")
joined = a.join(b)   # NO exception expected here (optimizer is lazy)
print("STEP1: join construction did NOT throw (good for optimizer rule)")

try:
    joined.explain()
    print("RESULT: FAIL  (explain did not raise)")
    spark.stop(); sys.exit(1)
except Exception as e:
    msg = str(e)
    if "BlockCartesian(optimizer)" in msg or "cartesian product" in msg.lower():
        print("STEP2: explain() raised as expected:", msg.splitlines()[0])
        print("RESULT: PASS")
        spark.stop(); sys.exit(0)
    print("RESULT: FAIL  (unexpected exception)")
    traceback.print_exc()
    spark.stop(); sys.exit(1)
