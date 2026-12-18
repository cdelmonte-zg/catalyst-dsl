#!/usr/bin/env python
"""§3 — AQE does not run rules added with injectOptimizerRule.

We register `AqeCountingExtension`: one rule added with
`injectOptimizerRule` and one added with `injectRuntimeOptimizerRule`. Both
only count their calls. The query has two shuffles, so AQE re-optimizes it
during the execution.

  A) Building the optimized plan runs the normal rule.
  B) The execution that follows does not run it again.
  C) The execution runs the runtime rule.

Expected: PASS if A >= 1, B == 0 and C >= 1.
"""
import os, sys
from pathlib import Path

JAR = str(Path(__file__).resolve().parent / "probe-rules/target/probe-rules-0.1.0.jar")
# Not --jars: spark-submit 4.1.1 (Hadoop 3.4.2) crashes on it with Java 24+.
os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.functions import col  # noqa: E402

spark = (SparkSession.builder
         .master("local[2]")
         .appName("antipatterns-9")
         .config("spark.sql.extensions",
                 "dev.cdelmonte.probes.AqeCountingExtension")
         .config("spark.sql.adaptive.enabled", "true")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
jvm = spark._jvm
counters = jvm.dev.cdelmonte.probes.Counters


def read(name):
    return int(jvm.System.getProperty("probes." + name, "0"))

base = spark.range(1000).toDF("x").withColumn("k", col("x") % 7)
df = (base.groupBy("k").count()
          .join(base.groupBy("k").count().withColumnRenamed("count", "n"), "k")
          .orderBy("k"))

counters.reset()
df._jdf.queryExecution().optimizedPlan()
a = read("optimizerNoOpCalls")

counters.reset()
df.collect()
b, c = read("optimizerNoOpCalls"), read("runtimeCalls")

print(f"normal rule: {a} calls for the optimized plan, {b} during the execution")
print(f"runtime rule: {c} calls during the execution")
ok = a >= 1 and b == 0 and c >= 1
print("RESULT:", "PASS" if ok else "FAIL")
spark.stop(); sys.exit(0 if ok else 1)
