#!/usr/bin/env python
"""§2 — FixedPoint multiplication:
A no-op optimizer rule has its `apply` invoked N>1 times per query,
where N is the iterations of the FixedPoint batch it lives in.

We register `NoOpCountingExtension` (an optimizer rule that just
bumps an AtomicInteger and returns the plan unchanged) and run a
non-trivial query that triggers several optimizer batch iterations
(filter+project+join → predicate pushdown, column pruning, etc.).

Expected: PASS if calls > 1 (typical 2-5). Counter exposed via
java system property `probes.optimizerNoOpCalls`.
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
         .appName("antipatterns-3")
         .config("spark.sql.extensions",
                 "dev.cdelmonte.probes.NoOpCountingExtension")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# Reset the counter via JVM system property
jvm = spark._jvm
jvm.dev.cdelmonte.probes.Counters.reset()

left  = spark.range(100).toDF("x").withColumn("k", col("x") % 7)
right = spark.range(100).toDF("y").withColumn("k", col("y") % 5)
df = (left.alias("l").join(right.alias("r"), on="k")
          .filter(col("x") > 10)
          .filter(col("y") < 90)
          .select("k", "x", "y"))

df.collect()
calls = int(jvm.System.getProperty("probes.optimizerNoOpCalls", "0"))

print(f"NoOp optimizer rule was invoked {calls} times for one query")
ok = calls >= 2
print("RESULT:", "PASS" if ok else "FAIL", f"(expected >=2, got {calls})")
spark.stop(); sys.exit(0 if ok else 1)
