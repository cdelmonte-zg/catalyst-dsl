#!/usr/bin/env python
"""§2 — What a QueryExecutionListener sees of a rejected query.

We register `ThrowCheckExtension` (a check rule that throws a
`SparkException` on a cartesian join) and `CountingListener`.

  A) A query that the check rule rejects reaches neither callback.
  B) A query that fails analysis with an `AnalysisException` reaches
     `onFailure`.
  C) A query that completes reaches `onSuccess`.

Expected: PASS if A == (0, 0), B == (0, 1) and C == (1, 0).
"""
import os, sys, time
from pathlib import Path

JAR = str(Path(__file__).resolve().parent / "probe-rules/target/probe-rules-0.1.0.jar")
# Not --jars: spark-submit 4.1.1 (Hadoop 3.4.2) crashes on it with Java 24+.
os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"

from pyspark.sql import SparkSession  # noqa: E402

spark = (SparkSession.builder
         .master("local[1]")
         .appName("antipatterns-12")
         .config("spark.sql.extensions",
                 "dev.cdelmonte.probes.ThrowCheckExtension")
         .config("spark.sql.queryExecutionListeners",
                 "dev.cdelmonte.probes.CountingListener")
         .getOrCreate())
spark.sparkContext.setLogLevel("OFF")
jvm = spark._jvm
counters = jvm.dev.cdelmonte.probes.Counters


def calls(action):
    counters.reset()
    try:
        action()
    except Exception:
        pass
    time.sleep(2)  # listeners are called from another thread
    return (int(jvm.System.getProperty("probes.listenerSuccess", "0")),
            int(jvm.System.getProperty("probes.listenerFailure", "0")))

a = calls(lambda: spark.range(3).join(spark.range(3)))
b = calls(lambda: spark.range(3).select("no_such_column"))
c = calls(lambda: spark.range(3).collect())

print(f"(onSuccess, onFailure): rejected by check rule={a}, AnalysisException={b}, completed={c}")
ok = a == (0, 0) and b == (0, 1) and c == (1, 0)
print("RESULT:", "PASS" if ok else "FAIL")
spark.stop(); sys.exit(0 if ok else 1)
