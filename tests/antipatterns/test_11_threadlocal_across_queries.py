#!/usr/bin/env python
"""§3 — A ThreadLocal value survives from one query to the next.

We register `ThreadLocalProbeExtension`: an optimizer rule that counts its
calls in a `ThreadLocal` and logs the thread and the value it found. We run
two different queries one after the other.

Expected: PASS if the second query runs on the same thread as the first and
its first call finds the value that the first query left.
"""
import os, sys, tempfile
from pathlib import Path

JAR = str(Path(__file__).resolve().parent / "probe-rules/target/probe-rules-0.1.0.jar")
# Not --jars: spark-submit 4.1.1 (Hadoop 3.4.2) crashes on it with Java 24+.
os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"

LOG = tempfile.NamedTemporaryFile(suffix=".log", delete=False).name
os.environ["PROBES_THREAD_LOG"] = LOG

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.functions import col  # noqa: E402

spark = (SparkSession.builder
         .master("local[1]")
         .appName("antipatterns-11")
         .config("spark.sql.extensions",
                 "dev.cdelmonte.probes.ThreadLocalProbeExtension")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def calls():
    return [line.split("\t") for line in Path(LOG).read_text().splitlines()]

base = spark.range(100).toDF("x")
base.filter(col("x") > 10).collect()
first = calls()
base.groupBy((col("x") % 7).alias("k")).count().collect()
second = calls()[len(first):]

threads_1 = {(name, tid) for name, tid, _ in first}
threads_2 = {(name, tid) for name, tid, _ in second}
found = int(second[0][2])
print(f"query 1: {len(first)} calls on {sorted(threads_1)}")
print(f"query 2: {len(second)} calls on {sorted(threads_2)}, first call found {found}")
ok = threads_1 == threads_2 and len(threads_1) == 1 and found == len(first)
print("RESULT:", "PASS" if ok else "FAIL")
spark.stop(); os.unlink(LOG); sys.exit(0 if ok else 1)
