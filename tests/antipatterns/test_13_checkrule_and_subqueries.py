#!/usr/bin/env python
"""§2 — A check rule is called once more for each subquery expression.

  A) With `CountingCheckExtension`: a plain query calls the rule once, a
     query with one `IN` subquery twice, with two subqueries three times.
  B) With `ThrowCheckExtension`, whose rule uses `plan.foreach`: a cartesian
     join inside a subquery is still rejected, because the rule receives the
     subquery plan in a call of its own.

Expected: PASS if A == (1, 2, 3) and B is rejected.
"""
import os, sys, time
from pathlib import Path

JAR = str(Path(__file__).resolve().parent / "probe-rules/target/probe-rules-0.1.0.jar")
# Not --jars: spark-submit 4.1.1 (Hadoop 3.4.2) crashes on it with Java 24+.
os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"

from pyspark.sql import SparkSession  # noqa: E402


def session(extension):
    return (SparkSession.builder
            .master("local[1]")
            .appName("antipatterns-13")
            .config("spark.sql.extensions", "dev.cdelmonte.probes." + extension)
            .getOrCreate())

spark = session("CountingCheckExtension")
spark.sparkContext.setLogLevel("OFF")
jvm = spark._jvm
counters = jvm.dev.cdelmonte.probes.Counters


def calls(query):
    counters.reset()
    spark.sql(query)
    return int(jvm.System.getProperty("probes.checkCalls", "0"))

a = (calls("select * from range(10) where id > 3"),
     calls("select * from range(10) where id in (select id from range(5))"),
     calls("select * from range(10) where id in (select id from range(5))"
           " and id > (select min(id) from range(4))"))
spark.stop()

spark = session("ThrowCheckExtension")
spark.sparkContext.setLogLevel("OFF")
try:
    spark.sql("select * from range(10) where id in"
              " (select a.id from range(3) a join range(3) b)")
    b = False
except Exception as e:
    b = "cartesian product detected" in str(e)

print(f"check rule calls: plain, one subquery, two subqueries = {a}")
print(f"cartesian join inside a subquery rejected: {b}")
ok = a == (1, 2, 3) and b
print("RESULT:", "PASS" if ok else "FAIL")
spark.stop(); sys.exit(0 if ok else 1)
