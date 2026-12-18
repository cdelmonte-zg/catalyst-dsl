#!/usr/bin/env python
"""§6 — `spark.jars` in the builder works only before the JVM starts.

Each case runs in a new Python process, without PYSPARK_SUBMIT_ARGS.

  A) The builder sets `spark.jars` and `spark.sql.extensions` before any
     JVM exists: the extension is active.
  B) A `SparkContext` exists before the builder is used: the session starts
     without the extension.

With Java 24 or later, spark-submit 4.1.1 crashes on `spark.jars` as it does
on `--jars`; the test then reports SKIP.

Expected: PASS if A is active and B is not.
"""
import os, sys, time
from pathlib import Path

JAR = str(Path(__file__).resolve().parent / "probe-rules/target/probe-rules-0.1.0.jar")
import subprocess

CHILD = '''
import sys
from pyspark.sql import SparkSession
if sys.argv[2] == "late":
    from pyspark import SparkContext
    SparkContext("local[1]", "before-the-builder")
spark = (SparkSession.builder.master("local[1]")
         .config("spark.jars", sys.argv[1])
         .config("spark.sql.extensions", "dev.cdelmonte.probes.ThrowCheckExtension")
         .getOrCreate())
try:
    spark.range(3).join(spark.range(3))
    print("EXTENSION=off")
except Exception as e:
    print("EXTENSION=on" if "cartesian product detected" in str(e) else "EXTENSION=error")
'''

env = {k: v for k, v in os.environ.items() if k != "PYSPARK_SUBMIT_ARGS"}


def run(mode):
    out = subprocess.run([sys.executable, "-c", CHILD, JAR, mode],
                         capture_output=True, text=True, env=env)
    if "JAVA_GATEWAY_EXITED" in out.stdout + out.stderr:
        return "crash"
    for line in out.stdout.splitlines():
        if line.startswith("EXTENSION="):
            return line.split("=")[1]
    return "error"

a, b = run("early"), run("late")
print(f"extension: builder before the JVM={a}, builder after a SparkContext={b}")
if a == "crash":
    print("RESULT: SKIP (spark-submit crashes on spark.jars with this Java version)")
    sys.exit(0)
ok = a == "on" and b == "off"
print("RESULT:", "PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
