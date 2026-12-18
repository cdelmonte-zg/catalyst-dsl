#!/usr/bin/env python
"""§1 — construction vs collect:
- CheckRule  : exception at df.join() (construction)
- OptimizerRule: exception only at .collect() (or .explain())

Run as TWO subprocess invocations because each requires a different
spark.sql.extensions value and a fresh JVM. We use os.execv style by
spawning subprocesses.

Expected: PASS — both halves match the predicted timing.
"""
import os, sys, subprocess, textwrap, tempfile
from pathlib import Path

JAR = str(Path(__file__).resolve().parent / "probe-rules/target/probe-rules-0.1.0.jar")
PY  = sys.executable

CHILD = textwrap.dedent("""
    import os, sys, traceback
    JAR = %r
    # Not --jars: spark-submit 4.1.1 (Hadoop 3.4.2) crashes on it with Java 24+.
    os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"
    from pyspark.sql import SparkSession
    ext = sys.argv[1]
    spark = (SparkSession.builder.master("local[1]")
             .appName("antipatterns-2")
             .config("spark.sql.extensions", ext).getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    a = spark.range(3).toDF("x"); b = spark.range(3).toDF("y")
    where = "none"
    try:
        joined = a.join(b)
    except Exception as e:
        where = "construction:" + str(e).splitlines()[0]
        print(where); spark.stop(); sys.exit(0)
    try:
        joined.collect()
    except Exception as e:
        where = "collect:" + str(e).splitlines()[0]
        print(where); spark.stop(); sys.exit(0)
    print("never:no-exception"); spark.stop()
""") % JAR

with tempfile.NamedTemporaryFile("w", suffix=".py", delete=False) as f:
    f.write(CHILD); child_path = f.name

def run(ext):
    out = subprocess.check_output(
        [PY, child_path, ext], stderr=subprocess.STDOUT, text=True)
    return out.strip().splitlines()[-1]

check_where = run("dev.cdelmonte.probes.ThrowCheckExtension")
opt_where   = run("dev.cdelmonte.probes.ThrowOptimizerExtension")

print("CheckRule  ->", check_where)
print("Optimizer  ->", opt_where)

ok = (check_where.startswith("construction:")
      and opt_where.startswith("collect:"))
print("RESULT:", "PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
