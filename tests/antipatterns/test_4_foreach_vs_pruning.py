#!/usr/bin/env python
"""§4 — foreach vs transformDownWithPruning visits.

Two fresh JVMs (subprocess), same query, two extensions:
  A) ForeachInspectExtension   (visits every node)
  B) PruningInspectExtension   (only nodes whose subtree contains FILTER)

Expected: pruning_visits < foreach_visits.
"""
import os, sys, subprocess, textwrap, tempfile
from pathlib import Path

JAR = str(Path(__file__).resolve().parent / "probe-rules/target/probe-rules-0.1.0.jar")
PY  = sys.executable

CHILD = textwrap.dedent("""
    import os, sys
    JAR = %r
    # Not --jars: spark-submit 4.1.1 (Hadoop 3.4.2) crashes on it with Java 24+.
    os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col
    ext = sys.argv[1]; key = sys.argv[2]
    spark = (SparkSession.builder.master("local[1]").appName("antipatterns-4")
             .config("spark.sql.extensions", ext).getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark._jvm.dev.cdelmonte.probes.Counters.reset()

    # build a plan with one FILTER deep under several Project/Join nodes
    a = spark.range(50).toDF("x").withColumn("k", col("x") %% 3)
    b = spark.range(50).toDF("y").withColumn("k", col("y") %% 3)
    df = (a.join(b, on="k")
            .select("k","x","y")
            .filter(col("x") > 5)        # the only Filter
            .select("k","x"))
    df.collect()
    val = int(spark._jvm.System.getProperty(key, "0"))
    print(f"{key}={val}")
    spark.stop()
""") % JAR

with tempfile.NamedTemporaryFile("w", suffix=".py", delete=False) as f:
    f.write(CHILD); child = f.name

def run(ext, key):
    out = subprocess.check_output(
        [PY, child, ext, key], stderr=subprocess.STDOUT, text=True)
    for line in out.splitlines():
        if line.startswith(key + "="):
            return int(line.split("=", 1)[1])
    raise RuntimeError("no counter line in: " + out)

foreach_n = run("dev.cdelmonte.probes.ForeachInspectExtension",
                "probes.foreachVisits")
pruning_n = run("dev.cdelmonte.probes.PruningInspectExtension",
                "probes.pruningVisits")

print(f"foreach visits = {foreach_n}")
print(f"pruning visits = {pruning_n}")
ok = pruning_n < foreach_n and pruning_n > 0
print("RESULT:", "PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
