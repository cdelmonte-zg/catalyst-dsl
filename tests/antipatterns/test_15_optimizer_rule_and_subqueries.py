#!/usr/bin/env python
"""§2 — An optimizer rule and a cartesian join inside a subquery.

We register `SubqueryProbeExtension`: an optimizer rule that looks for inner
joins without a condition, once with `foreach` and once with
`foreachWithSubqueries`, and logs what each traversal sees on every call. The
query has a cartesian join inside a scalar subquery.

  A) The optimizer calls the rule on the subquery plan itself (root node
     `Subquery`). There `foreach` sees the join.
  B) In the calls on the outer plan `foreach` does not see the join, and
     `foreachWithSubqueries` sees it again.

Expected: PASS if A >= 1, `foreach` sees nothing in the outer calls, and
`foreachWithSubqueries` reports more detections than `foreach`.
"""
import os, sys, tempfile
from pathlib import Path

JAR = str(Path(__file__).resolve().parent / "probe-rules/target/probe-rules-0.1.0.jar")
# Not --jars: spark-submit 4.1.1 (Hadoop 3.4.2) crashes on it with Java 24+.
os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"
LOG = tempfile.NamedTemporaryFile(suffix=".log", delete=False).name
os.environ["PROBES_PROBE_LOG"] = LOG

from pyspark.sql import SparkSession  # noqa: E402

spark = (SparkSession.builder
         .master("local[1]")
         .appName("antipatterns-15")
         .config("spark.sql.extensions",
                 "dev.cdelmonte.probes.SubqueryProbeExtension")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

df = spark.sql("select id, (select count(*) from range(3) a join range(3) b) c"
               " from range(2)")
df._jdf.queryExecution().optimizedPlan()

calls = [line.split("\t") for line in Path(LOG).read_text().splitlines()]
inner = [(int(f), int(w)) for root, f, w in calls if root == "Subquery"]
outer = [(int(f), int(w)) for root, f, w in calls if root != "Subquery"]
total_foreach = sum(f for f, _ in inner + outer)
total_with = sum(w for _, w in inner + outer)

print(f"calls: {len(inner)} on the subquery plan, {len(outer)} on the outer plan")
print(f"detections: foreach={total_foreach}, foreachWithSubqueries={total_with}")
ok = (len(inner) >= 1 and all(f == 1 for f, _ in inner)
      and all(f == 0 and w == 1 for f, w in outer)
      and total_with > total_foreach)
print("RESULT:", "PASS" if ok else "FAIL")
spark.stop(); os.unlink(LOG); sys.exit(0 if ok else 1)
