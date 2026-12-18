#!/usr/bin/env python
"""§5 — spark.sql.optimizer.maxIterations default is 100.

Two checks:
  1) STATIC: SQLConf.scala defines the default literally as 100.
  2) DYNAMIC: a fresh SparkSession reports the config value as "100".

Expected: PASS only if both agree.
"""
import os, re, sys
from pathlib import Path

# Spark source tree: SPARK_SRC, or ../upstream/spark next to this repository.
SPARK_SRC = Path(os.environ.get("SPARK_SRC") or Path(__file__).resolve().parents[3] / "upstream" / "spark")
SQLCONF = SPARK_SRC / "sql/catalyst/src/main/scala/org/apache/spark/sql/internal/SQLConf.scala"
with open(SQLCONF) as f:
    text = f.read()
m = re.search(
    r'OPTIMIZER_MAX_ITERATIONS\s*=\s*buildConf\("spark\.sql\.optimizer\.maxIterations"\)'
    r'.*?createWithDefault\((\d+)\)', text, re.DOTALL)
static_val = int(m.group(1)) if m else None
print(f"STATIC SQLConf default      = {static_val}")

from pyspark.sql import SparkSession  # noqa: E402
spark = SparkSession.builder.master("local[1]").appName("antipatterns-5").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
dynamic_val = int(spark.conf.get("spark.sql.optimizer.maxIterations"))
print(f"DYNAMIC spark.conf.get(...) = {dynamic_val}")
spark.stop()

ok = static_val == 100 == dynamic_val
print("RESULT:", "PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
