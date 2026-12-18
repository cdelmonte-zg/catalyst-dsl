#!/usr/bin/env python
"""Test 5: PYSPARK_SUBMIT_ARGS bootstrap pattern from the article.

Verifies that setting PYSPARK_SUBMIT_ARGS *before* importing pyspark adds
the JAR to the JVM classpath of the SparkSession. We probe this by:
  (a) successfully resolving a class from the JAR via Java reflection, and
  (b) registering its class as spark.sql.extensions and checking it loaded.

Run from the repository root with:
  python \
      tests/test_05_pyspark_submit_args.py
"""
import os
import sys
from pathlib import Path

# planguard checkout: PLANGUARD_DIR, or ../planguard next to this repository.
PLANGUARD_DIR = Path(os.environ.get("PLANGUARD_DIR") or Path(__file__).resolve().parents[2] / "planguard")
JAR = str(PLANGUARD_DIR / "target/planguard-0.1.0-shaded.jar")
EXT = "dev.cdelmonte.planguard.PlanGuardExtension"

# The article snippet passes --jars. This test uses --driver-class-path because
# spark-submit 4.1.1 (Hadoop 3.4.2) crashes on --jars with Java 24+ (Subject.getSubject),
# and because --jars does not make the class visible to the plain Class.forName below.
os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {JAR} pyspark-shell"

from pyspark.sql import SparkSession  # noqa: E402  (must come after env)

spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("submit-args-bootstrap")
    .config("spark.sql.extensions", EXT)
    .getOrCreate()
)

jvm = spark._jvm
ok = True
try:
    cls = jvm.java.lang.Class.forName(EXT)
    print(f"Loaded class via JVM: {cls.getName()}")
except Exception as e:
    ok = False
    print("FAIL: class not on JVM classpath:", e)

# Sanity: cartesian must be intercepted -> proves extension is wired.
try:
    spark.range(2).toDF("a").join(spark.range(2).toDF("b")).explain()
    ok = False
    print("FAIL: cartesian was not intercepted -> extension not registered")
except Exception as e:
    if "cartesian" in str(e).lower() or "without condition" in str(e).lower():
        print("Cartesian correctly intercepted by PlanGuard.")
    else:
        ok = False
        print("FAIL: unexpected exception:", e)

print("RESULT:", "PASS" if ok else "FAIL")
spark.stop()
sys.exit(0 if ok else 1)
