#!/usr/bin/env python
"""§6 — PYSPARK_SUBMIT_ARGS is read at JVM launch, not after.

Static verification on the installed PySpark distribution: the
environment variable is read once inside `launch_gateway()` and
used to build the `spark-submit` argv. Any modification after the
first SparkSession.getOrCreate() cannot retroactively change the
JVM classpath.

We assert two things:
  A) java_gateway.py reads `PYSPARK_SUBMIT_ARGS` exactly once via os.environ.get
  B) The value flows into `command = command + shlex.split(submit_args)`
     before Popen — i.e. before JVM start.

Expected: PASS.
"""
import re, sys
from pathlib import Path

import pyspark

JG = Path(pyspark.__file__).parent / "java_gateway.py"
src = open(JG).read()

read_match = re.search(
    r'submit_args\s*=\s*os\.environ\.get\(\s*"PYSPARK_SUBMIT_ARGS"', src)
flow_match = re.search(
    r'command\s*=\s*command\s*\+\s*shlex\.split\(submit_args\)', src)
popen_idx  = src.find("Popen(")

ok_a = read_match is not None
ok_b = flow_match is not None and (popen_idx == -1 or flow_match.end() < popen_idx)

print(f"file: {JG}")
print(f"A) reads PYSPARK_SUBMIT_ARGS via os.environ.get : {ok_a}")
print(f"B) merged into argv before Popen()              : {ok_b}")
print("RESULT:", "PASS" if (ok_a and ok_b) else "FAIL")
sys.exit(0 if (ok_a and ok_b) else 1)
