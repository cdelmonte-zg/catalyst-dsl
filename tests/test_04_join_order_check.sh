#!/usr/bin/env bash
# Test 4: Join order demo — verifies the article's Form 1 vs Form 2 claim.
#
# Step 1: confirm join_order_demo.scala matches the article's snippet
#         (plan1 = A.join(B,"k").join(C,"k") and plan2 = A.join(C,"k").join(B,"k")).
# Step 2: execute the demo and grep the explain output for the expected
#         physical operators in each form.
#
# Expected:
#   Form 1 -> SortMergeJoin AT TOP, BroadcastHashJoin BENEATH it.
#   Form 2 -> BroadcastHashJoin AT TOP, SortMergeJoin BENEATH it.

set -u
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SCRIPT="$ROOT/examples/join_order_demo.scala"
SPARK_SHELL="${SPARK_SHELL:-$ROOT/../upstream/spark-4.1.1-bin-hadoop3/bin/spark-shell}"
OUT=/tmp/join_order_demo.out

# 1. Static check: snippet text matches article.
grep -q 'A.join(B, "k").join(C, "k")' "$SCRIPT" || {
  echo "RESULT: FAIL  (plan1 line missing in $SCRIPT)"; exit 1; }
grep -q 'A.join(C, "k").join(B, "k")' "$SCRIPT" || {
  echo "RESULT: FAIL  (plan2 line missing in $SCRIPT)"; exit 1; }
grep -q 'spark.sql.adaptive.enabled.*false' "$SCRIPT" || {
  echo "RESULT: FAIL  (AQE not disabled)"; exit 1; }
grep -q 'spark.sql.cbo.enabled.*false' "$SCRIPT" || {
  echo "RESULT: FAIL  (CBO not disabled)"; exit 1; }

# 2. Execute.
"$SPARK_SHELL" --master 'local[2]' -i "$SCRIPT" >"$OUT" 2>&1
RC=$?

awk '/Form 1:/{flag=1; next} /Form 2:/{flag=0} flag' "$OUT" >/tmp/form1.out
awk '/Form 2:/{flag=1; next} /Logical equivalence/{flag=0} flag' "$OUT" >/tmp/form2.out

f1_smj_first=$(grep -n 'SortMergeJoin' /tmp/form1.out | head -1 | cut -d: -f1)
f1_bhj_first=$(grep -n 'BroadcastHashJoin' /tmp/form1.out | head -1 | cut -d: -f1)
f2_smj_first=$(grep -n 'SortMergeJoin' /tmp/form2.out | head -1 | cut -d: -f1)
f2_bhj_first=$(grep -n 'BroadcastHashJoin' /tmp/form2.out | head -1 | cut -d: -f1)

echo "Form 1 first SortMergeJoin line:    ${f1_smj_first:-MISSING}"
echo "Form 1 first BroadcastHashJoin line: ${f1_bhj_first:-MISSING}"
echo "Form 2 first SortMergeJoin line:    ${f2_smj_first:-MISSING}"
echo "Form 2 first BroadcastHashJoin line: ${f2_bhj_first:-MISSING}"

ok=1
# Form 1: SMJ above BHJ -> SMJ line number < BHJ line number.
if [[ -z "${f1_smj_first}" || -z "${f1_bhj_first}" || ${f1_smj_first} -ge ${f1_bhj_first} ]]; then
  echo "FAIL: Form 1 expected SortMergeJoin ABOVE BroadcastHashJoin"
  ok=0
fi
# Form 2: BHJ above SMJ -> BHJ line number < SMJ line number.
if [[ -z "${f2_smj_first}" || -z "${f2_bhj_first}" || ${f2_bhj_first} -ge ${f2_smj_first} ]]; then
  echo "FAIL: Form 2 expected BroadcastHashJoin ABOVE SortMergeJoin"
  ok=0
fi

if [[ ${ok} -eq 1 && ${RC} -eq 0 ]]; then
  echo "RESULT: PASS"
  exit 0
else
  echo "RESULT: FAIL  (spark-shell rc=${RC}; full output at ${OUT})"
  exit 1
fi
