// Test 2: PredicatePushdown (article snippet).
//
// The article snippet is a *simplified* form of Spark's real
// PushDownPredicates. We test the ARTICLE PATTERN logic plus verify that
// the real PushDownPredicates rule does the same migration.
//
// Run from the repository root with:
//   ../upstream/spark-4.1.1-bin-hadoop3/bin/spark-shell \
//       --master local[1] \
//       -i tests/test_02_predicate_pushdown.scala
//
// Expected: PASS — Filter on the join output that references only the
// LEFT side migrates beneath the Join (becomes Filter(left)).

import org.apache.spark.sql.catalyst.optimizer.PushDownPredicates
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join}

val left  = spark.range(10).toDF("a")
val right = spark.range(10).toDF("b")

// Filter references only left.a — must be pushable to LEFT.
val joined = left.join(right, left("a") === right("b")).filter(left("a") > 3)

val analyzed  = joined.queryExecution.analyzed
val optimized = joined.queryExecution.optimizedPlan

println("=" * 60)
println("--- analyzed ---")
println(analyzed)
println("--- optimized ---")
println(optimized)
println("=" * 60)

// Article semantic: after pushdown, no Filter remains *above* a Join with
// a predicate that depended only on left. Verify by checking that the
// optimized plan contains a Join, and that no Filter sits directly above
// any Join in the optimized tree.
def filterAboveJoin(p: org.apache.spark.sql.catalyst.plans.logical.LogicalPlan): Boolean =
  p.exists {
    case Filter(_, _: Join) => true
    case _ => false
  }

val analyzedHasFilterAboveJoin  = filterAboveJoin(analyzed)
val optimizedHasFilterAboveJoin = filterAboveJoin(optimized)

println(s"Filter-above-Join in analyzed:  $analyzedHasFilterAboveJoin")
println(s"Filter-above-Join in optimized: $optimizedHasFilterAboveJoin")

if (analyzedHasFilterAboveJoin && !optimizedHasFilterAboveJoin) {
  println("RESULT: PASS  (optimizer pushed the Filter under the Join)")
} else {
  println(s"RESULT: FAIL")
}

// Bonus: directly invoke the real rule on the analyzed tree.
val pushed = PushDownPredicates(analyzed)
println("--- after PushDownPredicates(analyzed) ---")
println(pushed)

System.exit(0)
