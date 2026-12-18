// Test 1: EliminateSubqueryAliases — verifies that the rule removes
// SubqueryAlias nodes from a logical plan.
//
// Run from the repository root with:
//   ../upstream/spark-4.1.1-bin-hadoop3/bin/spark-shell \
//       --master local[1] \
//       -i tests/test_01_eliminate_subquery_aliases.scala
//
// Expected: PASS — "SubqueryAlias" appears in the analyzed plan and is
// absent after applying EliminateSubqueryAliases.

import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.plans.logical.SubqueryAlias

val df = spark.range(5).toDF("x").as("t")
val analyzed = df.queryExecution.analyzed

val hasAliasBefore = analyzed.exists(_.isInstanceOf[SubqueryAlias])
val rewritten = EliminateSubqueryAliases(analyzed)
val hasAliasAfter = rewritten.exists(_.isInstanceOf[SubqueryAlias])

println("=" * 60)
println(s"Analyzed plan contains SubqueryAlias: $hasAliasBefore")
println("--- analyzed ---")
println(analyzed)
println("--- after EliminateSubqueryAliases ---")
println(rewritten)
println(s"After rule contains SubqueryAlias: $hasAliasAfter")
println("=" * 60)

if (hasAliasBefore && !hasAliasAfter) {
  println("RESULT: PASS")
} else {
  println(s"RESULT: FAIL  (before=$hasAliasBefore, after=$hasAliasAfter)")
}

System.exit(0)
