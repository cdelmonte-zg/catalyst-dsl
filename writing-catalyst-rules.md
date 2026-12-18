# Writing Catalyst rules

Catalyst represents a query as a tree and changes it with rules. A rule is a
function that takes a `LogicalPlan` and returns a `LogicalPlan`. Spark groups
rules into batches. A `Once` batch runs its rules one time. A `FixedPoint` batch
repeats them until the plan stops changing.

An extension adds its own rules through `SparkSessionExtensions`, and the setting
`spark.sql.extensions` activates it.

The notes below were checked with Spark 4.1.1.

## 1. Reject a query in a check rule

| Goal | Where to put the code |
|---|---|
| Reject a query | `injectCheckRule` |
| Rewrite a plan | `injectOptimizerRule` |
| Record metrics for each query | `QueryExecutionListener` |

If an optimizer rule throws an exception, `explain()` fails too, so the user
cannot look at the plan that caused the problem.

A check rule runs at the end of the analysis. The exception is raised when the
DataFrame is created, for example by `left.join(right)`, and not later by
`collect()`. A test must therefore catch it around the creation of the DataFrame.

## 2. Expect a rule to run more than once

A `FixedPoint` batch calls every rule again after any rule in the batch has
changed the plan. A log message or a counter inside an optimizer rule is
therefore repeated for the same query.

A check rule does not run in a `FixedPoint` batch, but it runs again for each new
DataFrame. For example, `df.filter(...).select(...)` runs it twice.

To record something once for each executed query, use a `QueryExecutionListener`.
It does not see queries that were rejected during the analysis.

## 3. Do not keep mutable state in a rule

A rule defined as a Scala `object` is shared by all sessions in the JVM, and
several queries can use it at the same time. A `var` in the rule is then shared
without protection.

Do not use the identity of a plan to recognise a plan that was already seen.
When a rule changes a plan, the result is a new object with a new identity.

Adaptive query execution (AQE) optimizes the plan again while the query runs.
It does not run the rules added with `injectOptimizerRule`. It runs the rules
added with `injectRuntimeOptimizerRule`, and it can run them several times.

## 4. Skip the parts of the tree that do not matter

`plan.foreach` visits every node. `transformDownWithPruning` with
`containsAnyPattern(...)` skips each subtree that does not contain the requested
node types. This reduces the cost of a rule, but not the number of times it runs.

`TreePattern` is an internal API, so check it again when you change the Spark
version.

## 5. Make sure the rule stops changing the plan

Applying a rule to its own output should leave the plan unchanged. This rule
breaks that condition, because it adds a new condition every time:

```scala
case Filter(c, child) => Filter(And(c, Literal(true)), child)
```

By default Spark stops an optimizer batch after 100 iterations
(`spark.sql.optimizer.maxIterations`) and only logs a warning. To test a rule,
apply it twice and check that `once.fastEquals(twice)` is true.

## 6. Add the JAR before the JVM starts

Spark loads the extension class when it creates the session, so the JAR must
already be on the classpath of the driver. Pass it to `spark-submit`:

```bash
spark-submit --jars /path/to/extension.jar \
  --conf spark.sql.extensions=com.example.MyExtension your_script.py
```

In a Python script that starts Spark itself, set `PYSPARK_SUBMIT_ARGS` to
`--jars /path/to/extension.jar pyspark-shell` before the first session is created.
In a notebook where Spark is already running, change the configuration of the
cluster instead.

With Java 25, `--jars` makes `spark-submit` fail with the error
`getSubject is not supported`. Use Java 17, or use `--driver-class-path` for a
local test. That option does not send the JAR to the executors.
