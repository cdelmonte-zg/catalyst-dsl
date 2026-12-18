# catalyst-dsl

Notes, an example and tests about extending Catalyst, the query optimizer of
Apache Spark. Everything here is checked against Spark 4.1.1.

- [`writing-catalyst-rules.md`](writing-catalyst-rules.md): what to know before
  you write a rule.
- `examples/`: a demo that shows how the order of joins changes the physical plan.
- `tests/`: tests for the basic rules, the join demo and the PlanGuard extension.
- `tests/antipatterns/`: tests for the notes. The section numbers in these tests refer
  to `writing-catalyst-rules.md`. `probe-rules/` is a small Scala project
  with the rules that these tests load into Spark.

The full articles are published on cdelmonte.dev:
[The Hidden DSL in Catalyst](https://cdelmonte.dev/deep-dives/the-hidden-dsl-in-catalyst/) and
[Anti-patterns in Catalyst rules](https://cdelmonte.dev/deep-dives/anti-patterns-in-catalyst-rules/).

## Requirements

- Java 17 or 25, and Maven.
- PySpark 4.1.1 in a virtual environment, with the path of its interpreter in
  `PYSPARK_PYTHON`.
- A Spark 4.1.1 binary distribution, with its path in `SPARK_HOME`. `test_04`
  looks for it in `../upstream/spark-4.1.1-bin-hadoop3`; set `SPARK_SHELL` to
  use another `spark-shell` there.
- The Spark source code in `../upstream/spark`, or in the directory set in
  `SPARK_SRC`. Only `antipatterns/test_5` reads it.
- The [PlanGuard](https://github.com/cdelmonte-zg/planguard) project in `../planguard`, or in the directory set in
  `PLANGUARD_DIR`.

## Running the tests

Build the two JAR files once:

```bash
(cd ../planguard && mvn -q -DskipTests package)
(cd tests/antipatterns/probe-rules && mvn -q package)
```

Then run the tests from the root of this repository:

```bash
for t in tests/*.py tests/antipatterns/*.py; do "$PYSPARK_PYTHON" "$t" || echo "FAILED: $t"; done
for t in tests/*.sh; do bash "$t" || echo "FAILED: $t"; done
for t in tests/*.scala; do
  "$SPARK_HOME/bin/spark-shell" --master 'local[1]' -i "$t" < /dev/null
done
```

The Python and shell tests exit with status 0 when they pass. The Scala tests
print `RESULT: PASS` or `RESULT: FAIL`.

With Java 25, Spark may print a long warning that contains
`getSubject is not supported`. It does not affect the result of the tests,
except that `antipatterns/test_14` reports `SKIP`.
