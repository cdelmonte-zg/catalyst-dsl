#!/usr/bin/env bash
# Test 6: OTel snippet. Verifies imports/API used in the
# article snippet are present and consistent with the real
# OtelInstrumentation.scala in the planguard project.
#
# The article snippet uses:
#   SdkTracerProvider, BatchSpanProcessor, OtlpGrpcSpanExporter,
#   OpenTelemetrySdk, Tracer
#
# We verify each symbol exists inside the shaded JAR.

set -u
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# planguard checkout: PLANGUARD_DIR, or ../planguard next to this repository.
PLANGUARD_DIR="${PLANGUARD_DIR:-$ROOT/../planguard}"
JAR="$PLANGUARD_DIR"/target/planguard-0.1.0-shaded.jar

if [[ ! -f "$JAR" ]]; then
  echo "RESULT: FAIL  ($JAR missing)"; exit 1
fi

required=(
  "io/opentelemetry/sdk/trace/SdkTracerProvider.class"
  "io/opentelemetry/sdk/trace/export/BatchSpanProcessor.class"
  "io/opentelemetry/exporter/otlp/trace/OtlpGrpcSpanExporter.class"
  "io/opentelemetry/sdk/OpenTelemetrySdk.class"
  "io/opentelemetry/api/trace/Tracer.class"
)

ok=1
for c in "${required[@]}"; do
  if unzip -l "$JAR" | grep -q " $c\$"; then
    echo "OK   $c"
  else
    echo "MISS $c"
    ok=0
  fi
done

# Cross-check: the project source uses identical imports as the article.
SRC="$PLANGUARD_DIR"/src/main/scala/dev/cdelmonte/planguard/OtelInstrumentation.scala
for sym in \
    "io.opentelemetry.sdk.trace.SdkTracerProvider" \
    "io.opentelemetry.sdk.trace.\`export\`.BatchSpanProcessor" \
    "io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter" \
    "io.opentelemetry.sdk.OpenTelemetrySdk" \
    "io.opentelemetry.api.trace.Tracer"; do
  if grep -F -q "$sym" "$SRC"; then
    echo "SRC OK   $sym"
  else
    echo "SRC MISS $sym"
    ok=0
  fi
done

if [[ $ok -eq 1 ]]; then
  echo "RESULT: PASS"
  exit 0
else
  echo "RESULT: FAIL"
  exit 1
fi
