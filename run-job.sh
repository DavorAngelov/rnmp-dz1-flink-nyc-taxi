#!/usr/bin/env bash
# Usage: ./run-job.sh --offset latest
# mvn exec:java can't submit Flink 2.x jobs (classloader issue), so run with plain java.
set -euo pipefail
cd "$(dirname "$0")"
mvn -q -B compile dependency:build-classpath -Dflink.scope=compile -Dmdep.outputFile=target/classpath.txt
exec java -cp "target/classes:$(cat target/classpath.txt)" mk.ukim.finki.rnmp.dz1.StreamingJob "$@"
