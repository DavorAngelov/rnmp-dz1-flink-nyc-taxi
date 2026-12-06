#!/usr/bin/env bash
# Usage: ./run-job.sh --offset latest
# mvn exec:java can't submit Flink 2.x jobs (classloader issue), so run with plain java.
set -euo pipefail
cd "$(dirname "$0")"
if [ -x /usr/libexec/java_home ]; then    # macOS: use JDK 17 even if the default java is newer
    export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
    export PATH="$JAVA_HOME/bin:$PATH"
fi
mvn -q -B compile dependency:build-classpath -Dflink.scope=compile -Dmdep.outputFile=target/classpath.txt
exec java -cp "target/classes:$(cat target/classpath.txt)" mk.ukim.finki.rnmp.dz1.StreamingJob "$@"
