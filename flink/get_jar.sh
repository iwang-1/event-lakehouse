#!/bin/sh
# Flink Kafka SQL connector (not committed); compose mounts it into the Flink containers.
mkdir -p "$(dirname "$0")/lib" && curl -sSfL -o "$(dirname "$0")/lib/flink-sql-connector-kafka-3.3.0-1.20.jar" \
  https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar
