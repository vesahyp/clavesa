#!/usr/bin/env bash
# Minimal JAR set for Spark 4.0 + Delta Lake + Unity Catalog connector + Glue Data Catalog + S3.
# Adapted from aws-samples/spark-on-aws-lambda but trimmed to what clavesa
# actually needs: source-data S3 reads (plain Parquet) and Delta table writes
# via Glue catalog (ADR-018; v2.0.0 cutover from Iceberg).
set -e

SPARK_HOME=${SPARK_HOME:?SPARK_HOME must be set}
JARS_DIR="${SPARK_HOME}/jars"
mkdir -p "${JARS_DIR}"

# Delta Lake — for writing Delta tables to S3 with Glue as the Hive metastore
# (ADR-018). delta-spark is the user-facing Spark integration; delta-storage
# is the protocol implementation it depends on. We don't pull
# delta-storage-s3-dynamodb because clavesa is single-writer per table by
# design (one Step Functions execution at a time); the SingleDriverLogStore
# is what spark_conf.py configures.
#
# 4.4.1 is the Spark 4.0 build (artifact delta-spark_4.0_2.13, compiled
# against Spark 4.0.1; the runner has 4.0.2). It is the first pin that reads
# Databricks tables with catalog commits (the catalogManaged feature, needs
# Delta 4.3.0 or later). Its pom also asks for the three delta-kernel jars
# and, through delta-storage, the Unity Catalog client 0.6.0 below.
DELTA_VERSION=4.4.1
MVN=https://repo1.maven.org/maven2
wget -q "${MVN}/io/delta/delta-spark_4.0_2.13/${DELTA_VERSION}/delta-spark_4.0_2.13-${DELTA_VERSION}.jar" -P "${JARS_DIR}/"
for a in delta-storage delta-kernel-api delta-kernel-defaults delta-kernel-unitycatalog; do
    wget -q "${MVN}/io/delta/${a}/${DELTA_VERSION}/${a}-${DELTA_VERSION}.jar" -P "${JARS_DIR}/"
done

# Unity Catalog Spark connector (the Spark 4.0 build), for reading
# Databricks tables with catalog commits by name: the commits not yet in
# _delta_log/ are known only to the catalog, so such a table is never read
# by path (unity_catalog.py open_table). 0.6.0 is the client delta-storage
# 4.4.1 names. Its other deps are already in pyspark/jars and stay at
# Spark 4.0.2's versions, below some its pom names: hadoop-client-runtime
# 3.4.1 (pom: 3.4.2), Jackson 2.18.2 (pom: 2.15.0 to 2.19.2), log4j 2.24.3
# (2.25.3), slf4j 2.0.16, antlr4-runtime 4.13.1. The two below are the ones
# pyspark does not ship; jackson-datatype-jdk8 is at Spark's Jackson.
UC_VERSION=0.6.0
wget -q "${MVN}/io/unitycatalog/unitycatalog-spark_4.0_2.13/${UC_VERSION}/unitycatalog-spark_4.0_2.13-${UC_VERSION}.jar" -P "${JARS_DIR}/"
for a in unitycatalog-client unitycatalog-hadoop; do
    wget -q "${MVN}/io/unitycatalog/${a}/${UC_VERSION}/${a}-${UC_VERSION}.jar" -P "${JARS_DIR}/"
done
wget -q "${MVN}/org/openapitools/jackson-databind-nullable/0.2.6/jackson-databind-nullable-0.2.6.jar" -P "${JARS_DIR}/"
wget -q "${MVN}/com/fasterxml/jackson/datatype/jackson-datatype-jdk8/2.18.2/jackson-datatype-jdk8-2.18.2.jar" -P "${JARS_DIR}/"

# AWS Glue Data Catalog client for Apache Hive Metastore — registers Delta
# tables in Glue when the runner runs in cloud mode (sub-slice 15). Spark 4
# upstream still hardcodes the Hive `IMetaStoreClient` factory, so we need
# the HIVE-12679 patch on top of Hive 2.3.10 to make the factory pluggable.
# Three JARs together:
#   1. aws-glue-datacatalog-spark-client.jar — the factory implementation
#      (`com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory`)
#      wired in spark_conf.py's `is_s3` branch.
#   2. hive-common-2.3.10.jar (patched) — overwrites the bundled hive-common
#      so the factory can be selected via SparkConf.
#   3. hive-exec-2.3.10-core.jar (patched) — same patch, hive-exec side.
#
# Source: github.com/sdaberdaku/aws-glue-data-catalog-spark-client release
# v4.0.2 — built for Spark 4.0.2 + Hadoop 3.4.1 + Hive 2.3.10 (matches our
# runner exactly). Upstream awslabs/aws-glue-data-catalog-client-for-apache-
# hive-metastore stops at Hive 3 / Spark 3; this fork carries the Spark 4
# build. The patched hive jars MUST replace the bundled ones (same filename)
# in $SPARK_HOME/jars, hence `wget -O`.
GLUE_HIVE_CLIENT_VERSION=v4.0.2
GLUE_HIVE_CLIENT_URL="https://github.com/sdaberdaku/aws-glue-data-catalog-spark-client/releases/download/${GLUE_HIVE_CLIENT_VERSION}"
HIVE2_VERSION=2.3.10
wget -q -O "${JARS_DIR}/aws-glue-datacatalog-spark-client.jar" "${GLUE_HIVE_CLIENT_URL}/aws-glue-datacatalog-spark-client.jar"
wget -q -O "${JARS_DIR}/hive-common-${HIVE2_VERSION}.jar" "${GLUE_HIVE_CLIENT_URL}/hive-common-${HIVE2_VERSION}.jar"
wget -q -O "${JARS_DIR}/hive-exec-${HIVE2_VERSION}-core.jar" "${GLUE_HIVE_CLIENT_URL}/hive-exec-${HIVE2_VERSION}-core.jar"

# Hadoop-AWS — for plain spark.read.parquet("s3://...") on source data that
# isn't Delta-formatted, plus Delta's own S3 reads (Delta writes through the
# Hadoop FileSystem API). Must match Spark 4.0.2's bundled hadoop-client
# (3.4.1) — the 3.4.x `core-default.xml` uses duration strings like "60s"
# for `fs.s3a.connection.timeout`, and hadoop-aws < 3.4 parses those via
# `getInt()` which throws `NumberFormatException: For input string: "60s"`.
# Hadoop 3.4 switched the AWS dep from `com.amazonaws:aws-java-sdk-bundle`
# (SDK v1) to `software.amazon.awssdk:bundle` (SDK v2); we pull the v2
# version pinned by hadoop-project 3.4.1. We keep the v1 bundle alongside
# because Delta-Spark's S3 log-store still imports SDK v1 classes at the
# version Spark 4 ships, so removing it breaks Delta writes.
HADOOP_AWS_VERSION=3.4.1
AWS_SDK_V2_VERSION=2.24.6
AWS_SDK_V1_VERSION=1.12.262
wget -q "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" -P "${JARS_DIR}/"
wget -q "https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/${AWS_SDK_V2_VERSION}/bundle-${AWS_SDK_V2_VERSION}.jar" -P "${JARS_DIR}/"
wget -q "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_V1_VERSION}/aws-java-sdk-bundle-${AWS_SDK_V1_VERSION}.jar" -P "${JARS_DIR}/"

# Derby Network Server + client driver — for the shared local metastore
# topology. pyspark/jars already ships the embedded Derby engine split
# (derby + derbyshared + derbytools, all 10.16.1.1), which the legacy
# embedded path (jdbc:derby:;databaseName=...) uses. The networked path
# needs two MORE jars NOT bundled by pyspark:
#   1. derbynet-10.16.1.1.jar — org.apache.derby.drda.NetworkServerControl,
#      the long-lived Derby Network Server the CLAVESA_METASTORE_SERVER mode
#      launches so one Derby DB serves many Spark clients over JDBC.
#   2. derbyclient-10.16.1.1.jar — org.apache.derby.jdbc.ClientDriver, the
#      network client driver Spark loads when CLAVESA_METASTORE_ADDR is set
#      (spark_conf.py's network branch) to connect as a client.
# Version MUST match the bundled engine jars (10.16.1.1) so client + server
# + engine speak the same wire/format.
DERBY_VERSION=10.16.1.1
wget -q "https://repo1.maven.org/maven2/org/apache/derby/derbynet/${DERBY_VERSION}/derbynet-${DERBY_VERSION}.jar" -P "${JARS_DIR}/"
wget -q "https://repo1.maven.org/maven2/org/apache/derby/derbyclient/${DERBY_VERSION}/derbyclient-${DERBY_VERSION}.jar" -P "${JARS_DIR}/"

# Spark Connect server — long-lived gRPC driver that the warm worker hosts so
# notebook REPL subprocesses (Slice 1) and the catalog query client share one
# JVM with per-session isolation. Only loaded when the CLAVESA_CONNECT_SERVER
# entry mode runs; Lambda transform-runner invocations never instantiate the
# Connect plugin.
#
# We let Ivy (via spark-submit --packages) resolve the full dep tree instead
# of hand-picking JARs. Spark Connect ships with non-trivial shaded gRPC/
# protobuf companions whose exact set is version-sensitive. Trusting Spark's
# own resolver keeps us future-proof across patch releases. Network access
# is required at IMAGE BUILD TIME only (same as the wgets above); runtime
# uses the cached JARs and stays fully offline.
#
# Ordering note: this runs BEFORE Dockerfile's COPY runner/spark-class step,
# so spark-submit still has upstream `spark-class` underneath it, which knows
# how to do --packages resolution. Our stripped replacement (needed for the
# Lambda runtime) gets layered on top after.
SPARK_VERSION=4.0.2
# Spark's built-in Kafka source (ADR-028 stream mode) rides the same Ivy
# resolution: spark-sql-kafka-0-10 plus kafka-clients, the token provider
# and commons-pool2, all at the Spark version.
echo "Resolving Spark Connect + Kafka source transitive deps via Ivy..."
mkdir -p /tmp/clavesa-ivy
# Spark-submit with --packages resolves the Ivy dep tree before launching the
# driver. We pass a no-op script so the driver starts, runs in ~2s, and exits;
# every transitive Connect JAR lands in /tmp/clavesa-ivy/jars as a side effect.
# (--version alone won't work — it short-circuits before --packages is parsed.)
echo 'print("ivy resolution complete")' > /tmp/clavesa-noop.py
"${SPARK_HOME}/bin/spark-submit" \
    --packages "org.apache.spark:spark-connect_2.13:${SPARK_VERSION},org.apache.spark:spark-sql-kafka-0-10_2.13:${SPARK_VERSION}" \
    --conf "spark.jars.ivy=/tmp/clavesa-ivy" \
    --master "local[1]" \
    /tmp/clavesa-noop.py
rm /tmp/clavesa-noop.py

# Copy resolved JARs into the Spark classpath, skipping anything pyspark
# already bundles (avoids duplicate-class headaches). Ivy names its copies
# <organisation>_<artifact>-<revision>.jar, so the check also looks for the
# bare <artifact>-<revision>.jar that pyspark ships: without it ten jars
# (68 MB, hadoop-client-runtime and -api, spark-connect, snappy, lz4, ...)
# went in twice (docs/ideas/runner-memory.md).
copied=0
skipped=0
for jar in /tmp/clavesa-ivy/jars/*.jar; do
    [ -f "$jar" ] || continue
    name="$(basename "$jar")"
    bare="${name#*_}"
    if [ -f "${JARS_DIR}/${name}" ] || [ -f "${JARS_DIR}/${bare}" ]; then
        skipped=$((skipped + 1))
        continue
    fi
    cp "$jar" "${JARS_DIR}/"
    copied=$((copied + 1))
done
echo "Added ${copied} Spark Connect JAR(s) from Ivy resolution; ${skipped} already present."
rm -rf /tmp/clavesa-ivy

echo "Installed JARs:"
ls -1 "${JARS_DIR}/" | grep -E "delta|unitycatalog|jackson-d|hadoop-aws|aws-java-sdk-bundle|connect|grpc|protobuf|glue-datacatalog|hive-common|hive-exec|derby|kafka|kinesis" | sort
