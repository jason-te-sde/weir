ARG FLINK_IMAGE=flink:2.2.1-java17
FROM ${FLINK_IMAGE}

ARG PYFLINK_VERSION=2.2.1
ARG CONFLUENT_KAFKA_VERSION=2.16.2
ARG KAFKA_CONNECTOR_VERSION=5.0.0-2.2
ARG KAFKA_CONNECTOR_SHA512=8340ab056b30d6d55b43fff9e13a61294e26d94d184b749db3dc648ec484e75c06076e35888eeb26473040a0c6f953e12727ac9f5935d2f2b831db20d803da54

USER root

# build-essential and python3.12-dev: PyFlink has no linux/aarch64 wheel and builds from sdist.
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3.12 python3.12-venv python3.12-dev build-essential curl \
 && rm -rf /var/lib/apt/lists/*

RUN python3.12 -m venv /opt/venv \
 && /opt/venv/bin/pip install --no-cache-dir --upgrade pip setuptools wheel \
 && /opt/venv/bin/pip install --no-cache-dir "apache-flink==${PYFLINK_VERSION}" "confluent-kafka==${CONFLUENT_KAFKA_VERSION}"

# Maven Central answers 429 to busy CI runners, at times for longer than half a minute. curl retries
# 408, 429 and 5xx with a doubling wait (about four minutes over eight retries) and honours
# Retry-After; after that the same file comes from Google's mirror of Maven Central. The SHA-512
# check pins the file whichever server sent it.
ARG MAVEN_CENTRAL=https://repo1.maven.org/maven2
ARG MAVEN_MIRROR=https://maven-central.storage-download.googleapis.com/maven2
RUN jar="org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar" \
 && { curl -fsSL --retry 8 -o /opt/flink/lib/flink-sql-connector-kafka.jar "${MAVEN_CENTRAL}/${jar}" \
      || curl -fsSL --retry 5 -o /opt/flink/lib/flink-sql-connector-kafka.jar "${MAVEN_MIRROR}/${jar}"; } \
 && echo "${KAFKA_CONNECTOR_SHA512}  /opt/flink/lib/flink-sql-connector-kafka.jar" | sha512sum -c - \
 && chown flink:flink /opt/flink/lib/flink-sql-connector-kafka.jar

# A named volume mounted here inherits this ownership, so the flink user can write checkpoints.
RUN mkdir /checkpoints && chown flink:flink /checkpoints

ENV PYTHONPATH=/opt/weir/src

USER flink
