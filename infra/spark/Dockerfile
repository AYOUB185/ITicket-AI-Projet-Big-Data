# ---------------------------------------------------------------------
# Étape 1 : compilation des jobs Scala + téléchargement des dépendances
# (étape identique dans infra/airflow/Dockerfile -> cache Docker partagé)
# ---------------------------------------------------------------------
FROM eclipse-temurin:17-jdk-jammy AS builder
ARG SBT_VERSION=1.10.2
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
 && curl -fsSL "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" \
    | tar -xz -C /opt && ln -s /opt/sbt/bin/sbt /usr/local/bin/sbt \
 && rm -rf /var/lib/apt/lists/*

# Jars "runtime" (versions épinglées et compatibles Spark 3.5.3 / Scala 2.12)
WORKDIR /jars
RUN set -e; M=https://repo1.maven.org/maven2; for j in \
  io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
  io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar \
  org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
  org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
  org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
  org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
  org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ; \
  do curl -fsSLO "$M/$j"; done

WORKDIR /build
COPY spark-jobs/project ./project
COPY spark-jobs/build.sbt ./
RUN sbt -batch update
COPY spark-jobs/src ./src
RUN sbt -batch test package && cp target/scala-2.12/iticket-spark_2.12-*.jar /jars/iticket-spark.jar

# ---------------------------------------------------------------------
# Étape 2 : image Spark d'exécution (master, worker, streaming)
# ---------------------------------------------------------------------
FROM apache/spark:3.5.3-scala2.12-java17-ubuntu
USER root
COPY --from=builder /jars/*.jar /opt/spark/jars/
RUN mkdir -p /opt/iticket /lakehouse && mv /opt/spark/jars/iticket-spark.jar /opt/iticket/ \
 && chown -R spark:spark /lakehouse
COPY infra/spark/conf/ /opt/spark/conf/
ENV PATH="/opt/spark/bin:${PATH}"
USER spark
