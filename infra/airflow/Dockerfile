# Étape de build identique à infra/spark/Dockerfile (jobs Scala + jars)
FROM eclipse-temurin:17-jdk-jammy AS builder
ARG SBT_VERSION=1.10.2
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
 && curl -fsSL "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" \
    | tar -xz -C /opt && ln -s /opt/sbt/bin/sbt /usr/local/bin/sbt \
 && rm -rf /var/lib/apt/lists/*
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
# Airflow + client Spark (spark-submit en mode client vers le cluster)
# ---------------------------------------------------------------------
FROM apache/airflow:2.10.3-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && rm -rf /var/lib/apt/lists/*
RUN ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java-home
ENV JAVA_HOME=/opt/java-home
RUN mkdir -p /opt/iticket/jars /lakehouse && chown -R airflow:root /opt/iticket /lakehouse
COPY --from=builder /jars/ /opt/iticket/jars/
COPY infra/spark/conf/spark-defaults.conf /opt/iticket/spark-defaults.conf
COPY infra/airflow/entrypoint.sh /opt/iticket/entrypoint.sh
RUN chmod +x /opt/iticket/entrypoint.sh
USER airflow
COPY infra/airflow/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
ENV PYTHONPATH=/opt/iticket
ENTRYPOINT ["/opt/iticket/entrypoint.sh"]
