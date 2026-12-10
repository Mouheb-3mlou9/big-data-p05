FROM apache/spark:3.5.1

ARG ICEBERG_VERSION=1.6.1

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates \
 && rm -rf /var/lib/apt/lists/*

# Runtime Iceberg compilé pour Spark 3.5 / Scala 2.12
RUN curl -fsSL "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
      -o "${SPARK_HOME}/jars/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
 && ls -l "${SPARK_HOME}/jars/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar"

ENV PATH=${SPARK_HOME}/bin:${PATH}

COPY conf/spark-defaults.conf "${SPARK_HOME}/conf/spark-defaults.conf"
RUN chown -R spark:spark "${SPARK_HOME}/conf" "${SPARK_HOME}/jars"

USER spark
WORKDIR ${SPARK_HOME}
