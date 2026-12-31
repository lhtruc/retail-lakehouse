# Một image chung cho master và slave: Hadoop + Spark + thư viện Delta, Kafka
FROM apache/hadoop:3.5.0
USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-numpy python3-setuptools \
    && rm -rf /var/lib/apt/lists/*

COPY --from=apache/spark:3.5.7-scala2.12-java17-python3-ubuntu /opt/spark /opt/spark
ENV SPARK_HOME=/opt/spark PATH="/opt/spark/bin:${PATH}"

ARG MAVEN=https://repo1.maven.org/maven2
ADD --chmod=644 \
    ${MAVEN}/io/delta/delta-spark_2.12/3.3.3/delta-spark_2.12-3.3.3.jar \
    ${MAVEN}/io/delta/delta-storage/3.3.3/delta-storage-3.3.3.jar \
    ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.7/spark-sql-kafka-0-10_2.12-3.5.7.jar \
    ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.7/spark-token-provider-kafka-0-10_2.12-3.5.7.jar \
    ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
    ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
    /opt/spark/jars/

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
