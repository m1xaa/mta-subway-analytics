FROM apache/spark:4.2.0-java17

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-pip curl netcat-openbsd \
    && python3 -m pip install --no-cache-dir numpy==2.2.6 pandas==2.3.3 pyarrow==25.0.1 \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/hadoop-conf \
    && ln -s /opt/spark /spark

# Kafka konektor (Structured Streaming) i PostgreSQL JDBC drajver (Citus) se ugrađuju u sliku.
RUN mkdir -p /tmp/ivy \
    && /opt/spark/bin/spark-submit \
      --conf spark.jars.ivy=/tmp/ivy \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0,org.postgresql:postgresql:42.7.8 \
      --class org.apache.spark.examples.SparkPi \
      /opt/spark/examples/jars/spark-examples_2.13-4.2.0.jar 1 \
    && cp /tmp/ivy/jars/*.jar /opt/spark/jars/ \
    && rm -rf /tmp/ivy

COPY config/core-site.xml /opt/hadoop-conf/core-site.xml
COPY config/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

ENV HADOOP_CONF_DIR=/opt/hadoop-conf \
    PYSPARK_PYTHON=python3

USER spark
