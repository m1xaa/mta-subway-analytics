FROM apache/airflow:3.3.2-python3.10

USER root

# Java je potrebna za spark-submit (driver Spark poslova radi na Airflow worker-u).
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential openjdk-17-jre-headless curl libkrb5-dev \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir \
      --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.10.txt \
      -r /requirements.txt

# Driver Spark poslova radi u ovoj slici: Kafka konektor i PostgreSQL JDBC drajver
# se ugrađuju kao i u Spark sliku, pa poslovi ne preuzimaju pakete pri pokretanju.
RUN echo 'print("ok")' > /tmp/ok.py \
    && spark-submit --master 'local[1]' --conf spark.jars.ivy=/tmp/ivy \
         --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0,org.postgresql:postgresql:42.7.8 \
         /tmp/ok.py \
    && cp /tmp/ivy/jars/*.jar "$(python -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')/jars/" \
    && rm -rf /tmp/ivy /tmp/ok.py

# Hive 4.2 Metastore ne podržava stari klijent (2.3) koji dolazi uz Spark, pa driver
# koristi Hive klijent 4.1 iz /opt/hive-client (spark.sql.hive.metastore.* u mta_common.py).
# Spark sam razrešava biblioteke; poziv Metastore-u ovde nije dostupan, bitno je preuzimanje.
USER root
RUN mkdir -p /opt/hive-client && chown airflow /opt/hive-client
USER airflow
RUN echo 'from pyspark.sql import SparkSession; SparkSession.builder.enableHiveSupport().getOrCreate().sql("show databases").collect()' > /tmp/hive.py \
    && (cd /tmp && spark-submit --master 'local[1]' \
          --conf spark.sql.hive.metastore.version=4.1.0 --conf spark.sql.hive.metastore.jars=maven /tmp/hive.py || true) \
    && cp /home/airflow/.ivy2*/jars/*.jar /opt/hive-client/ \
    && ls /opt/hive-client/org.apache.hive_hive-metastore-4.1.0.jar \
    && rm -rf /home/airflow/.ivy2* /tmp/hive.py /tmp/metastore_db /tmp/spark-warehouse

WORKDIR /opt/airflow
