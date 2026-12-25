FROM apache/hive:4.2.1

# JDBC drajver za PostgreSQL kao bazu Hive Metastore-a.
USER root
RUN curl --fail --location --retry 3 --output /opt/hive/lib/postgres.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar

USER hive
