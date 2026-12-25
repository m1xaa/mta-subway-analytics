"""Registruje Hive baze silver i gold nad odgovarajućim HDFS zonama (idempotentno)."""
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("mta_init_catalog")
    .master("local[1]")
    .enableHiveSupport()
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

spark.sql(
    "CREATE DATABASE IF NOT EXISTS silver "
    "COMMENT 'Ocisceni i standardizovani podaci' "
    "LOCATION 'hdfs://namenode:9000/data/silver'"
)
spark.sql(
    "CREATE DATABASE IF NOT EXISTS gold "
    "COMMENT 'Data warehouse (zvezdasta sema) i rezultati batch upita' "
    "LOCATION 'hdfs://namenode:9000/data/gold'"
)
for row in spark.sql("SHOW DATABASES").collect():
    db = spark.sql(f"DESCRIBE DATABASE {row[0]}").collect()
    location = next(r[1] for r in db if r[0] == "Location")
    print(f"{row[0]:<10} {location}")
spark.stop()
