"""Zajedničke funkcije i konstante Spark poslova."""

from pyspark.sql import DataFrame, SparkSession

HDFS = "hdfs://namenode:9000"
BRONZE = f"{HDFS}/data/bronze"

# Definicija špica: dva perioda od po tri sata, da poređenje jutro/veče bude ravnopravno.
JUTARNJI_SPIC = (7, 8, 9)
VECERNJI_SPIC = (16, 17, 18)


def session(app: str, hive: bool = True) -> SparkSession:
    """Streaming aplikacije rade bez Hive podrške: troše manje memorije i ne zavise
    od Metastore-a, a tabele čitaju direktno iz njihovih foldera (table_path)."""
    builder = SparkSession.builder.appName(app)
    spark = (builder.enableHiveSupport() if hive else builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def table_path(table: str) -> str:
    """silver.station -> hdfs://namenode:9000/data/silver/station"""
    return f"{HDFS}/data/{table.replace('.', '/')}"


def write_table(df: DataFrame, table: str, partition_by: tuple[str, ...] = ()) -> int:
    """Upisuje Parquet tabelu i registruje je u Hive Metastore-u. Vraća broj redova.

    Male tabele se prepisuju cele. Particionisane tabele se prepisuju na nivou
    particija (dynamic partition overwrite), pa ponovljen posao menja samo mesece
    koje je obradio.
    """
    spark = df.sparkSession
    path = table_path(table)

    if partition_by and spark.catalog.tableExists(table):
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        columns = [c for c in df.columns if c not in partition_by] + list(partition_by)
        df.select(*columns).write.mode("overwrite").insertInto(table)
    else:
        writer = df.write.mode("overwrite").format("parquet").option("path", path)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.saveAsTable(table)

    rows = spark.table(table).count()
    print(f"{table}: {rows} redova", flush=True)
    return rows
