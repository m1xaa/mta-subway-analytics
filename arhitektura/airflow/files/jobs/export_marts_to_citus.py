"""Gold mart_b01..mart_b10 -> Citus, šema marts (JDBC).

Tabele se prepisuju nakon svakog izvršavanja batch_pipeline. Opcija truncate čuva
postojeću tabelu, pa Metabase ne gubi vezu sa njom.
"""

import os

from common import session

URL = f"jdbc:postgresql://citus-coordinator:5432/{os.environ['CITUS_DB']}"
PROPERTIES = {
    "user": os.environ["CITUS_USER"],
    "password": os.environ["CITUS_PASSWORD"],
    "driver": "org.postgresql.Driver",
}

spark = session("mta_export_marts_to_citus")
for i in range(1, 11):
    name = f"mart_b{i:02d}"
    mart = spark.table(f"gold.{name}")
    mart.write.option("truncate", True).option("batchsize", 5000).jdbc(
        URL, f"marts.{name}", mode="overwrite", properties=PROPERTIES)
    exported = spark.read.jdbc(URL, f"marts.{name}", properties=PROPERTIES).count()
    expected = mart.count()
    if exported != expected:
        raise RuntimeError(f"{name}: Gold {expected} redova, Citus {exported}")
    print(f"marts.{name}: {exported} redova", flush=True)
spark.stop()
