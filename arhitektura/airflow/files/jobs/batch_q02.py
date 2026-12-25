"""B2: Kako se ukupan broj putnika razlikuje između opština?"""

from common import session, write_table

spark = session("mta_batch_q02")
write_table(spark.sql("""
    SELECT s.borough,
           SUM(f.ridership)                                   AS total_riders,
           COUNT(DISTINCT f.station_key)                      AS stations,
           ROUND(SUM(f.ridership) / COUNT(DISTINCT f.station_key)) AS riders_per_station,
           ROUND(100.0 * SUM(f.ridership) / SUM(SUM(f.ridership)) OVER (), 2) AS share_pct,
           RANK() OVER (ORDER BY SUM(f.ridership) DESC)       AS borough_rank
    FROM gold.fact_ridership_hourly f
    JOIN gold.dim_station s ON f.station_key = s.station_key
    GROUP BY s.borough
    ORDER BY borough_rank
""").coalesce(1), "gold.mart_b02")
spark.stop()
