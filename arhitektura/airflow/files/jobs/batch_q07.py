"""B7: Udeo presedanja u ukupnom broju putnika po stanici, rangirano."""

from common import session, write_table

spark = session("mta_batch_q07")
write_table(spark.sql("""
    WITH totals AS (
        SELECT station_key, SUM(ridership) AS riders, SUM(transfers) AS transfers
        FROM gold.fact_ridership_hourly
        GROUP BY station_key
        HAVING SUM(ridership) > 0
    )
    SELECT s.station_key, s.station_name, s.borough, t.riders, t.transfers,
           ROUND(100.0 * t.transfers / t.riders, 2)                       AS transfer_share_pct,
           RANK() OVER (ORDER BY t.transfers / t.riders DESC)             AS share_rank,
           ROUND(100 * PERCENT_RANK() OVER (ORDER BY t.transfers / t.riders), 1) AS percentile,
           ROUND(100.0 * SUM(t.transfers) OVER () / SUM(t.riders) OVER (), 2)    AS system_share_pct
    FROM totals t
    JOIN gold.dim_station s ON t.station_key = s.station_key
    ORDER BY share_rank
""").coalesce(1), "gold.mart_b07")
spark.stop()
