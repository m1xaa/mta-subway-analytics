"""B9: Mesečna posećenost stanice u odnosu na pokretni tromesečni prosek.

months_in_window govori od koliko meseci je izračunat prosek: prva dva meseca u
podacima nemaju dva prethodna meseca.
"""

from common import session, write_table

spark = session("mta_batch_q09")
write_table(spark.sql("""
    WITH days AS (
        SELECT month_start, COUNT(*) AS days FROM gold.dim_date GROUP BY month_start
    ),
    monthly AS (
        SELECT f.station_key, d.month_start, SUM(f.ridership) / MAX(n.days) AS riders_per_day
        FROM gold.fact_ridership_hourly f
        JOIN gold.dim_date d ON f.date_key = d.date_key
        JOIN days n          ON d.month_start = n.month_start
        GROUP BY f.station_key, d.month_start
    ),
    moving AS (
        SELECT *,
               AVG(riders_per_day) OVER w AS moving_avg_3m,
               COUNT(*)            OVER w AS months_in_window
        FROM monthly
        WINDOW w AS (PARTITION BY station_key ORDER BY month_start
                     ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
    )
    SELECT m.month_start, s.station_key, s.station_name, s.borough,
           ROUND(m.riders_per_day)  AS riders_per_day,
           ROUND(m.moving_avg_3m)   AS moving_avg_3m,
           m.months_in_window,
           ROUND(100.0 * (m.riders_per_day - m.moving_avg_3m) / m.moving_avg_3m, 2) AS deviation_pct
    FROM moving m
    JOIN gold.dim_station s ON m.station_key = s.station_key
    WHERE m.moving_avg_3m > 0
    ORDER BY s.station_key, m.month_start
""").coalesce(1), "gold.mart_b09")
spark.stop()
