"""B8: Stanice sa najvećim mesečnim rastom ili padom posećenosti.

Meseci imaju različit broj dana, pa se poredi prosečan broj putnika po danu.
"""

from common import session, write_table

spark = session("mta_batch_q08")
write_table(spark.sql("""
    WITH days AS (
        SELECT month_start, COUNT(*) AS days FROM gold.dim_date GROUP BY month_start
    ),
    monthly AS (
        SELECT f.station_key, d.month_start, SUM(f.ridership) AS riders
        FROM gold.fact_ridership_hourly f
        JOIN gold.dim_date d ON f.date_key = d.date_key
        GROUP BY f.station_key, d.month_start
    ),
    daily AS (
        SELECT m.station_key, m.month_start, m.riders, m.riders / n.days AS riders_per_day
        FROM monthly m
        JOIN days n ON m.month_start = n.month_start
    ),
    changes AS (
        SELECT *, LAG(riders_per_day) OVER (PARTITION BY station_key ORDER BY month_start) AS previous
        FROM daily
    )
    SELECT c.month_start, s.station_key, s.station_name, s.borough, c.riders,
           ROUND(c.riders_per_day)                                     AS riders_per_day,
           ROUND(c.previous)                                           AS previous_riders_per_day,
           ROUND(100.0 * (c.riders_per_day - c.previous) / c.previous, 2) AS change_pct,
           RANK() OVER (PARTITION BY c.month_start
                        ORDER BY (c.riders_per_day - c.previous) / c.previous DESC) AS growth_rank,
           RANK() OVER (PARTITION BY c.month_start
                        ORDER BY (c.riders_per_day - c.previous) / c.previous ASC)  AS decline_rank
    FROM changes c
    JOIN gold.dim_station s ON c.station_key = s.station_key
    WHERE c.previous > 0
    ORDER BY c.month_start, growth_rank
""").coalesce(1), "gold.mart_b08")
spark.stop()
