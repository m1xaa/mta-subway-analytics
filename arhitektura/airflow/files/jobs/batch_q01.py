"""B1: Kako se prosečan broj putnika menja po satima tokom dana?"""

from common import session, write_table

spark = session("mta_batch_q01")
write_table(spark.sql("""
    WITH hourly AS (          -- ceo sistem: jedan broj po danu i satu
        SELECT f.date_key, f.hour_key, d.is_weekend, SUM(f.ridership) AS riders
        FROM gold.fact_ridership_hourly f
        JOIN gold.dim_date d ON f.date_key = d.date_key
        GROUP BY f.date_key, f.hour_key, d.is_weekend
    )
    SELECT h.hour_key, t.hour_label, t.day_part,
           ROUND(AVG(h.riders))                                 AS avg_riders,
           ROUND(AVG(CASE WHEN NOT h.is_weekend THEN h.riders END)) AS avg_riders_weekday,
           ROUND(AVG(CASE WHEN h.is_weekend THEN h.riders END))     AS avg_riders_weekend,
           ROUND(100.0 * SUM(h.riders) / SUM(SUM(h.riders)) OVER (), 2) AS share_pct,
           RANK() OVER (ORDER BY AVG(h.riders) DESC)            AS hour_rank
    FROM hourly h
    JOIN gold.dim_hour t ON h.hour_key = t.hour_key
    GROUP BY h.hour_key, t.hour_label, t.day_part
    ORDER BY h.hour_key
""").coalesce(1), "gold.mart_b01")
spark.stop()
