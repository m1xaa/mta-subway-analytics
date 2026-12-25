"""B4: Stanice sa najvećim prosečnim brojem putnika radnim danima, rangirane unutar opštine."""

from common import session, write_table

spark = session("mta_batch_q04")
write_table(spark.sql("""
    WITH station_day AS (     -- jedan broj po stanici i radnom danu
        SELECT f.station_key, f.date_key, SUM(f.ridership) AS riders
        FROM gold.fact_ridership_hourly f
        JOIN gold.dim_date d ON f.date_key = d.date_key
        WHERE NOT d.is_weekend
        GROUP BY f.station_key, f.date_key
    ),
    station_avg AS (
        SELECT station_key, AVG(riders) AS avg_riders, COUNT(*) AS weekdays
        FROM station_day
        GROUP BY station_key
    )
    SELECT s.borough, s.station_key, s.station_name,
           ROUND(a.avg_riders)                                              AS avg_weekday_riders,
           a.weekdays,
           RANK() OVER (PARTITION BY s.borough ORDER BY a.avg_riders DESC)  AS rank_in_borough,
           RANK() OVER (ORDER BY a.avg_riders DESC)                         AS rank_overall,
           ROUND(a.avg_riders / AVG(a.avg_riders) OVER (PARTITION BY s.borough), 2) AS vs_borough_avg
    FROM station_avg a
    JOIN gold.dim_station s ON a.station_key = s.station_key
    ORDER BY s.borough, rank_in_borough
""").coalesce(1), "gold.mart_b04")
spark.stop()
