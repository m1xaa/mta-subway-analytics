"""B5: Razlika jutarnjeg (07-10h) i večernjeg (16-19h) špica po stanici, sa rangiranjem.

Više ulazaka ujutru znači da ljudi tu stanuju i odlaze na posao (stambena zona),
a više ulazaka uveče da se sa posla vraćaju kući (poslovna zona).
"""

from common import session, write_table

spark = session("mta_batch_q05")
write_table(spark.sql("""
    WITH peaks AS (           -- radni dani, jedan red po stanici i danu
        SELECT f.station_key, f.date_key,
               SUM(CASE WHEN t.day_part = 'jutarnji špic' THEN f.ridership ELSE 0 END) AS morning,
               SUM(CASE WHEN t.day_part = 'večernji špic' THEN f.ridership ELSE 0 END) AS evening
        FROM gold.fact_ridership_hourly f
        JOIN gold.dim_hour t ON f.hour_key = t.hour_key
        JOIN gold.dim_date d ON f.date_key = d.date_key
        WHERE NOT d.is_weekend
        GROUP BY f.station_key, f.date_key
    ),
    station_avg AS (
        SELECT station_key, AVG(morning) AS morning, AVG(evening) AS evening
        FROM peaks
        GROUP BY station_key
    )
    SELECT s.station_key, s.station_name, s.borough,
           ROUND(a.morning)              AS avg_morning_peak,
           ROUND(a.evening)              AS avg_evening_peak,
           ROUND(a.morning - a.evening)  AS peak_difference,
           CASE WHEN a.morning > a.evening THEN 'stambena' ELSE 'poslovna' END AS zone_type,
           RANK() OVER (ORDER BY ABS(a.morning - a.evening) DESC)              AS difference_rank,
           RANK() OVER (PARTITION BY s.borough ORDER BY ABS(a.morning - a.evening) DESC) AS rank_in_borough
    FROM station_avg a
    JOIN gold.dim_station s ON a.station_key = s.station_key
    ORDER BY difference_rank
""").coalesce(1), "gold.mart_b05")
spark.stop()
