"""B10: Najveća odstupanja od uobičajenog broja putnika.

Uobičajeno = prosek i standardna devijacija iste stanice za isti dan u nedelji i sat.
Odstupanje se meri z-vrednošću: (broj putnika - prosek) / standardna devijacija.
U mart ulaze značajna odstupanja (|z| >= 3), rangirana po broju putnika razlike.
"""

from common import session, write_table

MIN_WEEKS = 8      # najmanje osam istih dana u nedelji da bi prosek imao smisla
MIN_Z = 3.0

spark = session("mta_batch_q10")
write_table(spark.sql(f"""
    WITH station_hour AS (
        SELECT f.station_key, f.date_key, f.hour_key, SUM(f.ridership) AS riders
        FROM gold.fact_ridership_hourly f
        GROUP BY f.station_key, f.date_key, f.hour_key
    ),
    baseline AS (
        SELECT h.*, d.full_date, d.day_name,
               AVG(h.riders)    OVER w AS usual_riders,
               STDDEV(h.riders) OVER w AS stddev_riders,
               COUNT(*)         OVER w AS weeks
        FROM station_hour h
        JOIN gold.dim_date d ON h.date_key = d.date_key
        WINDOW w AS (PARTITION BY h.station_key, d.day_of_week, h.hour_key)
    ),
    scored AS (
        SELECT *, (riders - usual_riders) / stddev_riders AS z_score
        FROM baseline
        WHERE weeks >= {MIN_WEEKS} AND stddev_riders > 0
    )
    SELECT s.station_key, s.station_name, s.borough,
           a.full_date, a.day_name, a.hour_key, a.riders,
           ROUND(a.usual_riders)            AS usual_riders,
           ROUND(a.riders - a.usual_riders) AS difference,
           ROUND(a.z_score, 2)              AS z_score,
           CASE WHEN a.z_score > 0 THEN 'više nego obično' ELSE 'manje nego obično' END AS direction,
           RANK() OVER (ORDER BY ABS(a.riders - a.usual_riders) DESC)                   AS anomaly_rank
    FROM scored a
    JOIN gold.dim_station s ON a.station_key = s.station_key
    WHERE ABS(a.z_score) >= {MIN_Z}
    ORDER BY anomaly_rank
    LIMIT 5000
""").coalesce(1), "gold.mart_b10")
spark.stop()
