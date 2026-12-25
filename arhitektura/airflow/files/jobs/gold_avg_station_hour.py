"""Gold avg_station_hour: uobičajena posećenost po stanici, danu u nedelji i satu.

Ulaz je za S5 (uticaj kašnjenja na putnike). Prvo se sabiraju svi načini plaćanja
i tarife u jedan broj po stanici i satu, pa se tek onda računa prosek po danima.
"""

from common import session, write_table

spark = session("mta_gold_avg_station_hour")

write_table(
    spark.sql("""
        WITH station_hour AS (
            SELECT date_key, hour_key, station_key, SUM(ridership) AS riders
            FROM gold.fact_ridership_hourly
            GROUP BY date_key, hour_key, station_key
        )
        SELECT f.station_key, d.day_of_week, f.hour_key,
               ROUND(AVG(f.riders), 1) AS avg_ridership,
               COUNT(*)                AS days
        FROM station_hour f
        JOIN gold.dim_date d ON f.date_key = d.date_key
        GROUP BY f.station_key, d.day_of_week, f.hour_key
        ORDER BY f.station_key, d.day_of_week, f.hour_key
    """).coalesce(1),
    "gold.avg_station_hour",
)
spark.stop()
