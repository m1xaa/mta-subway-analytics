"""B3: Koje tarifne kategorije putnika ostvaruju najviše vožnji?"""

from common import session, write_table

spark = session("mta_batch_q03")
write_table(spark.sql("""
    SELECT c.fare_class,
           p.payment_method,
           SUM(f.ridership)                                   AS total_rides,
           ROUND(100.0 * SUM(f.ridership) / SUM(SUM(f.ridership)) OVER (), 2) AS share_pct,
           ROUND(100.0 * SUM(SUM(f.ridership)) OVER (
                     ORDER BY SUM(f.ridership) DESC
                     ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
                 / SUM(SUM(f.ridership)) OVER (), 2)          AS cumulative_pct,
           RANK() OVER (ORDER BY SUM(f.ridership) DESC)       AS fare_rank
    FROM gold.fact_ridership_hourly f
    JOIN gold.dim_fare_class c     ON f.fare_class_key = c.fare_class_key
    JOIN gold.dim_payment_method p ON f.payment_method_key = p.payment_method_key
    GROUP BY c.fare_class, p.payment_method
    ORDER BY fare_rank
""").coalesce(1), "gold.mart_b03")
spark.stop()
