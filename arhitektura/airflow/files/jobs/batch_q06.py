"""B6: Mesečna promena broja OMNY i MetroCard vožnji u odnosu na prethodni mesec (%)."""

from common import session, write_table

spark = session("mta_batch_q06")
write_table(spark.sql("""
    WITH monthly AS (
        SELECT d.month_start, p.payment_method, SUM(f.ridership) AS rides
        FROM gold.fact_ridership_hourly f
        JOIN gold.dim_date d           ON f.date_key = d.date_key
        JOIN gold.dim_payment_method p ON f.payment_method_key = p.payment_method_key
        GROUP BY d.month_start, p.payment_method
    ),
    with_previous AS (
        SELECT *,
               LAG(rides) OVER (PARTITION BY payment_method ORDER BY month_start) AS previous_rides,
               SUM(rides) OVER (PARTITION BY month_start)                         AS month_total
        FROM monthly
    )
    SELECT month_start, payment_method, rides, previous_rides,
           rides - previous_rides                                     AS change_rides,
           ROUND(100.0 * (rides - previous_rides) / previous_rides, 2) AS change_pct,
           ROUND(100.0 * rides / month_total, 2)                      AS share_pct
    FROM with_previous
    ORDER BY month_start, payment_method
""").coalesce(1), "gold.mart_b06")
spark.stop()
