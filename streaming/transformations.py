from pyspark.sql.functions import window, col, sum as spark_sum, count
from pyspark.sql import DataFrame

def apply_watermark_and_aggregate(df: DataFrame) -> DataFrame:
    """
    Applies a 10-minute watermark for late-arriving events and 
    aggregates revenue in 5-minute tumbling windows.
    """
    return df \
        .withWatermark("timestamp", "10 minutes") \
        .groupBy(
            window(col("timestamp"), "5 minutes").alias("time_window"),
            col("store_id"),
            col("sku")
        ) \
        .agg(
            spark_sum("amount").alias("total_revenue"),
            count("transaction_id").alias("transaction_count")
        )