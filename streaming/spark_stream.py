import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from streaming.schemas import pos_schema
from streaming.transformations import apply_watermark_and_aggregate
from streaming.dead_letter import split_clean_and_dlq
# Bypassing Snowflake for local testing
# from connectors.snowflake_sink import get_snowflake_sink 

def main():
    print("🔥 Booting up PySpark Structured Streaming Engine...")
    
    spark = SparkSession.builder \
        .appName("RetailStreamProcessor") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoints/master") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "pos-transactions") \
        .option("startingOffsets", "latest") \
        .load()

    parsed_stream = raw_stream.selectExpr("CAST(value AS STRING) as raw_value") \
        .withColumn("data", from_json(col("raw_value"), pos_schema))

    clean_df, dlq_df = split_clean_and_dlq(parsed_stream)

    dlq_query = dlq_df.selectExpr("raw_value AS corrupted_payload") \
        .writeStream \
        .format("console") \
        .option("checkpointLocation", "/tmp/checkpoints/dlq") \
        .start()

    flat_clean_df = clean_df.select("data.*")
    aggregated_df = apply_watermark_and_aggregate(flat_clean_df)

    # LOCAL MODE: Sinking to Console instead of Snowflake
    print("🌟 Routing live aggregations to CONSOLE (Local Mode)...")
    console_query = aggregated_df.writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    print("✅ Streaming jobs running. Waiting for termination...")
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
