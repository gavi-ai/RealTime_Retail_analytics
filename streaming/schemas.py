from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

# 1. Schema for POS Transactions
pos_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("store_id", StringType(), True),
    StructField("pos_terminal", StringType(), True),
    StructField("sku", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("timestamp", TimestampType(), True)
])

# 2. Schema for Web Clickstream Events
web_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("sku", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("timestamp", TimestampType(), True)
])

# 3. Schema for Inventory Updates
inventory_schema = StructType([
    StructField("update_id", StringType(), True),
    StructField("store_id", StringType(), True),
    StructField("sku", StringType(), True),
    StructField("quantity_change", IntegerType(), True),
    StructField("reason", StringType(), True),
    StructField("timestamp", TimestampType(), True)
])