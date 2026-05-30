from pyspark.sql import DataFrame
from pyspark.sql.functions import col

def split_clean_and_dlq(parsed_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Separates valid retail events from malformed/corrupted payloads.
    Assuming parsed_df has a parsed 'data' struct and a 'raw_value' string.
    """
    # 🟢 VALID: Critical fields (store_id, amount, timestamp) are present
    clean_df = parsed_df.filter(
        col("data.store_id").isNotNull() & 
        col("data.amount").isNotNull() &
        col("data.timestamp").isNotNull()
    )
    
    # 🔴 DLQ: Missing critical fields (corrupt JSON or schema mismatch)
    dlq_df = parsed_df.filter(
        col("data.store_id").isNull() | 
        col("data.amount").isNull() |
        col("data.timestamp").isNull()
    )
    
    return clean_df, dlq_df