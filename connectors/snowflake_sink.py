import os
import logging
from pyspark.sql import DataFrame
from pyspark.sql.streaming import DataStreamWriter

logger = logging.getLogger(__name__)

def get_snowflake_sink(df: DataFrame, table_name: str, checkpoint_dir: str) -> DataStreamWriter:
    """
    Configures the Snowflake streaming sink for a given Spark DataFrame.
    Abstracts authentication and Snowpipe configuration away from core logic.
    """
    # Pulling credentials from environment variables (Enterprise standard)
    sf_url = os.getenv("SNOWFLAKE_URL")
    sf_user = os.getenv("SNOWFLAKE_USER")
    sf_password = os.getenv("SNOWFLAKE_PASSWORD")
    sf_database = os.getenv("SNOWFLAKE_DATABASE", "RETAIL")
    sf_schema = os.getenv("SNOWFLAKE_SCHEMA", "STREAMING")
    
    if not all([sf_url, sf_user, sf_password]):
        logger.error("🚨 Snowflake credentials missing. Check your .env file.")
        raise ValueError("Missing Snowflake credentials")

    sf_options = {
        "sfURL": sf_url,
        "sfUser": sf_user,
        "sfPassword": sf_password,
        "sfDatabase": sf_database,
        "sfSchema": sf_schema,
        "sfRole": os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        "sfWarehouse": os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
    }

    logger.info(f"⚡ Configuring Snowpipe sink for: {sf_database}.{sf_schema}.{table_name}")

    # Returning the writer object, ready to be triggered in the main Spark job
    return df.writeStream \
        .outputMode("append") \
        .format("snowflake") \
        .options(**sf_options) \
        .option("dbtable", table_name) \
        .option("checkpointLocation", f"/tmp/checkpoints/sf_sink_{checkpoint_dir}")