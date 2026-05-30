import os
import time
import pandas as pd
import streamlit as st
import snowflake.connector

# Configure the Streamlit page layout
st.set_page_config(page_title="Retail Streaming KPIs", page_icon="⚡", layout="wide")

def get_snowflake_connection():
    """Establishes connection to Snowflake using environment variables."""
    # Assuming SNOWFLAKE_URL format is like 'xy12345.us-east-2.aws'
    account_id = os.getenv("SNOWFLAKE_URL", "").split('.')[0]
    
    return snowflake.connector.connect(
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        account=account_id,
        database=os.getenv("SNOWFLAKE_DATABASE", "RETAIL"),
        schema=os.getenv("SNOWFLAKE_SCHEMA", "STREAMING")
    )

st.title("⚡ Live Retail Analytics Dashboard")
st.markdown("**Real-time telemetry:** Kafka → PySpark Structured Streaming → Snowpipe")

# Create an empty placeholder to overwrite during the loop
placeholder = st.empty()

# Infinite loop for live auto-refresh (simulating real-time socket connections)
while True:
    try:
        conn = get_snowflake_connection()
        
        # 1. Fetch rolling revenue trends
        query_revenue = """
            SELECT time_window, SUM(total_revenue) as rev 
            FROM WINDOW_REVENUE 
            GROUP BY time_window 
            ORDER BY time_window DESC 
            LIMIT 10
        """
        revenue_df = pd.read_sql(query_revenue, conn)
        
        # 2. Fetch Top SKUs flying off the shelves
        query_skus = """
            SELECT sku, SUM(total_revenue) as rev 
            FROM WINDOW_REVENUE 
            GROUP BY sku 
            ORDER BY rev DESC 
            LIMIT 5
        """
        top_skus = pd.read_sql(query_skus, conn)
        
        # Render the metrics inside the placeholder
        with placeholder.container():
            col1, col2 = st.columns(2)
            
            with col1:
                st.subheader("💰 Live Revenue (Rolling 5-Min Windows)")
                if not revenue_df.empty:
                    # Clean up the timestamp for the chart
                    revenue_df['TIME_WINDOW'] = revenue_df['TIME_WINDOW'].astype(str)
                    st.line_chart(revenue_df.set_index("TIME_WINDOW"))
                else:
                    st.info("Awaiting streaming data from Snowflake...")
                    
            with col2:
                st.subheader("🔥 Top 5 SKUs by Revenue")
                if not top_skus.empty:
                    st.bar_chart(top_skus.set_index("SKU"))
                else:
                    st.info("Awaiting SKU aggregations...")
                    
        conn.close()
    except Exception as e:
        st.error(f"🚨 Pipeline connection error: {e}")
        st.write("Ensure your .env file is loaded and the PySpark job has written to Snowflake.")
        
    # Wait 10 seconds before polling Snowflake again
    time.sleep(10)