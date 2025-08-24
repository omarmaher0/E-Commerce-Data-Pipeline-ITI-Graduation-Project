import os
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Ecom Dashboard", layout="wide")

DATA_DIR = "/app/shared_data/Events"  # 👈 exact path inside container

@st.cache_data(ttl=30)  # refresh cache every 30 seconds
def load_data():
    try:
        files = [os.path.join(DATA_DIR, f) for f in os.listdir(DATA_DIR) if f.endswith(".parquet")]
        if not files:
            return pd.DataFrame()
        # Read all parquet files (append them together)
        df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
        return df.sort_values("event_time") if "event_time" in df.columns else df
    except Exception as e:
        st.error(f"Error loading data: {e}")
        return pd.DataFrame()

st.title("📊 E-commerce Stream Dashboard")

df = load_data()

if df.empty:
    st.warning("⚠️ No data found in /app/shared_data/Events")
else:
    st.success(f"Loaded {len(df)} rows from {DATA_DIR}")
    st.dataframe(df.tail(20))  # show most recent rows
