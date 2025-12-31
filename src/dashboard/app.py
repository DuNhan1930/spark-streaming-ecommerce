import streamlit as st
import pandas as pd
from sqlalchemy import create_engine
import time
import plotly.express as px
from urllib.parse import quote_plus
import os
from dotenv import load_dotenv

# --- Page Configuration ---
st.set_page_config(
    page_title="Real-Time E-commerce Dashboard",
    page_icon="📊",
    layout="wide",
)

# --- Database Configuration ---
load_dotenv(os.path.join(os.path.dirname(__file__), ".env"))
PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "postgres")
PG_USER = os.getenv("POSTGRES_USER", "postgres")
PG_PASS = os.getenv("POSTGRES_PASSWORD")


# --- 1. Create Connection Engine ---
@st.cache_resource
def get_database_engine():
    encoded_pass = quote_plus(PG_PASS)
    db_url = f"postgresql://{PG_USER}:{encoded_pass}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    engine = create_engine(db_url)
    return engine


def run_query(query, params=None):
    engine = get_database_engine()
    try:
        with engine.connect() as conn:
            return pd.read_sql(query, conn, params=params)
    except Exception as e:
        st.error(f"Error running query: {e}")
        return pd.DataFrame()


# --- Sidebar Inputs (Filters) ---
st.sidebar.title("🔍 Filter Options")
st.sidebar.markdown("Enter details to filter specific charts:")
# Default country 'Germany' and product id '89607'
selected_country = st.sidebar.text_input("Country (for Store View):", value="Germany")
selected_product = st.sidebar.text_input("Product ID (for Hourly View):", value="89607")

# --- Main Title ---
st.title("⚡ Real-Time Spark Streaming Dashboard")
st.markdown("Data updates every **5 seconds** from the PostgreSQL.")

# --- Layout (Columns for Charts) ---
# Row 1
col1, col2 = st.columns(2)
with col1:
    ph_top_products = st.empty()
with col2:
    ph_top_countries = st.empty()

# Row 2
col3, col4 = st.columns(2)
with col3:
    ph_hourly_traffic = st.empty()
with col4:
    ph_browser_stats = st.empty()

# Row 3
col5, col6 = st.columns(2)
with col5:
    ph_top_referrers = st.empty()  # Top 5 Referrer URLs
with col6:
    ph_store_by_country = st.empty()  # Stores by Country

# Row 4 (Full Width)
ph_product_hourly = st.empty()  # Hourly view for specific Product ID

# --- Real-time Loop ---
while True:
    current_time = time.time()

    # 1. Top 10 Products
    sql_products = """
                   SELECT p.product_id, COUNT(f.view_count) as views
                   FROM fact_product_views f
                            JOIN dim_product p ON f.product_key = p.product_key
                            JOIN dim_date d ON f.date_key = d.date_key
                   WHERE d.full_date = CURRENT_DATE
                   GROUP BY p.product_id \
                   ORDER BY views DESC LIMIT 10 \
                   """
    df_prod = run_query(sql_products)
    with ph_top_products.container():
        st.subheader("🏆 Top 10 Products Today")
        if not df_prod.empty:
            st.bar_chart(df_prod.set_index("product_id"))
        else:
            st.info("Waiting for data...")

    # 2. Top Countries
    sql_country = """
                  SELECT l.country_name, COUNT(f.view_count) as views
                  FROM fact_product_views f
                           JOIN dim_location l ON f.location_key = l.location_key
                           JOIN dim_date d ON f.date_key = d.date_key
                  WHERE d.full_date = CURRENT_DATE
                  GROUP BY l.country_name \
                  ORDER BY views DESC LIMIT 10 \
                  """
    df_country = run_query(sql_country)
    with ph_top_countries.container():
        st.subheader("🌍 Top Visitor Countries")
        if not df_country.empty:
            fig = px.pie(df_country, values='views', names='country_name', hole=0.4)
            st.plotly_chart(fig, use_container_width=True, key=f"country_pie_{current_time}")
        else:
            st.info("Waiting for data...")

    # 3. Hourly Traffic (General)
    sql_hourly = """
                 SELECT f.view_hour, COUNT(f.view_count) as views
                 FROM fact_product_views f
                          JOIN dim_date d ON f.date_key = d.date_key
                 WHERE d.full_date = CURRENT_DATE
                 GROUP BY f.view_hour \
                 ORDER BY f.view_hour ASC \
                 """
    df_hourly = run_query(sql_hourly)
    with ph_hourly_traffic.container():
        st.subheader("⏰ General Traffic by Hour")
        if not df_hourly.empty:
            # Fill missing hours with 0 for better visualization
            all_hours = pd.DataFrame({'view_hour': range(24)})
            df_hourly = pd.merge(all_hours, df_hourly, on='view_hour', how='left').fillna(0)
            st.bar_chart(df_hourly.set_index("view_hour"))
        else:
            st.info("Waiting for data...")

    # 4. Browser Stats
    sql_browser = """
                  SELECT dev.browser, COUNT(f.view_count) as views
                  FROM fact_product_views f
                           JOIN dim_device dev ON f.device_key = dev.device_key
                           JOIN dim_date d ON f.date_key = d.date_key
                  WHERE d.full_date = CURRENT_DATE
                  GROUP BY dev.browser \
                  ORDER BY views DESC \
                  """
    df_browser = run_query(sql_browser)
    with ph_browser_stats.container():
        st.subheader("🌐 Browser Usage")
        if not df_browser.empty:
            st.dataframe(df_browser, use_container_width=True)
        else:
            st.info("Waiting for data...")

    # 5. Top 5 Referrer URL
    sql_referrer = """
                   SELECT r.referrer_url, COUNT(f.view_count) as views
                   FROM fact_product_views f
                            JOIN dim_referrer r ON f.referrer_key = r.referrer_key
                            JOIN dim_date d ON f.date_key = d.date_key
                   WHERE d.full_date = CURRENT_DATE
                     AND r.referrer_url IS NOT NULL \
                     AND r.referrer_url <> ''
                   GROUP BY r.referrer_url \
                   ORDER BY views DESC LIMIT 5 \
                   """
    df_ref = run_query(sql_referrer)
    with ph_top_referrers.container():
        st.subheader("🔗 Top 5 Referrer URLs")
        if not df_ref.empty:
            st.dataframe(df_ref, use_container_width=True, hide_index=True)
        else:
            st.info("Waiting for referrer data...")

    # 6. Store List by Country
    sql_store = """
                SELECT s.store_id, COUNT(f.view_count) as views
                FROM fact_product_views f
                         JOIN dim_store s ON f.store_key = s.store_key
                         JOIN dim_location l ON f.location_key = l.location_key
                         JOIN dim_date d ON f.date_key = d.date_key
                WHERE d.full_date = CURRENT_DATE
                  AND l.country_name = %(country)s
                GROUP BY s.store_id \
                ORDER BY views DESC \
                """
    df_store = run_query(sql_store, params={'country': selected_country})
    with ph_store_by_country.container():
        st.subheader(f"🏪 Stores in: {selected_country}")
        if not df_store.empty:
            st.bar_chart(df_store.set_index("store_id"))
        else:
            st.warning(f"No data found for country: {selected_country}")

    # 7. Hourly View for Specific Product
    sql_prod_hourly = """
                      SELECT f.view_hour, COUNT(f.view_count) as views
                      FROM fact_product_views f
                               JOIN dim_product p ON f.product_key = p.product_key
                               JOIN dim_date d ON f.date_key = d.date_key
                      WHERE d.full_date = CURRENT_DATE
                        AND p.product_id = %(pid)s
                      GROUP BY f.view_hour \
                      ORDER BY f.view_hour ASC \
                      """
    df_pid_hour = run_query(sql_prod_hourly, params={'pid': selected_product})
    with ph_product_hourly.container():
        st.divider()
        st.subheader(f"📈 Hourly Views for Product: {selected_product}")
        if not df_pid_hour.empty:
            # Fill missing hours
            all_hours = pd.DataFrame({'view_hour': range(24)})
            df_pid_hour = pd.merge(all_hours, df_pid_hour, on='view_hour', how='left').fillna(0)

            st.bar_chart(df_pid_hour.set_index("view_hour"))
        else:
            st.warning(f"No data found for Product ID: {selected_product}")

    time.sleep(5)