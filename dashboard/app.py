import streamlit as st
import pandas as pd
import plotly.express as px
import os

# Configuration matching your pipeline output
AGG_PATH = "data/aggregated/"

st.set_page_config(page_title="NYC 2025 Congestion Audit", layout="wide")
st.title(" 2025 Manhattan Congestion Relief Zone Audit")
st.markdown("---")

# Navigation Tabs as per Phase 3 & 4 Requirements
tab1, tab2, tab3, tab4 = st.tabs([
    "📍 Geospatial Audit", 
    "📈 Velocity Trends", 
    "💰 Economic Impact", 
    "🌧️ Phase 4: Rain Tax"
])

# --- TAB 1: GEOSPATIAL AUDIT (LEAKAGE) ---
with tab1:
    st.header("Surcharge Leakage Analysis")
    st.info("Top 3 locations where trips entered the zone without paying the required surcharge.")
    
    file_path = f"{AGG_PATH}leakage_report.csv"
    if os.path.exists(file_path):
        leak_df = pd.read_csv(file_path)
        # FIX: Using 'pickup_loc' instead of 'PULocationID' to match unified schema
        fig_leak = px.bar(leak_df, x='pickup_loc', y='count', 
                          labels={'pickup_loc': 'Location ID', 'count': 'Unpaid Trips'},
                          title="Revenue Leakage: Top 3 Outer-Borough Origins",
                          color_discrete_sequence=['#FF4B4B'])
        st.plotly_chart(fig_leak, use_container_width=True)
    else:
        st.warning("No leakage data found. Please run pipeline.py first.")

# --- TAB 2: VELOCITY TRENDS ---
with tab2:
    st.header("Congestion Velocity Heatmap")
    st.info("Comparing average speeds across hours of the day to detect traffic relief.")
    
    file_path = f"{AGG_PATH}velocity_heatmap.csv"
    if os.path.exists(file_path):
        vel_df = pd.read_csv(file_path)
        fig_vel = px.line(vel_df, x='hour', y='avg_speed', color='day_of_week',
                         labels={'hour': 'Hour of Day (0-23)', 'avg_speed': 'Speed (MPH)'},
                         title="2025 Traffic Velocity by Day of Week")
        st.plotly_chart(fig_vel, use_container_width=True)
    else:
        st.warning("No velocity data found.")

# --- TAB 3: ECONOMIC IMPACT ---
with tab3:
    st.header("Tip vs. Surcharge Economics")
    st.info("Analyzing if higher tolls 'crowded out' driver tips throughout 2025.")
    
    file_path = f"{AGG_PATH}tip_economics.csv"
    if os.path.exists(file_path):
        econ_df = pd.read_csv(file_path)
        fig_econ = px.scatter(econ_df, x='avg_toll', y='avg_tip', 
                             size='month', hover_name='month',
                             labels={'avg_toll': 'Average Surcharge ($)', 'avg_tip': 'Average Driver Tip ($)'},
                             title="Monthly Economic Impact Analysis")
        st.plotly_chart(fig_econ, use_container_width=True)
    else:
        st.warning("No economic data found.")

# --- TAB 4: RAIN TAX ELASTICITY ---
with tab4:
    st.header("Phase 4: Rain Elasticity of Demand")
    st.info("Measuring the correlation between precipitation and taxi demand.")
    
    file_path = f"{AGG_PATH}weather_elasticity.csv"
    if os.path.exists(file_path):
        w_df = pd.read_csv(file_path)
        fig_rain = px.scatter(w_df, x='prcp', y='count', trendline="ols",
                             labels={'prcp': 'Daily Precipitation (mm)', 'count': 'Daily Trip Volume'},
                             title="Rain Elasticity Model: 2025 NYC Telemetry")
        st.plotly_chart(fig_rain, use_container_width=True)
    else:
        st.warning("No weather data found.")