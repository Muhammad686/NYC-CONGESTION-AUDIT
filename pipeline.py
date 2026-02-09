import os
import requests
import pandas as pd
from bs4 import BeautifulSoup
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from config import *

def create_spark_session():
    """Big Data Stack: Mandatory Spark initialization for university assignment."""
    return SparkSession.builder \
        .appName("NYC_Congestion_Audit_2025") \
        .config("spark.driver.memory", "4g") \
        .getOrCreate()

# --- PHASE 1: SCHEMA UNIFIER ---
def get_unified_df(spark, file_path):
    """Standardizes Yellow and Green taxi schemas into the unified format."""
    df = spark.read.parquet(file_path)
    is_yellow = "yellow" in file_path.lower()
    
    prefix = "tpep" if is_yellow else "lpep"
    df = df.withColumnRenamed(f"{prefix}_pickup_datetime", "pickup_time") \
           .withColumnRenamed(f"{prefix}_dropoff_datetime", "dropoff_time") \
           .withColumnRenamed("PULocationID", "pickup_loc") \
           .withColumnRenamed("DOLocationID", "dropoff_loc")
    
    return df.select(
        "pickup_time", "dropoff_time", "pickup_loc", "dropoff_loc",
        "trip_distance", "fare_amount", "total_amount", "congestion_surcharge"
    )

# --- PHASE 1.2: THE GHOST TRIP FILTER (FIXED) ---
def run_ghost_audit(full_df):
    """Filters dirty data and saves the Audit Log for Deliverable #2."""
    print("--- Phase 1.2: Running Ghost Trip Audit...")
    
    # FIX: Intermediate 'timestamp' cast to handle TIMESTAMP_NTZ error
    full_df = full_df.withColumn("duration_sec", 
        (F.col("dropoff_time").cast("timestamp").cast("long") - 
         F.col("pickup_time").cast("timestamp").cast("long"))
    )
    
    full_df = full_df.withColumn("speed_mph", 
        (F.col("trip_distance") / (F.col("duration_sec") / 3600))
    )
    
    is_impossible = (F.col("speed_mph") > 65)
    is_teleporter = (F.col("duration_sec") < 60) & (F.col("fare_amount") > 20)
    is_stationary = (F.col("trip_distance") == 0) & (F.col("fare_amount") > 0)
    
    audit_log = full_df.filter(is_impossible | is_teleporter | is_stationary)
    clean_df = full_df.filter(~(is_impossible | is_teleporter | is_stationary))
    
    if not os.path.exists("data/audit_logs"): os.makedirs("data/audit_logs")
    audit_log.limit(5000).toPandas().to_csv("data/audit_logs/fraud_audit_log.csv", index=False)
    return clean_df

# --- PHASE 2 & 3: ANALYTICS & AGGREGATIONS ---
def run_analytics_and_agg(df_clean):
    """Generates small CSVs for the Streamlit Dashboard."""
    print("--- Phase 2 & 3: Running Analytics & Aggregations...")
    if not os.makedirs("data/aggregated", exist_ok=True): pass

    # Leakage Audit
    entering = df_clean.filter((~F.col("pickup_loc").isin(CONGESTION_ZONE_IDS)) & 
                                (F.col("dropoff_loc").isin(CONGESTION_ZONE_IDS)))
    leakage = entering.filter(F.col("congestion_surcharge") == 0)
    leakage.groupBy("pickup_loc").count().orderBy(F.desc("count")).limit(3).toPandas().to_csv("data/aggregated/leakage_report.csv", index=False)

    # Velocity Heatmap
    df_clean.withColumn("hour", F.hour("pickup_time")) \
            .withColumn("day_of_week", F.date_format("pickup_time", "E")) \
            .groupBy("day_of_week", "hour").agg(F.avg("speed_mph").alias("avg_speed")) \
            .toPandas().to_csv("data/aggregated/velocity_heatmap.csv", index=False)

    # Tip Economics
    df_clean.withColumn("month", F.month("pickup_time")) \
            .groupBy("month").agg(F.avg("congestion_surcharge").alias("avg_toll"), 
                                 (F.avg("total_amount") - F.avg("fare_amount")).alias("avg_tip")) \
            .toPandas().to_csv("data/aggregated/tip_economics.csv", index=False)

# --- PHASE 4: THE RAIN TAX ---
def calculate_rain_elasticity(df_clean):
    """Calculates Rain Elasticity Score using Open-Meteo API."""
    print("--- Phase 4: Calculating Rain Elasticity...")
    url = "https://archive-api.open-meteo.com/v1/archive?latitude=40.78&longitude=-73.96&start_date=2025-01-01&end_date=2025-12-31&daily=precipitation_sum&timezone=America%2FNew_York"
    w_data = requests.get(url).json()['daily']
    w_df = pd.DataFrame(w_data).rename(columns={'time': 'date', 'precipitation_sum': 'prcp'})
    
    daily_trips = df_clean.groupBy(F.to_date("pickup_time").alias("date")).count().toPandas()
    daily_trips['date'] = daily_trips['date'].astype(str)
    
    merged = pd.merge(daily_trips, w_df, on='date')
    score = merged['count'].corr(merged['prcp'])
    print(f"--- 2025 Rain Elasticity Score: {score:.4f}")
    merged.to_csv("data/aggregated/weather_elasticity.csv", index=False)

# --- MASTER EXECUTION ---
def main():
    spark = create_spark_session()
    raw_path = "data/raw/"
    
    # Locate available 2025 telemetry
    all_files = [os.path.join(raw_path, f) for f in os.listdir(raw_path) if "2025" in f and f.endswith(".parquet")]
    
    if not all_files:
        print("!!! ERROR: No 2025 files found. Execution halted.")
        return

    # Unify Schema
    dfs = [get_unified_df(spark, f) for f in all_files]
    full_df = dfs[0]
    for next_df in dfs[1:]:
        full_df = full_df.union(next_df)

    # STRICT REQUIREMENT: Missing Data Handling with PATH Safety
    dec_25_exists = any("2025-12" in f for f in all_files)
    if not dec_25_exists:
        print("--- ACTION: Dec 2025 Missing. Checking for baselines...")
        p23 = os.path.join(raw_path, "yellow_tripdata_2023-12.parquet")
        p24 = os.path.join(raw_path, "yellow_tripdata_2024-12.parquet")
        
        if os.path.exists(p23) and os.path.exists(p24):
            dec_23 = get_unified_df(spark, p23).sample(0.3)
            dec_24 = get_unified_df(spark, p24).sample(0.7)
            full_df = full_df.union(dec_23).union(dec_24)
            print("--- SUCCESS: Dec 2025 imputed (30/70 rule).")
        else:
            print("--- WARNING: Baseline files not found. Proceeding without Dec imputation.")

    # Execute Pipeline
    clean_df = run_ghost_audit(full_df)
    run_analytics_and_agg(clean_df)
    calculate_rain_elasticity(clean_df)
    
    print("--- SUCCESS: Pipeline complete. Submit results today!")
    spark.stop()

if __name__ == "__main__":
    main()