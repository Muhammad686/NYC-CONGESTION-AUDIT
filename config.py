# config.py

# NYC TLC Base URL for Parquet data
TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/"

# Required Columns for the unified schema
REQUIRED_COLUMNS = [
    'pickup_time', 'dropoff_time', 'pickup_loc', 
    'dropoff_loc', 'trip_distance', 'fare', 
    'total_amount', 'congestion_surcharge'
]

# Manhattan Zones South of 60th St (The Congestion Relief Zone)
CONGESTION_ZONE_IDS = [
    4, 12, 13, 24, 45, 48, 50, 68, 79, 87, 88, 90, 100, 107, 113, 114, 125, 
    137, 140, 141, 142, 143, 144, 148, 151, 158, 161, 162, 163, 164, 170, 
    186, 209, 211, 224, 229, 230, 231, 232, 233, 234, 236, 237, 238, 239, 
    246, 249, 261, 262, 263
]

# Directory mapping for your file structure
RAW_DIR = "data/raw/"
CLEAN_DIR = "data/cleaned/"
AGG_DIR = "data/aggregated/"
AUDIT_DIR = "data/audit_logs/"
REPORTS_DIR = "reports/"