# config.py

STUDENT_ID = "samuel-salcedo"
BUCKET_URI = f"s3a://aurora-tickets-{STUDENT_ID}"

# Definición de las zonas del Data Lake
RAW_ZONE = f"{BUCKET_URI}/raw"
CURATED_ZONE = f"{BUCKET_URI}/curated"
ANALYTICS_ZONE = f"{BUCKET_URI}/analytics"
