from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date
import config

print("--- Inicializando Spark Session ---")
spark = SparkSession.builder \
    .appName("Aurora_Job1_Curated") \
    .getOrCreate()

print("--- 1. Leyendo datos desde S3 (RAW) ---")
# Leemos los logs de navegación y los datos de negocio
df_clickstream = spark.read.json(f"{config.RAW_ZONE}/aurora_clickstream.jsonl")
df_events = spark.read.csv(f"{config.RAW_ZONE}/events.csv", header=True, inferSchema=True)
df_transactions = spark.read.csv(f"{config.RAW_ZONE}/transactions.csv", header=True, inferSchema=True)

print("--- 2. Limpieza básica y Curación ---")
# Filtramos eventos sin ID/fecha y borramos duplicados exactos del clickstream
df_clickstream_clean = df_clickstream.dropna(subset=["event_id", "dt", "action"]).dropDuplicates()

# Limpiamos el catálogo de eventos (evitar nulos en la Primary Key)
df_events_clean = df_events.dropna(subset=["event_id"]).dropDuplicates(["event_id"])

# Limpiamos transacciones (quitamos compras huérfanas sin sesión o evento)
df_transactions_clean = df_transactions.dropna(subset=["session_id", "event_id"])

print("--- 3. Enriqueciendo datos (Join) ---")
# Unimos el log de usuario con los detalles del concierto
df_curated = df_clickstream_clean.join(df_events_clean, "event_id", "left")

print("--- 4. Escribiendo en S3 (CURATED) ---")
# Particionamos obligatoriamente por fecha (dt) Y una dimensión extra (action)
df_curated.write \
    .mode("overwrite") \
    .partitionBy("dt", "action") \
    .parquet(f"{config.CURATED_ZONE}/clickstream_enriched")

# Guardamos también las transacciones limpias para usarlas en el Job 2
df_transactions_clean.write \
    .mode("overwrite") \
    .parquet(f"{config.CURATED_ZONE}/transactions_clean")

print("--- ¡Job 1 finalizado con éxito! ---")
spark.stop()
