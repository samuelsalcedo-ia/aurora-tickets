from pyspark.sql import SparkSession
import config

spark = SparkSession.builder.appName("Aurora_Check").getOrCreate()

df_curated = spark.read.parquet(f"{config.CURATED_ZONE}/clickstream_enriched")

print("\n--- VALORES DISTINTOS EN LA COLUMNA ACTION ---")
df_curated.select("action").distinct().show(truncate=False)
print("----------------------------------------------\n")

spark.stop()
