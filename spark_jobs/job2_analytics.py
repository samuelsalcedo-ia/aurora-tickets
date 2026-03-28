from pyspark.sql import SparkSession
from pyspark.sql.functions import col, broadcast, rand, concat, lit, count, sum as _sum, desc

spark = SparkSession.builder \
    .appName("Job2_Analytics_Optimizado") \
    .getOrCreate()

path_s3 = "s3a://aurora-tickets-samuel-salcedo/curated"

df_clickstream = spark.read.parquet(f"{path_s3}/clickstream_enriched")
df_transacciones = spark.read.parquet(f"{path_s3}/transactions_clean")
df_catalogo_eventos = spark.read.csv("s3a://aurora-tickets-samuel-salcedo/raw/events.csv", header=True, inferSchema=True)

df_con_salt = df_clickstream.withColumn("salt", (rand() * 20).cast("int"))
df_ip_salted = df_con_salt.withColumn("ip_salt", concat(col("ip"), lit("_"), col("salt")))

df_agrupacion_parcial = df_ip_salted.groupBy("ip", "ip_salt").agg(count("*").alias("conteo_parcial"))

df_bots_detectados = df_agrupacion_parcial.groupBy("ip") \
    .agg(_sum("conteo_parcial").alias("total_eventos")) \
    .filter(col("total_eventos") > 50) 

df_funnel = df_clickstream.groupBy("action") \
    .agg(count("session_id").alias("total_usuarios")) \
    .orderBy(desc("total_usuarios"))

df_cruce_optimizado = df_transacciones.join(
    broadcast(df_catalogo_eventos), 
    on="event_id", 
    how="left"
)

df_ranking_rentabilidad = df_cruce_optimizado.groupBy("event_id") \
    .agg(_sum("amount").alias("rentabilidad_total")) \
    .orderBy(desc("rentabilidad_total"))

path_s3_output = "s3a://aurora-tickets-samuel-salcedo/analytics"

df_bots_detectados.write.mode("overwrite").parquet(f"{path_s3_output}/bots_detectados")
df_funnel.write.mode("overwrite").parquet(f"{path_s3_output}/funnel_conversion")
df_ranking_rentabilidad.write.mode("overwrite").parquet(f"{path_s3_output}/ranking_rentabilidad")

jdbc_url = "jdbc:mysql://aurora-db-instance.cxs4wiig4jvh.us-east-1.rds.amazonaws.com:3306/aurora_db"
db_properties = {
    "user": "admin",
    "password": "Aurora2026!",
    "driver": "com.mysql.cj.jdbc.Driver"
}

df_bots_detectados.write.jdbc(url=jdbc_url, table="metrics_anomalies", mode="overwrite", properties=db_properties)
df_funnel.write.jdbc(url=jdbc_url, table="metrics_funnel_daily", mode="overwrite", properties=db_properties)

df_ranking_rentabilidad = df_ranking_rentabilidad.fillna(0.0)
df_ranking_rentabilidad.write.jdbc(url=jdbc_url, table="metrics_event_rank", mode="overwrite", properties=db_properties)

print("Job finalizado con éxito.")
spark.stop()
