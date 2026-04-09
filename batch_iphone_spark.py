import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, desc


os.environ.setdefault("PYSPARK_PYTHON", "python")
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", "python")

spark = SparkSession.builder \
    .appName("Tarea3_iPhone_Batch") \
    .getOrCreate()

print("=== CARGANDO DATASET ===")

df = spark.read.csv(
    "ecommerce_iphone_resale_market_intelligence_usa_2026.csv",
    header=True,
    inferSchema=True
)

print("=== ESQUEMA DEL DATASET ===")
df.printSchema()

print("=== PRIMEROS REGISTROS ===")
df.show(5, truncate=False)

# Limpieza básica
df_clean = df.dropna(subset=["title", "model_family", "condition", "price", "us_state"])

print("=== TOTAL DE REGISTROS LIMPIOS ===")
print(df_clean.count())

# 1. Precio promedio por modelo
print("\n=== PRECIO PROMEDIO POR MODELO ===")
df_clean.groupBy("model_family") \
    .agg(avg("price").alias("precio_promedio")) \
    .orderBy(desc("precio_promedio")) \
    .show(truncate=False)

# 2. Cantidad de publicaciones por estado
print("\n=== PUBLICACIONES POR ESTADO ===")
df_clean.groupBy("us_state") \
    .agg(count("*").alias("cantidad_publicaciones")) \
    .orderBy(desc("cantidad_publicaciones")) \
    .show(truncate=False)

# 3. Precio promedio por condición
print("\n=== PRECIO PROMEDIO POR CONDICION ===")
df_clean.groupBy("condition") \
    .agg(avg("price").alias("precio_promedio")) \
    .orderBy(desc("precio_promedio")) \
    .show(truncate=False)

# 4. Cantidad de equipos Pro vs no Pro
print("\n=== EQUIPOS PRO VS NO PRO ===")
df_clean.groupBy("is_pro") \
    .agg(count("*").alias("cantidad")) \
    .orderBy(desc("cantidad")) \
    .show(truncate=False)

# 5. Publicaciones por capacidad
print("\n=== PUBLICACIONES POR CAPACIDAD ===")
df_clean.groupBy("storage_options_gb") \
    .agg(count("*").alias("cantidad")) \
    .orderBy(desc("cantidad")) \
    .show(truncate=False)

# 6. Precio promedio por capacidad y condición
print("\n=== PRECIO PROMEDIO POR CAPACIDAD Y CONDICION ===")
df_clean.groupBy("storage_options_gb", "condition") \
    .agg(avg("price").alias("precio_promedio")) \
    .orderBy(desc("precio_promedio")) \
    .show(truncate=False)

print("=== FIN DEL PROCESAMIENTO BATCH ===")

spark.stop()