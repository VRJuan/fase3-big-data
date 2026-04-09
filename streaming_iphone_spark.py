from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StringType, DoubleType

spark = SparkSession.builder \
    .appName("Tarea3_iPhone_Streaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema = StructType() \
    .add("model_family", StringType()) \
    .add("price", DoubleType()) \
    .add("condition", StringType()) \
    .add("us_state", StringType()) \
    .add("storage_options_gb", StringType())

df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "iphone_topic") \
    .option("startingOffsets", "earliest") \
    .load()

df_values = df_kafka.selectExpr("CAST(value AS STRING) as json_value")

df_parsed = df_values.select(
    from_json(col("json_value"), schema).alias("data")
).select("data.*")

query = df_parsed.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", False) \
    .start()

query.awaitTermination()