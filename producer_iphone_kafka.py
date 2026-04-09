import json
import time
import pandas as pd
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

df = pd.read_csv("ecommerce_iphone_resale_market_intelligence_usa_2026.csv")

# Seleccionar columnas útiles
df = df[["model_family", "price", "condition", "us_state", "storage_options_gb"]].dropna()

print("Enviando mensajes a Kafka...")

for _, row in df.head(20).iterrows():
    message = {
        "model_family": row["model_family"],
        "price": float(row["price"]),
        "condition": row["condition"],
        "us_state": row["us_state"],
        "storage_options_gb": row["storage_options_gb"]
    }
    producer.send("iphone_topic", value=message)
    print("Enviado:", message)
    time.sleep(1)

producer.flush()
print("Mensajes enviados correctamente.")