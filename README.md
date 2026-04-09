# Tarea 3 - Procesamiento de Datos con Apache Spark

Autor: Juan Jose Vivas Rivera  
Curso: Big Data  
Universidad Nacional Abierta y a Distancia – UNAD  
Año: 2026

## Descripción

Este proyecto realiza el análisis del mercado de reventa de iPhone en Estados Unidos durante el año 2026 utilizando herramientas de Big Data.

Se implementa procesamiento en batch con Apache Spark (PySpark) y simulación de procesamiento en tiempo real con Apache Kafka.

## Dataset

Archivo utilizado:

ecommerce_iphone_resale_market_intelligence_usa_2026.csv

Contiene información como:

- Modelo del dispositivo
- Precio
- Condición
- Estado
- Capacidad de almacenamiento

## Procesamiento en batch

Script:

batch_iphone_spark.py

Análisis realizados:

- Precio promedio por modelo
- Publicaciones por estado
- Precio promedio por condición
- Equipos Pro vs no Pro
- Análisis por capacidad

Ejecución:

```bash
python batch_iphone_spark.py

Procesamiento en tiempo real

Se utiliza Apache Kafka ejecutado con Docker.

Levantar servicios:

docker compose up -d

Crear topic:

docker exec -it kafka kafka-topics --create \
--topic iphone_topic \
--bootstrap-server localhost:9092 \
--partitions 1 \
--replication-factor 1

Producer:

python producer_iphone_kafka.py

```
