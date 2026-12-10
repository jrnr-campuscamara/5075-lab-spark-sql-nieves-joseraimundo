"""
streaming_enriquecido_sql.py - Enriquecimiento Stream-Static
Python solo para E/S; la lógica de negocio va en spark.sql().
"""
from pyspark.sql import SparkSession

KAFKA_BOOTSTRAP = "kafka:29092"
TOPIC           = "telemetria-sensores"
CATALOGO_PATH   = "hdfs://namenode:9000/datos/curated/resumen_rutas/"
OUTPUT_PATH     = "hdfs://namenode:9000/datos/alertas_enriquecidas/"
CHECKPOINT_PATH = "hdfs://namenode:9000/checkpoints/alertas_enriquecidas/"

spark = (SparkSession.builder
         .appName("StreamingAlertasEnriquecidas")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Tabla estática (batch)
spark.read.parquet(CATALOGO_PATH).createOrReplaceTempView("catalogo_rutas")

# Flujo desde Kafka
(spark.readStream
 .format("kafka")
 .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
 .option("subscribe", TOPIC)
 .option("startingOffsets", "earliest")
 .load()
 .createOrReplaceTempView("kafka_raw"))

# Parseo, filtro, LEFT JOIN, desviación y severidad
enriquecido_df = spark.sql("""
    WITH eventos AS (
        SELECT
            from_json(
                CAST(value AS STRING),
                'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP',
                map('timestampFormat', 'yyyy-MM-dd HH:mm:ss')
            )         AS datos,
            offset    AS kafka_offset,
            timestamp AS kafka_timestamp
        FROM kafka_raw
    ),
    alertas AS (
        SELECT datos.*, kafka_offset, kafka_timestamp
        FROM eventos
        WHERE datos.temperatura_c > 8.0
    )
    SELECT
        a.id_envio,
        a.id_ruta,
        c.zona,
        a.temperatura_c,
        c.temp_media_c,
        ROUND(a.temperatura_c - c.temp_media_c, 2) AS desviacion_c,
        CASE WHEN a.temperatura_c >= 12.0 THEN 'CRITICA' ELSE 'ALTA' END AS nivel_alerta,
        a.marca_tiempo,
        a.kafka_offset,
        a.kafka_timestamp
    FROM alertas AS a
    LEFT JOIN catalogo_rutas AS c
        ON a.id_ruta = c.id_ruta
""")

# Plan de Catalyst (evidencia E3)
enriquecido_df.explain(True)

query = (enriquecido_df.writeStream
         .queryName("alertas_enriquecidas")
         .format("parquet")
         .outputMode("append")
         .option("path", OUTPUT_PATH)
         .option("checkpointLocation", CHECKPOINT_PATH)
         .trigger(processingTime="10 seconds")
         .start())

# Espera a que se procese un micro-batch con datos y muestra su plan físico
import time
while not any(p["numInputRows"] > 0 for p in query.recentProgress):
    time.sleep(2)

print("===== PLAN DEL MICRO-BATCH =====")
query.explain(True)

query.awaitTermination()