"""
streaming_alertas_sql.py — Fase 2: Structured Streaming desde Kafka
Patrón híbrido: Python solo para E/S (readStream / writeStream);
toda la lógica de negocio (parseo JSON + filtro de alertas) en spark.sql().
"""
from pyspark.sql import SparkSession

# --- Configuración ---------------------------------------------------------
KAFKA_BOOTSTRAP = "kafka:29092"          # listener interno de la red Docker
TOPIC           = "telemetria-sensores"
OUTPUT_PATH     = "hdfs://namenode:9000/datos/alertas_termicas/"
CHECKPOINT_PATH = "hdfs://namenode:9000/checkpoints/alertas_termicas/"

spark = (SparkSession.builder
         .appName("StreamingAlertasTermicas")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# --- 1) Lectura continua desde Kafka (única lógica en Python) --------------
kafka_df = (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", TOPIC)
            .option("startingOffsets", "earliest")
            .load())

# --- 2) Registro de la vista temporal sobre el stream ----------------------
kafka_df.createOrReplaceTempView("kafka_raw")

# --- 3) Lógica de negocio 100 % en Spark SQL --------------------------------
alertas_df = spark.sql("""
    SELECT
        datos.id_envio,
        datos.id_ruta,
        datos.temperatura_c,
        datos.marca_tiempo,
        k_offset    AS kafka_offset,
        k_timestamp AS kafka_timestamp
    FROM (
        SELECT
            from_json(
                CAST(value AS STRING),
                'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP',
                map('timestampFormat', 'yyyy-MM-dd HH:mm:ss')
            )          AS datos,
            offset     AS k_offset,
            timestamp  AS k_timestamp
        FROM kafka_raw
    ) AS eventos
    WHERE datos.temperatura_c > 8.0
""")

# --- 4) Escritura tolerante a fallos en HDFS (Parquet + checkpoint) --------
query = (alertas_df.writeStream
         .queryName("alertas_termicas")
         .format("parquet")
         .outputMode("append")
         .option("path", OUTPUT_PATH)
         .option("checkpointLocation", CHECKPOINT_PATH)
         .trigger(processingTime="10 seconds")
         .start())

query.awaitTermination()