-- =====================================================================
-- etl_logistica.sql — Fase 1: Pipeline Batch 100 % Spark SQL
-- Ejecución: spark-sql -f sql/etl_logistica.sql
-- =====================================================================

-- 1) Vista temporal sobre el CSV en bruto (capa Bronce) en HDFS
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
  path        'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
  header      'true',
  inferSchema 'true'
);

-- Comprobación: esquema inferido
DESCRIBE telemetria_raw;

-- Comprobación: calidad del dato en bruto
SELECT
  COUNT(*)                                          AS total_filas,
  SUM(CASE WHEN temperatura_c IS NULL THEN 1 ELSE 0 END) AS nulos_temperatura,
  SUM(CASE WHEN retraso_min < 0     THEN 1 ELSE 0 END) AS retrasos_negativos
FROM telemetria_raw;

-- 2) Tabla analítica (capa Plata/Oro) en Parquet, particionada por zona
CREATE TABLE IF NOT EXISTS resumen_rutas (
  id_ruta           STRING,
  total_envios      BIGINT,
  retraso_medio_min DOUBLE,
  temp_media_c      DOUBLE,
  zona              STRING
)
USING parquet
PARTITIONED BY (zona)
LOCATION 'hdfs://namenode:9000/datos/curated/resumen_rutas/';

-- Carga idempotente: limpieza + agregación (la columna de partición va al final)
INSERT OVERWRITE TABLE resumen_rutas
SELECT
  id_ruta,
  COUNT(*)                     AS total_envios,
  ROUND(AVG(retraso_min), 2)   AS retraso_medio_min,
  ROUND(AVG(temperatura_c), 2) AS temp_media_c,
  zona
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

-- Comprobación rápida de la carga
SELECT COUNT(*) AS grupos, SUM(total_envios) AS envios_validos FROM resumen_rutas;

-- 3) Plan de ejecución de la consulta de agregación (optimizador Catalyst)
EXPLAIN EXTENDED
SELECT
  id_ruta,
  zona,
  COUNT(*)                     AS total_envios,
  ROUND(AVG(retraso_min), 2)   AS retraso_medio_min,
  ROUND(AVG(temperatura_c), 2) AS temp_media_c
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

-- 4) Verificación de la tabla materializada
SHOW PARTITIONS resumen_rutas;

SELECT zona, id_ruta, total_envios, retraso_medio_min, temp_media_c
FROM resumen_rutas
ORDER BY zona, id_ruta;

-- Consulta sobre una sola partición (para ver partition pruning)
EXPLAIN
SELECT id_ruta, temp_media_c FROM resumen_rutas WHERE zona = 'Norte';