-- 1. Lectura del CSV con esquema explícito
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw (
  id_envio STRING, id_ruta STRING, zona STRING, vehiculo_id STRING,
  producto STRING, temperatura_c DOUBLE, retraso_min INT, marca_tiempo TIMESTAMP
)
USING csv
OPTIONS (path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv', header 'true');

-- 2. Registros defectuosos a cuarentena
INSERT OVERWRITE DIRECTORY 'hdfs://namenode:9000/datos/cuarentena/batch_rechazados/'
USING parquet
SELECT *,
  CASE
    WHEN temperatura_c IS NULL AND retraso_min < 0 THEN 'MULTIPLE'
    WHEN temperatura_c IS NULL THEN 'TEMP_NULA'
    ELSE 'RETRASO_NEGATIVO'
  END AS motivo_rechazo
FROM telemetria_raw
WHERE temperatura_c IS NULL OR retraso_min < 0;

-- 3. KPI de calidad del dato
SELECT
  COUNT(*) AS total_leidos,
  COUNT(*) - COUNT_IF(temperatura_c IS NULL OR retraso_min < 0) AS validos,
  COUNT_IF(temperatura_c IS NULL OR retraso_min < 0) AS en_cuarentena,
  ROUND(100 * (COUNT(*) - COUNT_IF(temperatura_c IS NULL OR retraso_min < 0)) / COUNT(*), 2)
    AS pct_integridad
FROM telemetria_raw;