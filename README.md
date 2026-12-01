# Pipeline Unificado de Datos con Spark SQL
### ETL Batch en HDFS y Alertas en Streaming desde Apache Kafka

**Módulo 5075 – Big Data Aplicado (IABD)** · Laboratorio AEE
**Autor:** Jose Raimundo Nieves Rosa

Plataforma de datos para una operadora logística farmacéutica de cadena de frío, desplegada sobre un clúster contenedorizado (HDFS + Apache Kafka + Apache Spark). Un mismo motor (Spark) y un mismo lenguaje (SQL) resuelven dos escenarios:

| Capa | Qué hace | Fichero |
|---|---|---|
| **Batch** (100 % Spark SQL) | Limpia el CSV histórico de HDFS, agrega métricas por ruta y zona y materializa una tabla Parquet particionada por `zona` | `sql/etl_logistica.sql` |
| **Streaming** (patrón híbrido) | Lee eventos JSON de Kafka, detecta envíos con temperatura > 8,0 °C y persiste las alertas en HDFS con checkpointing | `src/streaming_alertas_sql.py` |

---

## 1. Estructura del repositorio

```
5075-lab-spark-sql-nieves-joseraimundo/
├── .gitignore                    # Excluye metastore_db/, spark-warehouse/, logs, checkpoints, caché
├── README.md                     # Esta guía
├── docker-compose.yml            # Clúster: HDFS, Kafka (KRaft), Spark Master/Worker (+ DWH, no usado aquí)
├── hadoop.env                    # Configuración de HDFS para las imágenes bde2020
├── lab-data/
│   └── telemetria_envios.csv     # Dataset de entrada (500 registros)
├── sql/
│   └── etl_logistica.sql         # Fase 1 – ETL batch 100 % Spark SQL
├── src/
│   └── streaming_alertas_sql.py  # Fase 2 – Structured Streaming Kafka + spark.sql()
└── docs/
    ├── salida_etl.txt            # Salida completa del ETL (esquema, EXPLAIN EXTENDED, tabla)
    └── informe_evidencias.pdf    # Informe técnico con capturas comentadas (E1–E5)
```

## 2. Requisitos

- Docker Desktop con al menos 4 CPU y 8 GB de RAM asignados.
- Puertos libres en el host: `8080`, `8081`, `7077`, `4040`, `50070`, `9000`, `9092`.
- Conexión a Internet la primera vez (descarga de imágenes y del conector `spark-sql-kafka`).

Versiones utilizadas: **Apache Spark 3.5.3** (Scala 2.12), **Hadoop 3.2.1**, **Apache Kafka 4.3.1** (modo KRaft, sin ZooKeeper).

## 3. Cambios sobre el `docker-compose.yml` original

| Cambio | Motivo |
|---|---|
| `spark-master` → puerto `"4040:4040"` | Acceder a la Spark Web UI de la aplicación activa desde el host (Fase 3) |
| `spark-master` → volúmenes `./sql:/opt/lab/sql` y `./src:/opt/lab/src` | Ejecutar los scripts del repositorio dentro del contenedor sin copiarlos |

---

## 4. Fase 0 – Despliegue e ingesta inicial en HDFS

> Todos los comandos se ejecutan en PowerShell desde la raíz del repositorio.

```powershell
# 4.1 Levantar el clúster
docker compose up -d
docker ps
```

Comprobaciones:
- Spark Master UI → http://localhost:8080 (1 Worker en estado *ALIVE*)
- HDFS NameNode UI → http://localhost:50070 (1 *Live Node*)
- Kafka → `docker logs kafka --tail 20` (`Kafka Server started`)

```powershell
# 4.2 Esperar a que HDFS salga de safe mode
docker exec namenode hdfs dfsadmin -safemode get

# 4.3 Estructura de directorios (Bronce / Plata-Oro / Streaming / Checkpoints)
docker exec namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas

# 4.4 Permisos: Spark escribe como usuario 'spark' y las carpetas son de 'root'
docker exec namenode hdfs dfs -chmod -R 777 /datos /checkpoints

# 4.5 Subida del dataset a la capa Bronce
docker exec namenode hdfs dfs -put -f /lab-data/telemetria_envios.csv /datos/raw/

# 4.6 Verificación
docker exec namenode hdfs dfs -ls -R /datos /checkpoints
docker exec namenode sh -c "hdfs dfs -cat /datos/raw/telemetria_envios.csv | wc -l"   # 501 (500 + cabecera)
```

---

## 5. Fase 1 – Pipeline Batch 100 % Spark SQL

El script `sql/etl_logistica.sql` realiza, en este orden:

1. **Vista temporal** `telemetria_raw` sobre el CSV de HDFS (`header 'true'`, `inferSchema 'true'`) y comprobaciones de calidad.
2. **Tabla `resumen_rutas`** en Parquet, `PARTITIONED BY (zona)`, en `hdfs://namenode:9000/datos/curated/resumen_rutas/`. Excluye filas con `temperatura_c IS NULL` o `retraso_min < 0` y agrega por `id_ruta, zona`: `total_envios`, `retraso_medio_min` y `temp_media_c` (ambas con `ROUND(..., 2)`).
3. **`EXPLAIN EXTENDED`** de la consulta de agregación.
4. **Verificación**: `SHOW PARTITIONS`, consulta de comprobación y `EXPLAIN` filtrando por una zona (partition pruning).

**Decisión de diseño:** la tabla se crea con `CREATE TABLE IF NOT EXISTS` y se carga con `INSERT OVERWRITE`, en lugar de `CREATE TABLE ... AS SELECT`. Así el script es **idempotente**: se puede ejecutar varias veces sin fallar por "directorio no vacío" y sin duplicar datos.

```powershell
# Ejecución contra el clúster, guardando los resultados en docs/salida_etl.txt
docker exec spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -f /opt/lab/sql/etl_logistica.sql | Out-File -Encoding utf8 docs\salida_etl.txt

# Verificación de particiones y ficheros Parquet en HDFS
docker exec namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/
```

### Resultados obtenidos

| Métrica | Valor |
|---|---|
| Filas en el CSV | 500 |
| Temperatura nula | 30 |
| Retraso negativo | 21 (1 fila tiene ambos defectos) |
| **Filas válidas tras la limpieza** | **450** |
| Grupos `(id_ruta, zona)` | 13 |
| Particiones generadas | 5 (`zona=Centro`, `Este`, `Norte`, `Oeste`, `Sur`), un `.snappy.parquet` cada una + `_SUCCESS` |

Salida completa (esquema, planes y tabla): [`docs/salida_etl.txt`](docs/salida_etl.txt).

### Optimizaciones aplicadas por Catalyst (resumen del `EXPLAIN EXTENDED`)

- **Column pruning:** el *Optimized Logical Plan* añade un `Project` con solo 4 de las 8 columnas, y el `FileScan` lee `ReadSchema: struct<id_ruta, zona, temperatura_c, retraso_min>`.
- **Filter pushdown:** `PushedFilters: [IsNotNull(retraso_min), IsNotNull(temperatura_c), GreaterThanOrEqual(retraso_min,0)]`. El filtro se aplica en la fuente, al parsear el CSV.
- **Inferencia de predicados:** Catalyst añade `isnotnull(retraso_min)`, que no está en la consulta original, deducido de `retraso_min >= 0`.
- **Agregación en dos fases:** `HashAggregate` parcial → `Exchange hashpartitioning(id_ruta, zona, 200)` (shuffle) → `HashAggregate` final.
- **Partition pruning sobre Parquet:** al filtrar `resumen_rutas` por `zona = 'Norte'`, el plan muestra `PartitionFilters: [(zona = Norte)]`, lee solo `.../zona=Norte` y únicamente 2 columnas, con lectura vectorizada (`Batched: true`).

---

## 6. Fase 2 – Streaming desde Kafka con el patrón híbrido `spark.sql()`

### 6.1 Crear el topic

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --topic telemetria-sensores --partitions 1 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic telemetria-sensores
```

### 6.2 Diseño del script `src/streaming_alertas_sql.py`

| Responsabilidad | Dónde |
|---|---|
| Lectura continua de Kafka (`spark.readStream.format("kafka")`) | Python |
| Registro de la vista `kafka_raw` (`createOrReplaceTempView`) | Python |
| `CAST(value AS STRING)` + `from_json` con esquema DDL explícito + filtro `temperatura_c > 8.0` | **`spark.sql()`** |
| Escritura Parquet en modo `append`, `checkpointLocation` en HDFS, `trigger(processingTime="10 seconds")` | Python |

Esquema DDL: `id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP`, con la opción `timestampFormat = 'yyyy-MM-dd HH:mm:ss'` para que la fecha no llegue a `NULL`.

La salida incluye también `kafka_offset` y `kafka_timestamp`, que permiten demostrar la ausencia de duplicados en la prueba de resiliencia.

### 6.3 Lanzamiento

```powershell
docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/.ivy2 /opt/lab/src/streaming_alertas_sql.py
```

- `--packages` añade el conector oficial `spark-sql-kafka-0-10` en la misma versión que Spark (3.5.3, Scala 2.12).
- `--conf spark.jars.ivy=/tmp/.ivy2` es necesario porque el usuario `spark` del contenedor no tiene un directorio personal donde guardar la caché de Ivy.

### 6.4 Mensajes de prueba (productor de consola)

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic telemetria-sensores
```

```json
{"id_envio":"ENV-9001","id_ruta":"RUTA-N01","temperatura_c":4.5,"marca_tiempo":"2026-12-01 18:00:00"}
{"id_envio":"ENV-9002","id_ruta":"RUTA-S02","temperatura_c":9.3,"marca_tiempo":"2026-12-01 18:00:10"}
{"id_envio":"ENV-9003","id_ruta":"RUTA-C01","temperatura_c":6.1,"marca_tiempo":"2026-12-01 18:00:20"}
{"id_envio":"ENV-9004","id_ruta":"RUTA-O02","temperatura_c":11.7,"marca_tiempo":"2026-12-01 18:00:30"}
{"id_envio":"ENV-9005","id_ruta":"RUTA-E01","temperatura_c":8.0,"marca_tiempo":"2026-12-01 18:00:40"}
{"id_envio":"ENV-9006","id_ruta":"RUTA-N03","temperatura_c":12.4,"marca_tiempo":"2026-12-01 18:00:50"}
```

ENV-9005 (exactamente 8,0 °C) es un **caso borde intencionado**: el filtro es estricto (`> 8.0`), así que no genera alerta.

```powershell
# Kafka recibió los 6 mensajes
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic telemetria-sensores --from-beginning --max-messages 6

# Ficheros generados por el sink
docker exec namenode hdfs dfs -ls -R /datos/alertas_termicas

# Contenido (modo local: el streaming ocupa los cores del worker)
docker exec spark-master /opt/spark/bin/spark-sql -e 'SELECT * FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas/` ORDER BY kafka_offset'
```

**Resultado:** 6 mensajes en Kafka → **3 alertas en HDFS** (ENV-9002, ENV-9004 y ENV-9006; offsets 1, 3 y 5).

### 6.5 Prueba de resiliencia (checkpointing)

| Paso | Acción | Resultado |
|---|---|---|
| 1 | Estado del checkpoint antes de la parada (`hdfs dfs -cat .../offsets/3`) | Batches 0–3 confirmados; siguiente offset a leer: `{"telemetria-sensores":{"0":6}}` |
| 2 | Parada del streaming con `Ctrl+C` | La Web UI 4040 deja de responder |
| 3 | Envío de 2 alertas con Spark parado (ENV-9007 a 10,6 °C y ENV-9008 a 13,1 °C) | Quedan en Kafka con offsets 6 y 7 |
| 4 | Consulta de HDFS con Spark parado | Siguen 3 alertas: nadie ha procesado los mensajes nuevos |
| 5 | Relanzamiento con el mismo `spark-submit` | Spark lee el checkpoint e ignora `startingOffsets = earliest` |
| 6 | Consulta de HDFS tras el reinicio | **5 alertas** (offsets 1, 3, 5, 6 y 7) |
| 7 | `GROUP BY kafka_offset HAVING COUNT(*) > 1` | **0 filas**; `COUNT(*) = COUNT(DISTINCT kafka_offset) = 5` |
| 8 | Checkpoint tras el reinicio | Nuevo batch 4; siguiente offset: `{"telemetria-sensores":{"0":8}}` |
| 9 | Pestaña *Structured Streaming* de la Web UI | Mismo `ID` de consulta (`7a8887b7-…`), `Run ID` nuevo |

```powershell
docker exec namenode hdfs dfs -ls /checkpoints/alertas_termicas/offsets /checkpoints/alertas_termicas/commits
docker exec namenode hdfs dfs -cat /checkpoints/alertas_termicas/offsets/4
docker exec spark-master /opt/spark/bin/spark-sql -e 'SELECT kafka_offset, COUNT(*) AS veces FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas/` GROUP BY kafka_offset HAVING COUNT(*) > 1'
docker exec spark-master /opt/spark/bin/spark-sql -e 'SELECT COUNT(*) AS total_filas, COUNT(DISTINCT kafka_offset) AS offsets_distintos FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas/`'
```

---

## 7. Fase 3 – Auditoría en la Spark Web UI

La UI del puerto 4040 solo existe mientras la aplicación está activa, así que se abre `spark-sql` en modo interactivo, cargando el script como inicialización:

```powershell
docker exec -it spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -i /opt/lab/sql/etl_logistica.sql
```

En el prompt `spark-sql (default)>` se relanza la consulta de agregación y se inspecciona http://localhost:4040:

- **DAG Visualization:** con AQE, la consulta genera dos jobs. El primero (Stage 15: `Scan csv → WholeStageCodegen → Exchange`) escribe el shuffle. El segundo muestra esa etapa como *skipped* y una nueva (Stage 17: `AQEShuffleRead → WholeStageCodegen → mapPartitionsInternal`). **El shuffle lo provoca el `GROUP BY id_ruta, zona`.**
- **Métricas observadas:**
  - Stage 15: Input 35,3 KiB / **450 registros** (el pushdown descarta las 50 filas inválidas durante el parseo), Shuffle Write **1402 B / 13 registros**, localidad `ANY`.
  - Stage 17: Shuffle Read **1402 B / 13 registros**, localidad `NODE_LOCAL`.
  - Una sola tarea por etapa: AQE fusiona las 200 particiones de shuffle en 1.
- **Event Timeline:** el *Scheduler Delay* y la *Task Deserialization* ocupan una parte importante de cada tarea (hasta casi la mitad en el Stage 17) frente al *Executor Computing Time*.

---

## 8. Conclusiones técnicas

1. **Un motor y un lenguaje para batch y streaming.** La lógica de negocio (limpieza, parseo y filtrado) se expresa en SQL en ambos casos. En streaming, Python queda reducido a la entrada y salida (`readStream`/`writeStream`).
2. **Catalyst optimiza sin intervención manual:** poda de columnas, empuje de filtros, inferencia de predicados y agregación parcial antes del shuffle. Con esta última, solo viajan 1,4 KB por la red en lugar de 450 filas.
3. **El formato importa.** Sobre CSV, el pushdown y el pruning ahorran parseo, pero hay que leer el fichero entero. Sobre Parquet particionado, Spark lee solo la carpeta de la zona y las columnas necesarias, con lectura vectorizada. Por eso la capa curada se guarda en Parquet particionado por `zona`.
4. **AQE adapta el plan en ejecución:** las 200 particiones de shuffle previstas se reducen a 1, lo que evita tareas vacías y ficheros pequeños en HDFS (un solo `.parquet` por partición).
5. **Tolerancia a fallos con garantía exactly-once.** El checkpoint en HDFS (`offsets/` como *write-ahead log* y `commits/`), junto con el registro `_spark_metadata` del sink, permitió recuperar los mensajes recibidos durante la caída sin pérdidas ni duplicados.
6. **Para volúmenes pequeños, el coste fijo de la distribución es visible:** la planificación y la deserialización de tareas pesan tanto como el cómputo. Spark compensa a partir de volúmenes mucho mayores.

## 9. Incidencias encontradas y solución

| Incidencia | Causa | Solución |
|---|---|---|
| `Conflict. The container name "/namenode" is already in use` | Contenedores de prácticas anteriores con el mismo `container_name` | `docker rm -f namenode datanode kafka spark-master postgres-dwh` |
| Riesgo de `Permission denied` al escribir en HDFS | Carpetas creadas por `root`; Spark escribe como `spark` | `hdfs dfs -chmod -R 777 /datos /checkpoints` |
| Error de Ivy al resolver `--packages` | El usuario `spark` no tiene un directorio personal escribible | `--conf spark.jars.ivy=/tmp/.ivy2` |
| `marca_tiempo` a `NULL` en `from_json` | El formato por defecto espera ISO 8601 con `T` | `map('timestampFormat', 'yyyy-MM-dd HH:mm:ss')` |
| `SparkUI could not bind on port 4040` | El streaming ya ocupa el 4040 | Spark usa el 4041 automáticamente; las consultas de verificación se lanzan en modo local |
| Trazas `Py4JError` al parar con `Ctrl+C` | Cierre abrupto del puente Python–JVM | Comportamiento esperado; no afecta al checkpoint |

## 10. Referencias

[1] The Apache Software Foundation, "Spark SQL, DataFrames and Datasets Guide," *Apache Spark 3.5.3 Documentation*. [Online]. Available: https://spark.apache.org/docs/3.5.3/sql-programming-guide.html

[2] The Apache Software Foundation, "EXPLAIN," *Spark SQL Reference, Apache Spark 3.5.3 Documentation*. [Online]. Available: https://spark.apache.org/docs/3.5.3/sql-ref-syntax-qry-explain.html

[3] The Apache Software Foundation, "Structured Streaming Programming Guide," *Apache Spark 3.5.3 Documentation*. [Online]. Available: https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html

[4] The Apache Software Foundation, "Structured Streaming + Kafka Integration Guide (Kafka broker version 0.10.0 or higher)," *Apache Spark 3.5.3 Documentation*. [Online]. Available: https://spark.apache.org/docs/3.5.3/structured-streaming-kafka-integration.html

[5] The Apache Software Foundation, "Web UI," *Apache Spark 3.5.3 Documentation*. [Online]. Available: https://spark.apache.org/docs/3.5.3/web-ui.html

[6] The Apache Software Foundation, "Apache Kafka Documentation." [Online]. Available: https://kafka.apache.org/documentation/
