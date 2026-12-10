# Refuerzo Spark SQL: cuarentena, join Stream-Static y optimización

**Pareja:** Jose Raimundo Nieves y Mario Moreno · **Módulo:** Big Data Aplicado (IABD) · **Fecha:** 10/12/2026

## Cómo reproducirlo

Con el clúster levantado (`docker compose up -d`) y los datos de la práctica anterior en HDFS:

```powershell
# Directorios y permisos
docker compose exec namenode hdfs dfs -mkdir -p /datos/cuarentena/batch_rechazados/ /datos/alertas_enriquecidas/ /checkpoints/alertas_enriquecidas/
docker compose exec namenode hdfs dfs -chown -R spark /datos/cuarentena /datos/alertas_enriquecidas /checkpoints/alertas_enriquecidas

# Bloque 1
docker compose cp sql/auditoria_calidad.sql spark-master:/tmp/auditoria_calidad.sql
docker compose exec spark-master /opt/spark/bin/spark-sql -f /tmp/auditoria_calidad.sql

# Bloque 2 (los eventos de prueba se envían con kafka-console-producer)
docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/.ivy2 /opt/lab/src/streaming_enriquecido_sql.py
```

## E1. Cuarentena e integridad

Script: [`sql/auditoria_calidad.sql`](sql/auditoria_calidad.sql)

| Leídos | Válidos | En cuarentena | Integridad |
|---|---|---|---|
| 500 | 450 | 50 | 90,00 % |

Motivos: `TEMP_NULA` 29, `RETRASO_NEGATIVO` 20, `MULTIPLE` 1.

![Cuarentena y KPI de integridad](evidencias/E1.png)

## E2. Enriquecimiento Stream-Static

Script: [`src/streaming_enriquecido_sql.py`](src/streaming_enriquecido_sql.py)

El `LEFT JOIN` conserva la alerta de la ruta inexistente `RUTA-X99`, con `zona` y `desviacion_c` a `NULL`. El evento de 5,0 °C se descarta por el filtro. Cada evento aparece dos veces porque enviamos el lote de prueba dos veces (offsets 8–13 y 14–19).

![Alertas enriquecidas](evidencias/E2.png)

## E3. Auditoría de join y shuffle

Plan físico del micro-batch (extracto; completo en [`evidencias/e3_plan.txt`](evidencias/e3_plan.txt)):

```text
*(2) BroadcastHashJoin [id_ruta#38], [id_ruta#0], LeftOuter, BuildRight, false
:- *(2) Project [...]            <- flujo de Kafka
+- BroadcastExchange HashedRelationBroadcastMode(...)
   +- ... FileScan parquet       <- catalogo_rutas
```

![Grafo del join en la Web UI](evidencias/E3_sql.png)
![Stages en la Web UI](evidencias/E3_stages.png)

### ¿Ha aplicado Catalyst un BroadcastHashJoin automáticamente?

Sí, sin ningún *hint*. `catalogo_rutas` tiene solo 13 filas y su tamaño estimado queda por debajo de `spark.sql.autoBroadcastJoinThreshold` (10 MB por defecto) [1]. Spark envía la tabla pequeña a los ejecutores (`BuildRight`) y cada fila del flujo busca su ruta en una tabla hash en memoria.

Es preferible a un `SortMergeJoin` porque este tendría que repartir ambos lados por `id_ruta` (shuffle) y ordenarlos en cada micro-batch [1], lo que añade red, disco y latencia de forma repetida. El broadcast tiene su propio coste (copiar el catálogo), pero es muy pequeño con una tabla de este tamaño. Dejaría de ser adecuado si la tabla creciera tanto que no cupiera con holgura en memoria.

`explain(True)` antes de arrancar el stream solo mostró los planes lógicos iniciales; el plan físico lo obtuvimos con `query.explain(True)` tras procesar un micro-batch [2].

### Comparación con la práctica anterior

| Métrica | Práctica anterior (batch, `GROUP BY`) | Refuerzo (streaming, `LEFT JOIN`) |
|---|---|---|
| Stages ejecutados en la consulta | 2 (más 1 *skipped*) | 2 |
| Shuffle Write | 1402 B / 13 registros | Ninguno |
| Shuffle Read | 1402 B / 13 registros | Ninguno |
| Operador de intercambio | `Exchange hashpartitioning` | `BroadcastExchange` |

En la práctica anterior el `GROUP BY id_ruta, zona` obligaba a juntar las filas de cada grupo, y el shuffle separaba las etapas. Ahora los dos stages del micro-batch (Web UI [3]) corresponden a dos jobs: uno lee el catálogo para el broadcast y otro lee Kafka, cruza y escribe. Ninguno hace shuffle. El tercer stage de la captura (`parquet at`) es la lectura inicial del catálogo.

Las dos consultas son distintas, así que la comparación muestra cómo cambia el movimiento de datos según la operación, no una mejora de la misma consulta. No hemos forzado un `SortMergeJoin` para medirlo.

## Referencias

[1] The Apache Software Foundation, "Performance Tuning," Apache Spark 3.5.3 Documentation. [En línea]. Disponible en: https://spark.apache.org/docs/3.5.3/sql-performance-tuning.html. [Accedido: 10-dic-2026].

[2] The Apache Software Foundation, "Structured Streaming Programming Guide," Apache Spark 3.5.3 Documentation. [En línea]. Disponible en: https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html. [Accedido: 10-dic-2026].

[3] The Apache Software Foundation, "Web UI," Apache Spark 3.5.3 Documentation. [En línea]. Disponible en: https://spark.apache.org/docs/3.5.3/web-ui.html. [Accedido: 10-dic-2026].
