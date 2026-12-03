"""
Evaluacion Final Practica - Apache Kafka y Spark Structured Streaming
FORMA C | INACAP - Big Data
Estudiante: Victor Bonta (GitHub: vbonta)

Actividades 3, 4 y 5 - Procesamiento NRT, indicadores y archivo JSON

FASE 1 (streaming): consume el topico bicing_saturacion_vbonta mediante
readStream, interpreta el JSON con un esquema explicito y persiste cada
micro-lote. Usa un checkpoint propio de esta evaluacion.

FASE 2 (analitica por lotes): sobre los registros capturados por el streaming,
conserva unicamente la observacion mas reciente de cada estacion segun
last_reported, calcula los dos indicadores y genera el archivo JSON.

Ejecucion:
    /spark/bin/spark-submit --master "local[1]" \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
      /tmp/procesamiento_spark.py
"""

import os
import time
import datetime

from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import col, from_json, row_number, lit
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType, DoubleType
)

# ------------------------------------------------------------------
# Configuracion
# ------------------------------------------------------------------
BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_saturacion_vbonta")
CHECKPOINT = os.getenv("SPARK_CHECKPOINT", "/tmp/checkpoint_bicing_vbonta")
CRUDOS = os.getenv("RUTA_CRUDOS", "/tmp/evaluacion_c/observaciones")
SALIDA = os.getenv("RUTA_SALIDA", "/tmp/evaluacion_c/indicadores_json")
DURACION = int(os.getenv("DURACION_STREAMING", "120"))  # segundos de streaming


def titulo(texto):
    print("\n" + "=" * 78)
    print(texto)
    print("=" * 78)


spark = (SparkSession.builder
         .master("local[1]")
         .appName("BicingSaturacion_FormaC_vbonta")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# ------------------------------------------------------------------
# Esquema explicito del mensaje publicado por el productor
# ------------------------------------------------------------------
esquema = StructType([
    StructField("station_id",          StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("last_reported",       LongType()),
    StructField("captura_ts",          LongType())
])

# ==================================================================
# FASE 1 - PROCESAMIENTO STREAMING (Structured Streaming)
# ==================================================================
titulo("FASE 1 - SPARK STRUCTURED STREAMING  |  topico: " + TOPICO)
print("Broker     :", BROKER)
print("Checkpoint :", CHECKPOINT)
print("Duracion   :", DURACION, "segundos")
print("Inicio     :", datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"))

entrada = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", BROKER)
           .option("subscribe", TOPICO)
           .option("startingOffsets", "earliest")
           .load())

observaciones = (entrada
                 .select(from_json(col("value").cast("string"), esquema).alias("obs"))
                 .select("obs.*")
                 .filter(col("station_id").isNotNull()))


def procesar_lote(df_lote, id_lote):
    """Se ejecuta en cada micro-lote: persiste y reporta el avance."""
    df_lote.persist()
    n = df_lote.count()
    marca = datetime.datetime.now().strftime("%H:%M:%S")
    print("\n[STREAMING] %s  Micro-lote %d  |  registros nuevos: %d"
          % (marca, id_lote, n))
    if n > 0:
        df_lote.select("station_id", "num_bikes_available",
                       "num_docks_available", "last_reported").show(3, False)
        (df_lote.write
         .mode("append")
         .parquet(CRUDOS))
    df_lote.unpersist()


consulta = (observaciones.writeStream
            .foreachBatch(procesar_lote)
            .option("checkpointLocation", CHECKPOINT)
            .start())

consulta.awaitTermination(DURACION)
consulta.stop()

print("\n[STREAMING] Consulta detenida tras %d segundos." % DURACION)
print("[STREAMING] Observaciones persistidas en:", CRUDOS)

# ==================================================================
# FASE 2 - ANALITICA POR LOTES SOBRE LO CAPTURADO
# ==================================================================
titulo("FASE 2 - CALCULO DE INDICADORES (analitica por lotes)")

crudos = spark.read.schema(esquema).parquet(CRUDOS)
total_observaciones = crudos.count()
print("Observaciones totales capturadas desde Kafka:", total_observaciones)

if total_observaciones == 0:
    print("\nNo se capturaron observaciones. No se informa porcentaje.")
    spark.stop()
    raise SystemExit(1)

# Deduplicacion: una misma estacion aparece en varias consultas.
# Se conserva unicamente su observacion mas reciente segun last_reported.
# Ante marcas temporales iguales, el desempate por captura_ts y luego por
# num_docks_available hace que el resultado sea deterministico y reproducible.
ventana = (Window
           .partitionBy("station_id")
           .orderBy(col("last_reported").desc(),
                    col("captura_ts").desc(),
                    col("num_docks_available").desc(),
                    col("num_bikes_available").desc()))

ultimas = (crudos
           .withColumn("rn", row_number().over(ventana))
           .filter(col("rn") == 1)
           .drop("rn"))
ultimas.persist()

total_estaciones = ultimas.count()
sin_espacios = ultimas.filter(col("num_docks_available") == 0).count()
con_espacios = total_estaciones - sin_espacios

print("Estaciones distintas analizadas (ultima observacion):", total_estaciones)
print("Observaciones descartadas por duplicado:",
      total_observaciones - total_estaciones)

if total_estaciones == 0:
    print("\nNo hay estaciones analizadas. No se informa porcentaje.")
    spark.stop()
    raise SystemExit(1)

porcentaje = round(sin_espacios * 100.0 / total_estaciones, 2)

print("\n--- Muestra de estaciones SIN espacios libres ---")
(ultimas.filter(col("num_docks_available") == 0)
 .select("station_id", "num_bikes_available", "num_docks_available",
         "last_reported")
 .orderBy(col("num_bikes_available").desc())
 .show(10, False))

titulo("INDICADORES - FORMA C")
print("Indicador 1 | Estaciones sin espacios libres : %d" % sin_espacios)
print("Indicador 2 | Porcentaje sin espacios libres : %.2f %%" % porcentaje)
print("             Total de estaciones analizadas  : %d" % total_estaciones)
print("             Estaciones con espacios libres  : %d" % con_espacios)
print("             Comprobacion %d + %d = %d"
      % (sin_espacios, con_espacios, sin_espacios + con_espacios))

# ==================================================================
# ACTIVIDAD 5 - GENERACION DEL ARCHIVO JSON MEDIANTE SPARK
# ==================================================================
titulo("GENERACION DEL ARCHIVO JSON")

fecha_calculo = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

esquema_salida = StructType([
    StructField("fecha_calculo", StringType()),
    StructField("total_estaciones", IntegerType()),
    StructField("estaciones_sin_espacios_libres", IntegerType()),
    StructField("estaciones_con_espacios_libres", IntegerType()),
    StructField("porcentaje_estaciones_sin_espacios_libres", DoubleType()),
    StructField("topico_kafka", StringType()),
    StructField("observaciones_capturadas", IntegerType())
])

fila = [(fecha_calculo,
         int(total_estaciones),
         int(sin_espacios),
         int(con_espacios),
         float(porcentaje),
         TOPICO,
         int(total_observaciones))]

indicadores = spark.createDataFrame(fila, esquema_salida)
indicadores.show(1, False)

(indicadores
 .coalesce(1)
 .write
 .mode("overwrite")
 .json(SALIDA))

print("Archivo JSON generado por Spark en:", SALIDA)
print("Fecha de calculo:", fecha_calculo)

ultimas.unpersist()
spark.stop()

titulo("PROCESAMIENTO FINALIZADO CORRECTAMENTE")
