# Evaluación Final Práctica — Apache Kafka y Spark Structured Streaming

**Forma C · Caso: Saturación del sistema Bicing de Barcelona**

| | |
|---|---|
| **Estudiante** | Victor Bonta |
| **Usuario GitHub** | `vbonta` |
| **Asignatura** | Big Data — INACAP |
| **Fecha de ejecución** | 3 de diciembre de 2026 |
| **Tópico Kafka** | `bicing_saturacion_vbonta` (3 particiones, factor de replicación 1) |

---

## Dashboard público

**https://datastudio.google.com/reporting/e0c1bfa3-58e7-4e1d-b11f-c90f9bd9fbb1**

El dashboard se alimenta de una hoja de Google Sheets con los valores calculados por
Spark y presenta las dos tarjetas de indicadores más una comparación entre estaciones
con y sin espacios libres.

---

## Arquitectura de la solución

```
API REST Citybikes (Bicing Barcelona)
            │
            ▼
   productor_citybikes.py          (anfitrión EC2, Python 3.12 + kafka-python)
            │  una estación = un mensaje JSON
            │  clave del mensaje = station_id
            ▼
   Kafka · tópico bicing_saturacion_vbonta
            │  3 particiones · replicación 1
            ▼
   procesamiento_spark.py          (contenedor spark-master, Spark 2.4.0)
            │  FASE 1 · Structured Streaming (readStream + checkpoint propio)
            │  FASE 2 · analítica por lotes sobre lo capturado
            ▼
   resultados/indicadores.json
            │
            ▼
   Google Sheets  →  Looker Studio
```

---

## Resultados del corte analítico

Corte del **2026-12-03 22:30:32 UTC** (19:30:32 hora de Chile):

| Indicador | Valor |
|---|---|
| Total de estaciones analizadas | 547 |
| **Estaciones sin espacios libres** | **19** |
| Estaciones con espacios libres | 528 |
| **Porcentaje sin espacios libres** | **3,47 %** |
| Observaciones capturadas desde Kafka | 2.188 |

La comprobación cuadra: 19 + 528 = 547. Los offsets finales de las tres particiones
(640 + 704 + 844) suman las mismas 2.188 observaciones registradas en el JSON.

---

## Cómo ejecutar

### 1. Crear el tópico

```bash
docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic bicing_saturacion_vbonta \
  --partitions 3 --replication-factor 1
```

### 2. Productor — captura y publicación

Requiere Python 3 con `requests` y `kafka-python`:

```bash
python productor_citybikes.py
```

Variables de entorno opcionales:

| Variable | Valor por defecto | Descripción |
|---|---|---|
| `KAFKA_BOOTSTRAP_HOST` | `localhost:9092` | broker Kafka |
| `KAFKA_TOPIC` | `bicing_saturacion_vbonta` | tópico de destino |
| `CICLOS` | `3` | consultas sucesivas a la API |
| `INTERVALO` | `30` | segundos entre consultas |

Cada ejecución consulta la API, publica una estación por mensaje usando `station_id`
como clave e imprime las confirmaciones con partición y offset.

### 3. Procesamiento Spark

```bash
docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py

docker exec -it spark-master bash -lc '
export PYSPARK_PYTHON=python3
export PYSPARK_DRIVER_PYTHON=python3
/spark/bin/spark-submit --master "local[1]" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
  /tmp/procesamiento_spark.py'
```

Checkpoint propio de esta evaluación: `/tmp/checkpoint_bicing_vbonta`.

### 4. Recuperar el JSON generado por Spark

```bash
docker exec spark-master bash -lc \
  'cp /tmp/evaluacion_c/indicadores_json/part-*.json /tmp/indicadores.json'
docker cp spark-master:/tmp/indicadores.json ./resultados/indicadores.json
```

---

## Decisiones técnicas

**Clave del mensaje.** Se usa `station_id` como clave Kafka para que todas las
observaciones de una misma estación caigan siempre en la misma partición. Eso preserva
su orden relativo, que es la condición para quedarse después con la observación más
reciente de cada una.

**Deduplicación.** Una misma estación aparece en cada consulta a la API, de modo que
2.188 observaciones corresponden a solo 547 estaciones distintas. En la fase analítica
se aplica una función de ventana particionada por `station_id` y ordenada por
`last_reported` descendente, conservando únicamente la primera fila. Para marcas
temporales iguales el desempate recurre a `captura_ts`, luego a `num_docks_available` y
por último a `num_bikes_available`, de modo que el resultado es determinista y
reproducible entre ejecuciones.

**Streaming y lotes.** La fase de streaming consume el tópico con `readStream` y
persiste cada micro-lote mediante `foreachBatch`; la fase analítica posterior opera
sobre esos registros ya capturados. El cálculo por lotes no sustituye al streaming:
ambos quedan registrados en la misma ejecución y son distinguibles en `spark.png`.

**Esquema explícito.** Los mensajes se interpretan con un `StructType` declarado en el
programa en lugar de inferir tipos, lo que garantiza que `num_docks_available` sea
numérico y que `last_reported` conserve su precisión como entero largo.

**Ausencia de datos.** Si no se capturan observaciones o no hay estaciones analizadas,
el programa termina sin informar un porcentaje, en lugar de publicar un valor que no
correspondería a un resultado válido.

---

## Estructura de la entrega

```
Evaluacion_Kafka_C/
├── README.md
├── productor_citybikes.py
├── procesamiento_spark.py
├── resultados/
│   └── indicadores.json
└── evidencias/
    ├── kafka.png
    └── spark.png
```

**`evidencias/kafka.png`** — descripción del tópico con sus tres particiones y factor de
replicación 1, offsets finales por partición y una muestra de mensajes mostrando clave,
partición y offset.

**`evidencias/spark.png`** — ejecución de `spark-submit` con los micro-lotes de
Structured Streaming (incluido un lote con eventos llegados después de iniciar la
consulta) y, a continuación, el cálculo analítico con los dos indicadores de la Forma C.

---

## Fuente de datos

API pública Citybikes, sistema Bicing de Barcelona:

```
https://api.citybik.es/gbfs/2/bicing/station_status.json
```

Campos utilizados: `station_id`, `num_bikes_available`, `num_docks_available` y
`last_reported`.
