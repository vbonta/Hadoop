"""
Evaluacion Final Practica - Apache Kafka y Spark Structured Streaming
FORMA C | INACAP - Big Data
Estudiante: Victor Bonta (GitHub: vbonta)

Actividad 2 - Captura y publicacion de datos en Kafka

Consulta periodicamente la API publica Citybikes (sistema Bicing de Barcelona)
y publica cada estacion como un mensaje JSON independiente en el topico
bicing_saturacion_vbonta, utilizando station_id como clave del mensaje.

Ejecucion:
    python productor_citybikes.py
    CICLOS=5 INTERVALO=20 python productor_citybikes.py
"""

import json
import os
import time
import datetime
import requests
from kafka import KafkaProducer

# ------------------------------------------------------------------
# Configuracion
# ------------------------------------------------------------------
URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_saturacion_vbonta")
CICLOS = int(os.getenv("CICLOS", "3"))        # consultas sucesivas a la API
INTERVALO = int(os.getenv("INTERVALO", "30")) # segundos entre consultas
MUESTRA = int(os.getenv("MUESTRA", "8"))      # confirmaciones impresas por ciclo


def consultar_api():
    """Devuelve la lista de estaciones del feed GBFS station_status."""
    respuesta = requests.get(URL, timeout=20)
    respuesta.raise_for_status()
    cuerpo = respuesta.json()
    return cuerpo.get("data", {}).get("stations", [])


def construir_registro(estacion):
    """Normaliza una estacion del feed al mensaje que se publica en Kafka.

    Devuelve None si faltan los campos imprescindibles para el analisis.
    """
    station_id = estacion.get("station_id")
    docks = estacion.get("num_docks_available")
    bikes = estacion.get("num_bikes_available")
    reportado = estacion.get("last_reported")

    if station_id is None or docks is None or reportado is None:
        return None

    return {
        "station_id": str(station_id),
        "num_bikes_available": int(bikes) if bikes is not None else 0,
        "num_docks_available": int(docks),
        "last_reported": int(reportado),
        "captura_ts": int(time.time())
    }


def main():
    print("=" * 78)
    print("PRODUCTOR CITYBIKES -> KAFKA   |   FORMA C   |   vbonta")
    print("=" * 78)
    print("API     :", URL)
    print("Broker  :", BROKER)
    print("Topico  :", TOPICO)
    print("Ciclos  :", CICLOS, "| intervalo:", INTERVALO, "s")
    print("=" * 78)

    productor = KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda c: c.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all"
    )

    total_publicados = 0
    try:
        for ciclo in range(1, CICLOS + 1):
            marca = datetime.datetime.now().strftime("%H:%M:%S")
            print("\n--- CICLO %d/%d  (%s) ---" % (ciclo, CICLOS, marca))

            try:
                estaciones = consultar_api()
            except Exception as e:
                print("  Error al consultar la API:", e)
                time.sleep(INTERVALO)
                continue

            print("  Estaciones recibidas desde la API:", len(estaciones))

            publicados = 0
            descartados = 0
            por_particion = {0: 0, 1: 0, 2: 0}

            for estacion in estaciones:
                registro = construir_registro(estacion)
                if registro is None:
                    descartados += 1
                    continue

                # station_id como clave -> todas las observaciones de una misma
                # estacion caen siempre en la misma particion
                confirmacion = productor.send(
                    TOPICO,
                    key=registro["station_id"],
                    value=registro
                ).get(timeout=20)

                publicados += 1
                por_particion[confirmacion.partition] = \
                    por_particion.get(confirmacion.partition, 0) + 1

                if publicados <= MUESTRA:
                    print("  Publicado: %s | docks=%-3d bikes=%-3d "
                          "| particion=%d | offset=%d"
                          % (registro["station_id"][:16],
                             registro["num_docks_available"],
                             registro["num_bikes_available"],
                             confirmacion.partition,
                             confirmacion.offset))

            productor.flush()
            total_publicados += publicados

            print("  ...")
            print("  Ciclo %d: %d mensajes publicados, %d descartados"
                  % (ciclo, publicados, descartados))
            print("  Reparto por particion: %s" % dict(sorted(por_particion.items())))

            if ciclo < CICLOS:
                print("  Esperando %d s antes de la siguiente consulta..." % INTERVALO)
                time.sleep(INTERVALO)

    finally:
        productor.flush()
        productor.close()

    print("\n" + "=" * 78)
    print("PUBLICACION FINALIZADA | total de mensajes:", total_publicados)
    print("Topico:", TOPICO)
    print("=" * 78)


if __name__ == "__main__":
    main()
