import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

# Configuración del productor
BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_NAME = "telemetria-frio"
VEHICULOS = ["CAM-01", "CAM-02", "CAM-03", "CAM-04"]

# Coordenadas base en Sevilla para simular movimiento ligero
UBICACIONES_BASE = {
    "CAM-01": (37.3891, -5.9845),
    "CAM-02": (37.3754, -5.9612),
    "CAM-03": (37.4021, -5.9930),
    "CAM-04": (37.3610, -5.9750),
}

def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        acks="all",  # Espera confirmación completa del líder y réplicas
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    total_eventos = 60
    # Seleccionamos exactamente 8 índices aleatorios (entre 6 y 10) para inyectar anomalías
    indices_anomalos = set(random.sample(range(total_eventos), k=8))
    anomalias_emitidas = 0

    print(f"Iniciando simulación de telemetría hacia el topic '{TOPIC_NAME}'...\n")

    try:
        for i in range(total_eventos):
            # Rotación equitativa entre los 4 camiones
            vehiculo = VEHICULOS[i % len(VEHICULOS)]

            # Determinar temperatura según si el índice está marcado como anomalía
            if i in indices_anomalos:
                temp_c = round(random.uniform(-17.5, -14.0), 1)
                anomalias_emitidas += 1
                estado = "[ALERTA]"
            else:
                temp_c = round(random.uniform(-22.0, -18.5), 1)
                estado = "[OK]    "

            base_lat, base_lon = UBICACIONES_BASE[vehiculo]
            lat = round(base_lat + random.uniform(-0.005, 0.005), 4)
            lon = round(base_lon + random.uniform(-0.005, 0.005), 4)

            timestamp_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

            evento = {
                "vehiculo": vehiculo,
                "temp_c": temp_c,
                "lat": lat,
                "lon": lon,
                "timestamp_iso": timestamp_iso,
            }

            # Envío con key obligatoria para garantizar orden por vehículo
            future = producer.send(TOPIC_NAME, key=vehiculo, value=evento)
            record_metadata = future.get(timeout=10)

            print(
                f"{estado} Vehículo: {vehiculo} | Temp: {temp_c:>5.1f} °C | "
                f"Partición: {record_metadata.partition} | Offset: {record_metadata.offset}"
            )

            time.sleep(0.5)

    finally:
        producer.flush()
        producer.close()
        print("\n-- RESUMEN EMISIÓN --")
        print(f"Total eventos -> {total_eventos}")
        print(f"Anomalías emitidas (temp > -18°C) -> {anomalias_emitidas}")

if __name__ == "__main__":
    main()