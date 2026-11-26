import json
import os
from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_NAME = "telemetria-frio"
GROUP_ID = "grupo-alertas-frio"
LOG_DIR = "evidencias"
LOG_FILE = os.path.join(LOG_DIR, "alertas_detectadas.log")
UMBRAL_TEMP = -18.0


def main():
    # Asegurar que la carpeta 'evidencias' exista antes de abrir el log
    os.makedirs(LOG_DIR, exist_ok=True)

    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    print(f"Consumidor iniciado en el grupo '{GROUP_ID}' escuchando '{TOPIC_NAME}'...")
    print("Esperando mensajes (pulsa Ctrl+C para detener)...\n")

    # Apertura del fichero en modo append ('a') con codificación UTF-8
    with open(LOG_FILE, mode="a", encoding="utf-8") as log_f:
        try:
            for mensaje in consumer:
                particion = mensaje.partition
                offset = mensaje.offset
                clave = mensaje.key
                datos = mensaje.value

                vehiculo = datos.get("vehiculo", clave)
                temp_c = datos.get("temp_c")
                lat = datos.get("lat")
                lon = datos.get("lon")
                timestamp_iso = datos.get("timestamp_iso")

                # 1. Trazabilidad por cada mensaje recibido
                print(
                    f"[Partición: {particion} | Offset: {offset:>3}] "
                    f"Vehículo: {vehiculo} | Temp: {temp_c:>5.1f} °C"
                )

                # 2. Detección de rotura de cadena de frío (> -18.0 °C)
                if temp_c is not None and temp_c > UMBRAL_TEMP:
                    aviso = (
                        f" ¡ALERTA CADENA DE FRÍO! Vehículo: {vehiculo} | "
                        f"Temp: {temp_c:.1f} °C (> {UMBRAL_TEMP} °C) | "
                        f"GPS: ({lat}, {lon}) | Fecha: {timestamp_iso} | "
                        f"Partición: {particion} | Offset: {offset}"
                    )
                    print(f"\n{'=' * 75}\n{aviso}\n{'=' * 75}\n")

                    # Escribir en disco y forzar flush inmediato
                    log_f.write(aviso + "\n")
                    log_f.flush()

                # 3. Confirmación manual de offset tras procesar y persistir (at-least-once)
                consumer.commit()

        except KeyboardInterrupt:
            print("\nDeteniendo consumidor ...")
        finally:
            consumer.close()
            print("Consumidor cerrado ")


if __name__ == "__main__":
    main()