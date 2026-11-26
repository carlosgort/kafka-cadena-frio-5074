# Migración de Ingestión Batch a Event Streaming con Apache Kafka 4.0 (KRaft)

## 1. Estructura repositorio

```text
kafka-cadena-frio-5074/
├── docker-compose.yml
├── requirements.txt
├── README.md
├── src/
│   ├── productor_frio.py
│   └── consumidor_alertas.py
└── evidencias/
    ├── E1_topic_describe.txt
    ├── E2_productor_salida.txt
    ├── E3A_group_antes_fallo.txt
    ├── E3B_group_despues_fallo.txt
    └── alertas_detectadas.log
```

---

## 2. Guía para instalar y reproducir entorno

### Prerrequisitos
* Docker Desktop (o Docker Engine + Compose v2) operativo.
* Python 3.10 o superior.

### Despliegue e inicialización
1. **Levantar el broker Kafka 4.0 (KRaft):**
   ```bash
   docker compose up -d
   ```
2. **Crear el Topic `telemetria-frio` (3 particiones, factor de replicación 1):**
   ```bash
   docker exec -it friosur-kafka /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server localhost:9092 \
     --create --topic telemetria-frio --partitions 3 --replication-factor 1
   ```
3. **Configurar el entorno virtual de Python:**
   ```bash
   python -m venv .venv
   # En Windows PowerShell:
   .\.venv\Scripts\Activate.ps1

   ```
4. **Ejecución de productor y consumidores (en terminales separadas):**
   ```bash
   # Terminal 1 y 2 (Consumidores en paralelo dentro de grupo-alertas-frio):
   python src/consumidor_alertas.py

   # Terminal 3 (Emisión de 60 eventos de telemetría):
   python src/productor_frio.py
   ```

---

## 3. Análisis arquitectónico

### 3.1. HDFS frente a Kafka: resolución del *Small Files Problem*
En la arquitectura heredada de FríoSur Logística, cada camión escribía un fichero CSV diminuto cada minuto directamente sobre HDFS. Dado que el **NameNode** almacena en memoria RAM los metadatos de cada fichero, directorio y bloque (aproximadamente 150 bytes por objeto), la generación diaria de miles de archivos de apenas unos kilobytes saturaba la memoria del NameNode y degradaba las operaciones RPC del clúster [1].

Con **Apache Kafka 4.0**, la ingestión se desacopla del almacenamiento analítico mediante un *commit log* distribuido, secuencial y solo de escritura al final (*append-only*) [2]. Los mensajes se agrupan en lotes en memoria y se escriben secuencialmente en segmentos de disco de gran tamaño (por defecto 1 GiB), eliminando la creación de millones de archivos pequeños. Posteriormente, un consumidor *batch* o *micro-batch* (como Spark Structured Streaming) puede leer esos eventos de forma continua y consolidarlos en ficheros **Parquet** óptimos (de 128 MB o 256 MB) antes de escribir en HDFS.

### 3.2. Claves de partición, orden cronológico y límite de paralelismo
* **Eliminación del parámetro `key`:** Si se omite la clave (`key=None`), el productor de Kafka reparte los eventos entre las 3 particiones utilizando una estrategia *Sticky Partitioner* (o *Round-Robin* por lotes) para maximizar el rendimiento. Como Kafka **solo garantiza el orden estricto de los mensajes dentro de una misma partición**, las lecturas consecutivas de un mismo vehículo (`CAM-01`) quedarían dispersas entre las particiones `0`, `1` y `2`. Al ser procesadas concurrentemente por distintos consumidores a ritmos diferentes, se perdería el orden cronológico por camión, provocando falsos positivos o retrasos al evaluar tendencias de temperatura.
* **Conexión de una 4.ª instancia de consumidor con 3 particiones:** En Kafka, la unidad mínima de paralelismo dentro de un mismo *Consumer Group* es la partición; una misma partición nunca puede ser asignada simultáneamente a dos consumidores del mismo grupo [2]. Por tanto, al conectar una cuarta instancia a `grupo-alertas-frio` manteniendo 3 particiones, tres consumidores procesarán 1 partición cada uno y **el cuarto consumidor permanecerá en estado inactivo (*idle*)**, sin recibir mensajes, actuando únicamente como instancia de reserva (*hot standby*) ante la caída de alguno de los otros tres.

### 3.3. Puente hacia Apache Spark: convivencia de *Listeners* en Docker
Actualmente, `KAFKA_ADVERTISED_LISTENERS` anuncia únicamente `PLAINTEXT://localhost:9092`. Si un contenedor de **Apache Spark Structured Streaming** en la misma red Docker intenta conectarse usando `localhost:9092`, apuntará a su propio contenedor en lugar del broker de Kafka; y si intenta usar el nombre del servicio (`kafka:9092`), el broker le devolverá `localhost:9092` en los metadatos iniciales y la conexión fallará.

Para permitir el acceso simultáneo desde el anfitrión (`localhost:9092`) y desde contenedores internos de la red Docker (`kafka:9092`), es necesario definir dos *listeners* de cliente diferenciados en `docker-compose.yml`:

```yaml
KAFKA_LISTENERS: PLAINTEXT://:9092,INTERNAL://:29092,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,INTERNAL://kafka:29092
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,INTERNAL:PLAINTEXT
KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
```
De este modo, los scripts en Python del anfitrión seguirán conectándose a `localhost:9092`, mientras que Spark Structured Streaming leerá desde `kafka:29092` (o `friosur-kafka:29092`) dentro de la red interna de Docker [3].

---

## 4. Referencias (Formato IEEE)

[1] Apache Software Foundation, "HDFS Architecture Guide," *Apache Hadoop Documentation*, 2024. [En línea]. Disponible en: https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html

[2] Apache Software Foundation, "Apache Kafka 4.0 Documentation: Design & Implementation," *Apache Kafka Official Docs*, 2025. [En línea]. Disponible en: https://kafka.apache.org/40/documentation/#design

[3] R. Moffatt, "Kafka Listeners – Explained," *Confluent Developer Blog*, 2023. [En línea]. Disponible en: https://www.confluent.io/blog/kafka-listeners-explained/
