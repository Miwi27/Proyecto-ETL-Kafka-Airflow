# Bosonit-Proyecto-ETL-Kafka-Airflow
Proyecto de simulación de un flujo ETL para practicar la integración de Kafka y Airflow en un flujo de trabajo simulado.

## Infraestructura actual
Servicios gestionados con Docker Compose:
- **PostgreSQL** (`etl_postgres`): puerto externo `5433` (interno `5432`), con bases de datos `etl_warehouse` y `airflow_db`.
- **Kafka** (`etl_kafka` en modo KRaft): puerto externo `29092` (interno `9092`).
- **Grafana** (`etl_grafana`): disponible en `http://localhost:3000`.
- **Productor** (`etl_producer`): genera eventos continuos desde el CSV e inyecta errores aleatorios hacia `tag_events`.
- **Consumidor de ingesta** (`etl_consumer_valid`): valida los mensajes de `tag_events`, inserta los válidos en `raw.tag_events` por lotes y reenvía los inválidos a `tag_errors`.
- **Consumidor de errores** (`etl_consumer_errors`): lee `tag_errors` y registra los fallos en `raw.tag_errors`.

### Puesta en marcha
1. Crea un archivo `.env` en la raíz del proyecto (está ignorado por Git) con estas variables:
   ```env
   # PostgreSQL
   POSTGRES_USER=<usuario_postgres>
   POSTGRES_PASSWORD=<password_postgres>
   POSTGRES_DB=etl_warehouse
   POSTGRES_PORT=5433
   AIRFLOW_DB=airflow_db

   # Kafka (KRaft)
   KAFKA_INTERNAL_PORT=9092
   KAFKA_EXTERNAL_PORT=29092
   KAFKA_TOPIC_EVENTS=tag_events
   KAFKA_TOPIC_ERRORS=tag_errors

   # Simulación e ingesta (opcionales)
   ERROR_RATE=0.15
   SLEEP_SECONDS=1.0
   INGEST_BATCH_SIZE=20

   # Grafana
   GRAFANA_USER=<usuario_grafana>
   GRAFANA_PASSWORD=<password_grafana>
   GRAFANA_PORT=3000
   ```

2. Levanta la infraestructura base (`postgres`, `kafka`, `grafana`):
   ```bash
   docker compose up -d postgres kafka grafana
   ```

## Modelo de datos en PostgreSQL (`etl_warehouse`)

La base de datos está organizada en tres esquemas para separar la ingesta cruda, los datos limpios y las métricas agregadas:

- **`raw` (Capa cruda):**
  - `raw.tag_events`: almacena los eventos recibidos del stream tras la validación básica (`tag_id`, `post_id`, `product_id`, `user_id`, `date_tag`, `color`, `click_count`, `country` e `ingested_at`).
  - `raw.tag_errors`: registra los mensajes descartados o malformados junto con el motivo del fallo (`raw_payload`, `error_reason` e `ingested_at`).
- **`clean` (Capa limpia y tipada):**
  - `clean.tag_events`: datos normalizados con clave primaria propia (`id`), índice sobre `tag_id` para optimizar consultas (permitiendo múltiples interacciones sobre un mismo tag), tipos estrictos (`date_tag` como `DATE`) y regla `click_count > 0`.
  - `clean.tag_errors`: logs de error estructurados y vinculados a `raw.tag_errors` (`raw_error_id`, `tag_id`, `error_code`, `field_name`, `error_detail`, `raw_ingested_at` y `processed_at`).
- **`analytics` (Capa analítica):**
  - `analytics.daily_tag_metrics`: tabla agregada por `(date_tag, country, color)` con `total_events`, `total_clicks`, `unique_users` y `updated_at` para alimentar los paneles de Grafana.

### Inicialización de esquemas y tablas
Los scripts SQL de creación de bases de datos (`sql/00_init_databases.sql`) y esquemas/tablas (`sql/01_init_schemas.sql`) se ejecutan automáticamente al inicializar el contenedor `etl_postgres`, o pueden aplicarse manualmente con:

```bash
cat sql/01_init_schemas.sql | docker exec -i etl_postgres psql -U <usuario_postgres> -d etl_warehouse
```

## Fase 3: Simulación en tiempo real, ingesta y dockerización

El flujo de streaming consta de tres componentes:
1. **Productor (`producer/generator.py`):** lee en bucle el CSV de entrada (`sep=";"`), asigna nuevos `tag_id` incrementales y fechas recientes (`date.today()` menos entre `0` y `6` días), e inyecta errores aleatorios según `ERROR_RATE` (`click_count` negativo o no numérico, `date_tag` inválida, país vacío/no válido o campos omitidos) enviando todo al topic `tag_events` (con clave basada en `country`). Los eventos con `0` clics pasan a `raw` y se filtran en capas posteriores (`click_count > 0` en `clean`).
2. **Consumidor de ingesta (`consumer_ingest/consumer.py`):** lee de `tag_events` con `enable_auto_commit=False`, valida estructura, tipos básicos y países admitidos, acumula eventos válidos en lotes (`INGEST_BATCH_SIZE`) para insertarlos en `raw.tag_events` y publica los mensajes inválidos en `tag_errors` junto con su `error_reason`. Confirma el offset en Kafka tras persistir en PostgreSQL.
3. **Consumidor de errores (`consumer_ingest/consumer_errors.py`):** lee de `tag_errors` con su propio grupo de consumidores y guarda cada fallo (`raw_payload` y `error_reason`) en `raw.tag_errors`.

### Dependencias y ejecución en local
Se utiliza `kafka-python-ng` por compatibilidad con versiones de Python actuales:

```bash
pip install -r .\producer\requirements.txt
pip install -r .\consumer_ingest\requirements.txt
```

Para pruebas puntuales desde la terminal (con `postgres` y `kafka` ya levantados):

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS="localhost:29092"
$env:POSTGRES_HOST="localhost"
$env:POSTGRES_PORT="5433"

python .\consumer_ingest\consumer_errors.py
python .\consumer_ingest\consumer.py
python .\producer\generator.py
```

Variables opcionales soportadas:
- `SAMPLE_DATA_PATH`: ruta al CSV de entrada.
- `KAFKA_TOPIC_EVENTS` / `KAFKA_TOPIC_ERRORS`: nombres de los topics (`tag_events` y `tag_errors`).
- `KAFKA_INGEST_GROUP_ID` / `KAFKA_ERRORS_GROUP_ID`: grupos de consumidores en Kafka para persistir offsets.
- `ERROR_RATE`: proporción de mensajes con error inyectado (por defecto `0.15`).
- `SLEEP_SECONDS`: pausa entre mensajes en segundos (por defecto `1.0`).
- `INGEST_BATCH_SIZE`: tamaño de lote para insertar en `raw.tag_events` (por defecto `20`).

### Empaquetado con Docker Compose
Los servicios están empaquetados mediante `producer/Dockerfile` y `consumer_ingest/Dockerfile` (compartido por `consumer_valid` y `consumer_errors` mediante `command`), conectándose dentro de la red Docker a `kafka:9092` y `postgres:5432`:

```powershell
docker compose up -d --build producer consumer_valid consumer_errors
docker compose ps
docker compose logs -f producer consumer_valid consumer_errors
```

Para detener o reanudar los servicios de simulación/ingesta cuando no estés en prueba continua:

```powershell
docker compose stop producer consumer_valid consumer_errors
docker compose start producer consumer_valid consumer_errors
```