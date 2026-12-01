# Bosonit-Proyecto-ETL-Kafka-Airflow
Proyecto de simulación de un flujo ETL para practicar la integración de Kafka y Airflow en un flujo de trabajo simulado.


## Infraestructura actual
Servicios levantados con Docker Compose:
- **PostgreSQL** (`etl_postgres`): puerto externo `5433` (interno `5432`).
- **Kafka** (`etl_kafka` en modo KRaft): puerto externo `29092` (interno `9092`).
- **Grafana** (`etl_grafana`): disponible en `http://localhost:3000`.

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

   # Grafana
   GRAFANA_USER=<usuario_grafana>
   GRAFANA_PASSWORD=<password_grafana>
   GRAFANA_PORT=3000
   ```

2. Levanta los contenedores:
   ```bash
   docker compose up -d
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