# Bosonit-Proyecto-ETL-Kafka-Airflow
Proyecto de simulación de un flujo ETL para practicar la integración de Kafka y Airflow en un flujo de trabajo simulado.


## Infraestructura actual (Fase 1)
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
