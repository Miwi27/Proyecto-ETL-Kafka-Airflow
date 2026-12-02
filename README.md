# Bosonit-Proyecto-ETL-Kafka-Airflow
Proyecto de simulación de un flujo ETL completo (streaming + batch + orquestación + visualización) combinando Apache Kafka, PostgreSQL, Apache Airflow y Grafana mediante Docker Compose.

## Infraestructura actual
Servicios gestionados con Docker Compose:
- **PostgreSQL** (`etl_postgres`): puerto externo `5433` (interno `5432`), con bases de datos `etl_warehouse` y `airflow_db` y persistencia en volumen `pgdata`.
- **Kafka** (`etl_kafka` en modo KRaft): puerto externo `29092` (interno `9092`).
- **Grafana** (`etl_grafana`): disponible en `http://localhost:3000` con persistencia en volumen `grafanadata`.
- **Productor** (`etl_producer`): genera eventos continuos desde el CSV e inyecta errores aleatorios hacia `tag_events`.
- **Consumidor de ingesta** (`etl_consumer_valid`): valida los mensajes de `tag_events`, inserta los válidos en `raw.tag_events` por lotes y reenvía los inválidos a `tag_errors`.
- **Consumidor de errores** (`etl_consumer_errors`): lee `tag_errors` y registra los fallos en `raw.tag_errors`.
- **Apache Airflow** (`etl_airflow_init`, `etl_airflow_webserver`, `etl_airflow_scheduler`): orquestador en `http://localhost:8080` con `LocalExecutor` apuntando a `airflow_db`.

### Puesta en marcha
1. Crea un archivo `.env` en la raíz del proyecto (ignorado por Git; puedes partir de `.env.example`) con estas variables:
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

   # Airflow (opcionales)
   AIRFLOW_WEBSERVER_PORT=8080
   AIRFLOW_UID=50000
   AIRFLOW_ADMIN_USER=<usuario_airflow>
   AIRFLOW_ADMIN_PASSWORD=<password_airflow>
   AIRFLOW_ADMIN_EMAIL=admin@example.com

   # Grafana
   GRAFANA_USER=<usuario_grafana>
   GRAFANA_PASSWORD=<password_grafana>
   GRAFANA_PORT=3000
   ```

2. Crea las carpetas locales de Airflow y levanta los servicios base (`postgres`, `kafka`, `grafana` y `airflow`):
   ```powershell
   New-Item -ItemType Directory -Force -Path .\airflow\dags, .\airflow\logs, .\airflow\config
   docker compose up -d postgres kafka grafana airflow-init airflow-webserver airflow-scheduler
   ```

## Modelo de datos en PostgreSQL (`etl_warehouse`)

La base de datos está organizada en tres esquemas para separar la ingesta cruda, los datos limpios y las métricas agregadas:

- **`raw` (Capa cruda):**
  - `raw.tag_events`: almacena los eventos recibidos del stream tras la validación básica (`tag_id`, `post_id`, `product_id`, `user_id`, `date_tag`, `color`, `click_count`, `country` e `ingested_at`).
  - `raw.tag_errors`: registra los mensajes descartados o malformados junto con el motivo del fallo (`raw_payload`, `error_reason` e `ingested_at`).
- **`clean` (Capa limpia y tipada):**
  - `clean.tag_events`: datos normalizados con clave primaria propia (`id`), índice B-Tree sobre `tag_id` para optimizar consultas, tipos estrictos (`date_tag` como `DATE`) y regla `click_count > 0`.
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
2. **Consumidor de ingesta (`consumer_ingest/consumer.py`):** lee de `tag_events` con `enable_auto_commit=False`, valida estructura, tipos básicos y países admitidos, acumula eventos válidos en lotes (`INGEST_BATCH_SIZE`) para insertarlos en `raw.tag_events` y publica los mensajes inválidos en `tag_errors` con el formato estandarizado `ERROR (<codigo_error>): <mensaje>`. Confirma el offset en Kafka tras persistir en PostgreSQL.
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

## Fase 4: Transformación SQL, agregación analítica y calidad de datos

La capa batch en PostgreSQL (`etl_warehouse`) transforma los datos desde `raw` hacia `clean` y `analytics` mediante scripts SQL idempotentes:

1. **Limpieza de eventos (`sql/02_transform_clean.sql`):** filtra registros inválidos o con `click_count <= 0`, valida formato de fecha, normaliza `country` y `color`, deduplica dentro del lote e inserta de forma idempotente en `clean.tag_events`.
2. **Limpieza y parseo de errores (`sql/03_transform_errors.sql`):** lee `raw.tag_errors`, separa el código numérico (`error_code`) y el detalle (`error_detail`) desde `ERROR (<codigo>): <mensaje>`, extrae `tag_id` de forma segura sin romper ante JSON malformados, identifica `field_name` y carga de forma idempotente en `clean.tag_errors`.
3. **Agregación analítica (`sql/04_build_marts.sql`):** calcula `total_events`, `total_clicks` y `unique_users` agrupados por `(date_tag, country, color)` y hace `UPSERT` (`ON CONFLICT ... DO UPDATE`) en `analytics.daily_tag_metrics`.
4. **Controles de calidad (`sql/05_quality_checks.sql`):** ejecuta validaciones mediante un bloque PL/pgSQL (`DO $$ ... END $$;`) comprobando `click_count > 0`, campos obligatorios, ausencia de fechas futuras, formato de códigos de error, coherencia de totales entre `clean.tag_events` y `analytics.daily_tag_metrics`, y métricas positivas; lanza excepción si falla alguna regla.

### Ejecución manual de la Fase 4

```powershell
Get-Content .\sql\02_transform_clean.sql -Raw | docker exec -i etl_postgres psql -U <usuario_postgres> -d etl_warehouse
Get-Content .\sql\03_transform_errors.sql -Raw | docker exec -i etl_postgres psql -U <usuario_postgres> -d etl_warehouse
Get-Content .\sql\04_build_marts.sql -Raw | docker exec -i etl_postgres psql -U <usuario_postgres> -d etl_warehouse
Get-Content .\sql\05_quality_checks.sql -Raw | docker exec -i etl_postgres psql -U <usuario_postgres> -d etl_warehouse
```

## Fase 5: Orquestación con Apache Airflow

El pipeline batch en PostgreSQL (`etl_warehouse`) se orquesta mediante el DAG `etl_tag_events_pipeline` (`airflow/dags/etl_pipeline.py`), definido con TaskFlow API (`@dag`, `@task` y `@task.branch`), montando `./airflow/dags`, `./airflow/logs`, `./airflow/config` y `./sql` en los contenedores de Airflow.

### Flujo de tareas del DAG
1. **`check_raw_data`**: consulta los conteos actuales de `raw.tag_events` y `raw.tag_errors` mediante `_run_psql` y falla si `raw.tag_events` no tiene registros.
2. **Limpieza en paralelo (`transform_clean_events` y `transform_clean_errors`)**: ejecutan en paralelo `sql/02_transform_clean.sql` y `sql/03_transform_errors.sql`, devolviendo el estado y detalle de cada ejecución.
3. **Bifurcación condicional (`evaluate_clean_results` con `@task.branch`)**: evalúa si ambas limpiezas finalizaron correctamente:
   - Si todo fue bien, continúa por la rama normal hacia **`build_analytics_marts`** (`sql/04_build_marts.sql`) y después **`run_quality_checks`** (`sql/05_quality_checks.sql`, que lanza excepción si falla alguna regla).
   - Si hubo algún fallo en la limpieza de eventos o de errores, deriva hacia **`alert_clean_failure`** para registrar el aviso y el detalle del problema.

### Arranque y comprobación del DAG
```powershell
docker compose up -d airflow-init airflow-webserver airflow-scheduler
docker compose exec airflow-scheduler airflow dags list
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags unpause etl_tag_events_pipeline
docker compose exec airflow-scheduler airflow dags trigger etl_tag_events_pipeline
```

La interfaz web de Airflow queda disponible en `http://localhost:8080`.

## Fase 6: Visualización y monitoreo con Grafana

La capa de explotación visual se implementa en Grafana (`http://localhost:3000`), conectado a `etl_warehouse` y con persistencia configurada en el volumen Docker `grafanadata` (`/var/lib/grafana`).

### Conexión al Data Source PostgreSQL
1. Acceder a `http://localhost:3000` con las credenciales `GRAFANA_USER` y `GRAFANA_PASSWORD` del `.env`.
2. Configurar un Data Source de tipo **PostgreSQL** en **Connections → Data sources**:
   - **Host:** `postgres:5432`
   - **Database:** `etl_warehouse`
   - **User / Password:** `POSTGRES_USER` / `POSTGRES_PASSWORD`
   - **TLS/SSL Mode:** `disable`

### Estructura del dashboard (`Proyecto_ETL`)
Todos los paneles están vinculados al selector global de rango temporal (`$__timeFilter`) de Grafana:
- **KPIs superiores:**
  - **Total de eventos limpios** (`clean.tag_events`).
  - **Total de clics** (`analytics.daily_tag_metrics`).
  - **Porcentaje de error** (`raw.tag_errors` frente al total observado entre eventos limpios y errores).
- **Evolución temporal de los eventos (`Time series`):** comparativa diaria de `clics_dia` (`analytics.daily_tag_metrics`) frente a `total_errores` (`raw.tag_errors`).
- **Distribución de errores por tipo (`Pie chart` / donut):** desglose por código de error (`error_code`: `401`–`407`) desde `clean.tag_errors`, mostrando conteo y porcentaje.
- **Clicks totales por países (`Bar gauge`):** ranking de clics acumulados por `country` desde `analytics.daily_tag_metrics`.
- **Clicks totales por color (`Bar chart`):** distribución de clics por `color` desde `analytics.daily_tag_metrics` con asignación personalizada de color por serie mediante *Overrides*.

### Respaldo del dashboard
Además de persistir automáticamente en el volumen `grafanadata` (evitando `docker compose down -v` para conservar los datos), el dashboard puede exportarse en formato JSON desde **Share → Export → Save to file** para versionarlo en el repositorio (por ejemplo, en `grafana/dashboards/`).