# Plan de Trabajo — Proyecto ETL (Kafka + PostgreSQL + Airflow + Grafana)

## Fase 1: Infraestructura y configuración base
*Objetivo: Tener listos los archivos de entorno y levantar los servicios base en Docker.*

* [X] **1.1. Rellenar `.gitignore`:** Añadir `.env`, `.venv/`, `__pycache__/`, `*.pyc` y `airflow/logs/` para no subir archivos temporales ni credenciales.
* [X] **1.2. Rellenar `.env`:** Definir credenciales de PostgreSQL (`etl_warehouse` y `airflow_db`), brokers y topics de Kafka (`tag_events` y `tag_errors`), y usuario/contraseña de Grafana.
* [X] **1.3. Configurar `docker-compose.yml` (bloque 1 — Infraestructura):** Añadir los servicios de **PostgreSQL**, **Kafka** (en modo KRaft, sin necesidad de Zookeeper) y **Grafana**, montando la carpeta `sql/` en Postgres para que ejecute `00_init_databases.sql` y `01_init_schemas.sql` al arrancar por primera vez.
* [X] **1.4. Verificación Fase 1:** Levantar con `docker compose up -d` y comprobar que Postgres, Kafka y Grafana arrancan sin errores.

---

## Fase 2: Modelo de datos en PostgreSQL (`sql/01_init_schemas.sql`)
*Objetivo: Dejar creados los esquemas y tablas donde aterrizarán los datos crudos, limpios y agregados.*

* [X] **2.1. Crear esquemas:** `raw`, `clean` y `analytics` dentro de `etl_warehouse`.
* [X] **2.2. Definir tablas en `raw`:**
  * `raw.tag_events` (datos válidos tal como llegan del stream + `ingested_at`).
  * `raw.tag_errors` (payload crudo + `error_reason` + `ingested_at`).
* [X] **2.3. Definir tabla en `clean`:**
  * `clean.tag_events` (tipos estrictos: `DATE`, `INT`, `VARCHAR` normalizado, clave primaria o índice único en `tag_id` para evitar duplicados, y `processed_at`).
* [X] **2.4. Definir tabla en `analytics`:**
  * `analytics.daily_tag_metrics` (métricas agregadas por `date_tag`, `country` y `color`: total de eventos, suma de `click_count`, usuarios únicos).
* [X] **2.5. Verificación Fase 2:** Conectarte desde VS Code a Postgres y confirmar que existen los 3 esquemas y las 4 tablas.

---

## Fase 3: Simulación Streaming — Producer y Consumers
*Objetivo: Generar eventos en directo con errores aleatorios y separarlos en tiempo real hacia Postgres.*

* [X] **3.1. Preparar `producer/sample_data.csv`:** Guardar las filas de ejemplo (y ampliar algunas más para tener variedad de fechas, colores y países).
* [X] **3.2. Programar `producer/generator.py` y `producer/requirements.txt`:**
  * Leer `sample_data.csv` en bucle generando nuevos `tag_id` y fechas.
  * Inyectar errores aleatorios en un porcentaje de mensajes (ej. `click_count` negativo o texto, `date_tag` inválida, país vacío/mal escrito, campo faltante).
  * Enviar los mensajes a Kafka (`tag_events`).
* [X] **3.3. Programar `consumer_ingest/consumer.py` y `consumer_errors.py` (más `requirements.txt`):**
  * `consumer.py`: lee de `tag_events`; si el mensaje cumple reglas mínimas de estructura/tipos, lo inserta en `raw.tag_events`; si falla validación básica, lo publica en el topic `tag_errors`.
  * `consumer_errors.py`: lee de `tag_errors` e inserta en `raw.tag_errors` registrando el motivo del fallo.
* [ ] **3.4. Crear `producer/Dockerfile` y `consumer_ingest/Dockerfile`:** Empaquetar ambos servicios y añadirlos a `docker-compose.yml` (usando la imagen de `consumer_ingest` para lanzar dos contenedores: `consumer_valid` y `consumer_errors`).
* [ ] **3.5. Verificación Fase 3:** Dejar correr el flujo 1–2 minutos y comprobar con SQL que `raw.tag_events` y `raw.tag_errors` reciben registros continuamente.

---

## Fase 4: Transformación SQL y Reglas de Calidad (`sql/`)
*Objetivo: Construir la lógica ETL batch que limpia, agrega y valida los datos.*

* [ ] **4.1. Escribir `sql/02_transform_clean.sql`:**
  * Leer desde `raw.tag_events` los registros pendientes o del intervalo correspondiente.
  * Normalizar `country` (unificar variantes a código o nombre estándar) y `color` (capitalización uniforme).
  * Deduplicar por `tag_id` e insertar en `clean.tag_events` de forma **idempotente** (`ON CONFLICT (tag_id) DO UPDATE`).
* [ ] **4.2. Escribir `sql/03_build_marts.sql`:**
  * Recalcular `analytics.daily_tag_metrics` a partir de `clean.tag_events` usando `INSERT ... ON CONFLICT ... DO UPDATE`.
* [ ] **4.3. Escribir `sql/04_quality_checks.sql`:**
  * Consultas de control: verificar que no haya nulos en campos críticos, que `click_count >= 0` en `clean.tag_events` y que la tabla `clean` tenga registros recientes.
* [ ] **4.4. Verificación Fase 4:** Ejecutar los tres scripts SQL manualmente dos veces seguidas y comprobar que `clean` y `analytics` tienen datos limpios y **no se duplican filas**.

---

## Fase 5: Orquestación con Airflow (`airflow/`)
*Objetivo: Automatizar la ejecución periódica de las transformaciones y controles de calidad.*

* [ ] **5.1. Añadir Airflow a `docker-compose.yml`:** Configurar `airflow-init`, `airflow-webserver` y `airflow-scheduler` apuntando a `airflow_db` y montando `./airflow/dags`, `./airflow/logs`, `./airflow/config` y `./sql`.
* [ ] **5.2. Programar `airflow/dags/etl_pipeline.py`:** Crear un DAG programado (por ejemplo cada 10 o 15 minutos) con estas tareas encadenadas:
  1. `check_raw_data` (comprueba si hay datos nuevos en `raw.tag_events`).
  2. `transform_to_clean` (ejecuta `02_transform_clean.sql`).
  3. `build_analytics_marts` (ejecuta `03_build_marts.sql`).
  4. `run_quality_checks` (ejecuta `04_quality_checks.sql` y falla la tarea si alguna regla no se cumple).
* [ ] **5.3. Verificación Fase 5:** Entrar a la interfaz web de Airflow (`localhost:8080`), activar el DAG, lanzar una ejecución manual y verificar que todas las tareas terminan en verde.

---

## Fase 6: Visualización en Grafana y Documentación
*Objetivo: Exponer los resultados en un dashboard y dejar el proyecto listo para enseñar.*

* [ ] **6.1. Conectar Grafana a PostgreSQL:** Añadir el datasource hacia `etl_warehouse` en `localhost:3000`.
* [ ] **6.2. Crear el dashboard con paneles clave:**
  * KPIs superiores: total eventos limpios, total errores capturados (% de error), total de clics.
  * Gráfico de barras: clics por `country` y `color` (desde `analytics.daily_tag_metrics`).
  * Serie temporal: evolución de clics por `date_tag`.
  * Tabla/gráfico de monitoreo: top motivos de error desde `raw.tag_errors`.
* [ ] **6.3. Guardar configuración de Grafana:** Crear carpeta `grafana/` y exportar el JSON del dashboard para que quede versionado en el repo.
* [ ] **6.4. Completar `README.md`:** Documentar la arquitectura del flujo, instrucciones de arranque (`docker compose up`), decisiones técnicas y capturas del DAG en Airflow y del dashboard en Grafana.