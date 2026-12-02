## Explicación de `sql/02_transform_clean.sql` (`raw.tag_events` → `clean.tag_events`)

Esta consulta toma los eventos ingresados en `raw.tag_events`, aplica reglas de calidad y normalización, elimina duplicados dentro del lote y carga los registros válidos en `clean.tag_events` de forma idempotente mediante CTEs encadenadas (`WITH ...`).

### 1. `filtered_raw`: filtrado inicial y limpieza de espacios
Lee desde `raw.tag_events`, recorta espacios en blanco (`TRIM`) en los campos de texto y conserva únicamente las filas que cumplen las condiciones mínimas:
* Ningún identificador (`tag_id`, `post_id`, `product_id`, `user_id`) ni `click_count` es `NULL`.
* `click_count > 0` para descartar eventos sin clics o con valores negativos.
* `date_tag` cumple el patrón `^\d{4}-\d{2}-\d{2}$` tras `TRIM` para verificar el formato `YYYY-MM-DD`.
* `country` y `color` no son nulos ni cadenas vacías tras `TRIM`.
* Incluye un filtro temporal comentado (`ingested_at >= NOW() - INTERVAL '1 hour'`) pensado para ejecuciones incrementales desde Airflow.

### 2. `typed_and_normalized`: tipado y estandarización de valores
Convierte los campos al tipo definitivo de `clean.tag_events` y unifica formatos:
* **`date_tag` (`DATE`)**: convierte el texto validado a tipo fecha real de PostgreSQL.
* **`color` (`VARCHAR(30)`)**: capitaliza el texto (`UPPER(LEFT(...)) || LOWER(SUBSTRING(... FROM 2))`), por ejemplo `rojo` o `ROJO` → `Rojo`.
* **`country` (`VARCHAR(50)`)**: unifica variantes (nombres en otro idioma, códigos o mayúsculas/minúsculas como `spain`, `es`, `usa`, `ee.uu.`, `gb`) hacia valores estándar (`España`, `EEUU`, `UK`, `Francia`, `Argentina`) y capitaliza cualquier otro valor que no esté en el mapeo.

### 3. `deduplicated_batch`: deduplicación dentro del lote con `ROW_NUMBER()`
Cuando en un mismo lote llegan varias filas con la misma combinación de negocio (`tag_id`, `post_id`, `product_id`, `user_id`, `date_tag`, `color`, `country`):
* **`PARTITION BY ...`**: agrupa las filas que comparten esa clave de negocio en una misma partición.
* **`ORDER BY click_count DESC, ingested_at DESC, raw_id DESC`**: ordena cada partición colocando primero la fila con mayor `click_count` y, en caso de empate, la más reciente por `ingested_at` y luego por `raw_id`.
* **`ROW_NUMBER() ... AS rn`**: asigna `1, 2, 3...` según ese orden dentro de cada partición. Aún no elimina filas; el corte se hace después al filtrar `WHERE d.rn = 1`.

### 4. `INSERT INTO clean.tag_events`: inserción idempotente
Inserta en `clean.tag_events` estableciendo `processed_at = NOW()` y aplicando dos filtros:
* **`WHERE d.rn = 1`**: se queda únicamente con la fila ganadora de cada grupo duplicado (por ejemplo, la de mayor `click_count`).
* **`AND NOT EXISTS (...)`**: impide volver a insertar filas idénticas si ya existen en `clean.tag_events`, garantizando la idempotencia al repetir el script.

### Consideración técnica
La expresión `^\d{4}-\d{2}-\d{2}$` valida el formato del texto, no que la fecha exista en el calendario (por ejemplo, `2026-02-30` pasaría el regex y fallaría al hacer `CAST(... AS DATE)`).