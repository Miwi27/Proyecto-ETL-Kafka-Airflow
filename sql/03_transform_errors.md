## Explicación de `sql/03_transform_errors.sql` (`raw.tag_errors` → `clean.tag_errors`)

Esta consulta lee los registros de fallo almacenados en `raw.tag_errors`, extrae y estructura el código de error, el campo afectado, el detalle limpio y el `tag_id` (cuando es recuperable), y carga el resultado de forma idempotente en `clean.tag_errors` mediante dos CTEs encadenadas (`WITH ...`) y un `INSERT`.

### 1. `parsed_errors`: extracción de código, detalle y `tag_id`
Obtiene los errores pendientes de procesar desde `raw.tag_errors` (conservando `e.id` como `raw_error_id` y `e.ingested_at` como `raw_ingested_at`):
* **`parsed_code`**: extrae el código numérico dentro de `ERROR (<codigo>): ...` usando `SUBSTRING(..., '^ERROR\s*\(([0-9]+)\)\s*:')`. Si el texto no sigue ese patrón o queda vacío, recurre a `'000'` mediante `COALESCE` y `NULLIF`.
* **`parsed_detail`**: elimina el prefijo `ERROR (<codigo>): ` con `REGEXP_REPLACE` y aplica `TRIM` para dejar solo el mensaje descriptivo. Si no coincide el prefijo, conserva `e.error_reason` como respaldo.
* **`extracted_tag_id`**: busca `"tag_id": <entero>` en `raw_payload` mediante expresión regular (`~ '"tag_id"\s*:\s*-?[0-9]+'`) y lo convierte a `BIGINT` (`SUBSTRING` con captura `(-?[0-9]+)`). Al operar sobre texto en lugar de forzar `::jsonb`, evita errores de parseo si el JSON llegó roto o incompleto, devolviendo `NULL` cuando no existe un `tag_id` numérico.
* **Filtro de pendientes e idempotencia previa**: `WHERE NOT EXISTS (...)` evita reprocesar errores que ya estén en `clean.tag_errors` (`c.raw_error_id = e.id`), e incluye un filtro de intervalo temporal comentado (`e.ingested_at >= NOW() - INTERVAL '1 hour'`) para ejecuciones incrementales desde Airflow.

### 2. `mapped_errors`: asignación de `field_name` y tipado
Estandariza los tipos de columna y clasifica qué campo originó el problema a partir de `parsed_code`:
* **`error_code` (`VARCHAR(50)`)**: castea el código extraído (por ejemplo, `400`–`407` o `000`).
* **`field_name` (`VARCHAR(50)`)**: mapea cada código a su campo correspondiente:
  * `'400'` → `'payload'` (JSON malformado o no es un objeto).
  * `'401'` → identifica el campo concreto mencionado en `parsed_detail` mediante `~*` (insensible a mayúsculas/minúsculas: `tag_id`, `post_id`, `product_id`, `user_id`, `date_tag`, `color`, `click_count`, `country`), o `'required_fields'` si no coincide ninguno.
  * `'402'` → `'ids'` (IDs inválidos o no numéricos).
  * `'403'` y `'404'` → `'click_count'` (no numérico/booleano o negativo).
  * `'405'` → `'date_tag'` (fecha inválida).
  * `'406'` → `'country'` (país vacío o no admitido).
  * `'407'` → `'color'` (color vacío).
  * Cualquier otro código → `'unknown'`.
* **`error_detail`**: pasa el detalle limpio ya recortado junto con `raw_ingested_at`.

### 3. `INSERT INTO clean.tag_errors`: carga idempotente
Inserta los registros estructurados en `clean.tag_errors` asignando `processed_at = NOW()` y utilizando `ON CONFLICT (raw_error_id) DO NOTHING` para garantizar que repetir la consulta nunca duplique ni sobrescriba errores ya cargados.

### Consideración técnica
La extracción de `tag_id` mediante expresión regular sobre texto es resiliente frente a JSON truncados o inválidos, aunque si en algún payload existiera una clave `"tag_id"` anidada dentro de un subobjeto no principal, capturaría la primera coincidencia numérica encontrada con ese patrón.