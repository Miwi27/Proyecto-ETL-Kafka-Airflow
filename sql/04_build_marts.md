## Explicación de `sql/04_build_marts.sql` (`clean.tag_events` → `analytics.daily_tag_metrics`)

Esta consulta agrega los eventos limpios almacenados en `clean.tag_events` para construir o actualizar la tabla analítica `analytics.daily_tag_metrics` mediante una CTE (`aggregated_metrics`) y una sentencia `INSERT ... ON CONFLICT ... DO UPDATE` (`UPSERT`).

### 1. `aggregated_metrics`: agregación por dimensión y día
Agrupa los registros de `clean.tag_events` por la granularidad del mart (`date_tag`, `country`, `color`) y calcula tres métricas clave por grupo:
* **`total_events`**: número de eventos limpios (`COUNT(*)`) registrados para esa combinación de fecha, país y color.
* **`total_clicks`**: suma total de clics (`SUM(click_count)`) acumulados en esos eventos.
* **`unique_users`**: cantidad de usuarios distintos (`COUNT(DISTINCT user_id)`) que interactuaron en ese grupo.
* Incluye un filtro incremental comentado (`date_tag >= CURRENT_DATE - INTERVAL '7 days'`) como referencia para cuando se orqueste por ventana de fechas desde Airflow.

### 2. `INSERT INTO analytics.daily_tag_metrics ... ON CONFLICT ... DO UPDATE`: carga idempotente (`UPSERT`)
Inserta las métricas agregadas en `analytics.daily_tag_metrics` asignando `updated_at = NOW()` y gestionando los conflictos sobre la clave primaria compuesta `(date_tag, country, color)`:
* **Si la combinación `(date_tag, country, color)` aún no existe**: inserta la fila nueva con sus métricas y la marca de tiempo de actualización.
* **Si ya existe (`ON CONFLICT (date_tag, country, color) DO UPDATE`)**: recalcula y sobrescribe `total_events`, `total_clicks` y `unique_users` con los valores recién calculados (`EXCLUDED.*`) y actualiza `updated_at = NOW()`, evitando duplicados y permitiendo reejecuciones seguras.

### Consideración técnica
Al usar `COUNT(DISTINCT user_id)` por grupo `(date_tag, country, color)`, cualquier recálculo futuro filtrado por fechas debe hacerse sobre el rango completo de días afectado y agrupando de nuevo por `(date_tag, country, color)`, ya que `unique_users` no es aditivo entre distintos cortes o días si un mismo usuario aparece en más de uno.