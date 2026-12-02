## Explicación de `sql/05_quality_checks.sql` (Controles de calidad de datos)

Este script ejecuta un bloque anónimo de PL/pgSQL (`DO $$... END$$;`) que audita la integridad y las reglas de negocio de las capas `clean` y `analytics`. Si detecta algún incumplimiento, lanza una excepción (`RAISE EXCEPTION`) con un mensaje descriptivo para detener la ejecución del pipeline (o marcar la tarea con error en Airflow).

### 1. Declaración de variables y estructura (`DECLARE` / `BEGIN ... END`)
* Define variables de tipo `BIGINT` (`v_invalid_clean_clicks`, `v_null_clean_fields`, `v_future_clean_dates`, `v_invalid_error_codes`, `v_mismatched_events`, `v_mismatched_clicks`, `v_invalid_mart_metrics`) para almacenar los resultados de cada comprobación.
* Evalúa las reglas de forma secuencial: ante la primera condición que supere el umbral permitido, `RAISE EXCEPTION` aborta el bloque y devuelve el detalle del fallo.
* Si todas las validaciones se superan, emite `RAISE NOTICE 'ALL QUALITY CHECKS PASSED SUCCESSFULLY';`.

### 2. Controles aplicados sobre `clean.tag_events`
* **Clics válidos (`click_count > 0`)**: cuenta filas con `click_count` nulo o `<= 0` y falla si existe alguna.
* **Campos obligatorios completos**: comprueba que `tag_id`, `post_id`, `product_id`, `user_id` y `date_tag` no sean `NULL`, y que `country` y `color` no estén nulos ni vacíos tras `TRIM`.
* **Sin fechas futuras**: verifica que no existan registros con `date_tag > CURRENT_DATE`.

### 3. Control aplicado sobre `clean.tag_errors`
* **Formato de `error_code` y `error_detail`**: comprueba que `error_code` no sea nulo, cumpla el patrón de tres dígitos (`^[0-9]{3}$`) y que `error_detail` contenga texto no vacío tras `TRIM`.

### 4. Controles de coherencia y métricas en `analytics.daily_tag_metrics`
* **Cuadre de eventos (`COUNT(*)` vs. `SUM(total_events)`)**: compara el total de filas en `clean.tag_events` con la suma de `total_events` en `analytics.daily_tag_metrics` (usando `COALESCE(..., 0)` para tablas vacías) y exige diferencia `0`.
* **Cuadre de clics (`SUM(click_count)` vs. `SUM(total_clicks)`)**: compara el total de clics limpios frente a la suma de `total_clicks` en el mart y exige diferencia `0`.
* **Coherencia de métricas agregadas**: verifica que ninguna fila tenga `total_events <= 0`, `total_clicks <= 0`, `unique_users <= 0` ni `total_clicks < total_events` (ya que cada evento limpio aporta al menos `1` clic).

### Consideración técnica
Los controles de cuadre de totales (`5` y `6`) comparan los acumulados globales de `clean.tag_events` y `analytics.daily_tag_metrics`; si en el futuro `04_build_marts.sql` se restringe a un rango parcial de fechas, conviene alinear también estos dos controles al mismo filtro para evitar falsos positivos.