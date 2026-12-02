-- ============================================================================
-- Controles de calidad de datos (Quality Checks)
-- Si alguna regla crítica falla, lanza una excepción para detener el pipeline.
-- ============================================================================

DO $$
DECLARE
    v_invalid_clean_clicks BIGINT;
    v_null_clean_fields BIGINT;
    v_future_clean_dates BIGINT;
    v_invalid_error_codes BIGINT;
    v_mismatched_events BIGINT;
    v_mismatched_clicks BIGINT;
    v_invalid_mart_metrics BIGINT;
BEGIN
    -- 1. En clean.tag_events todos los eventos deben tener click_count > 0
    SELECT COUNT(*)
    INTO v_invalid_clean_clicks
    FROM clean.tag_events
    WHERE click_count IS NULL OR click_count <= 0;

    IF v_invalid_clean_clicks > 0 THEN
        RAISE EXCEPTION 'QUALITY CHECK FAILED [clean.tag_events]: % filas con click_count <= 0 o NULL',
            v_invalid_clean_clicks;
    END IF;

    -- 2. Campos obligatorios no nulos ni vacíos en clean.tag_events
    SELECT COUNT(*)
    INTO v_null_clean_fields
    FROM clean.tag_events
    WHERE tag_id IS NULL
       OR post_id IS NULL
       OR product_id IS NULL
       OR user_id IS NULL
       OR date_tag IS NULL
       OR country IS NULL OR TRIM(country) = ''
       OR color IS NULL OR TRIM(color) = '';

    IF v_null_clean_fields > 0 THEN
        RAISE EXCEPTION 'QUALITY CHECK FAILED [clean.tag_events]: % filas con campos obligatorios nulos o vacíos',
            v_null_clean_fields;
    END IF;

    -- 3. Evitar fechas futuras absurdas en clean.tag_events
    SELECT COUNT(*)
    INTO v_future_clean_dates
    FROM clean.tag_events
    WHERE date_tag > CURRENT_DATE;

    IF v_future_clean_dates > 0 THEN
        RAISE EXCEPTION 'QUALITY CHECK FAILED [clean.tag_events]: % filas con date_tag futura (> CURRENT_DATE)',
            v_future_clean_dates;
    END IF;

    -- 4. En clean.tag_errors todo error_code debe tener formato numérico válido
    SELECT COUNT(*)
    INTO v_invalid_error_codes
    FROM clean.tag_errors
    WHERE error_code IS NULL
       OR error_code !~ '^[0-9]{3}$'
       OR error_detail IS NULL
       OR TRIM(error_detail) = '';

    IF v_invalid_error_codes > 0 THEN
        RAISE EXCEPTION 'QUALITY CHECK FAILED [clean.tag_errors]: % filas con error_code o error_detail inválidos',
            v_invalid_error_codes;
    END IF;

    -- 5. Coherencia de conteo de eventos entre clean.tag_events y analytics.daily_tag_metrics
    SELECT
        COALESCE((SELECT COUNT(*) FROM clean.tag_events), 0)
        - COALESCE((SELECT SUM(total_events) FROM analytics.daily_tag_metrics), 0)
    INTO v_mismatched_events;

    IF v_mismatched_events <> 0 THEN
        RAISE EXCEPTION 'QUALITY CHECK FAILED [analytics]: diferencia de % eventos entre clean.tag_events y analytics.daily_tag_metrics',
            v_mismatched_events;
    END IF;

    -- 6. Coherencia de clics totales entre clean.tag_events y analytics.daily_tag_metrics
    SELECT
        COALESCE((SELECT SUM(click_count) FROM clean.tag_events), 0)
        - COALESCE((SELECT SUM(total_clicks) FROM analytics.daily_tag_metrics), 0)
    INTO v_mismatched_clicks;

    IF v_mismatched_clicks <> 0 THEN
        RAISE EXCEPTION 'QUALITY CHECK FAILED [analytics]: diferencia de % clics entre clean.tag_events y analytics.daily_tag_metrics',
            v_mismatched_clicks;
    END IF;

    -- 7. Métricas positivas y coherentes en analytics.daily_tag_metrics
    SELECT COUNT(*)
    INTO v_invalid_mart_metrics
    FROM analytics.daily_tag_metrics
    WHERE total_events <= 0
       OR total_clicks <= 0
       OR unique_users <= 0
       OR total_clicks < total_events;

    IF v_invalid_mart_metrics > 0 THEN
        RAISE EXCEPTION 'QUALITY CHECK FAILED [analytics.daily_tag_metrics]: % filas con métricas incoherentes',
            v_invalid_mart_metrics;
    END IF;

    RAISE NOTICE 'ALL QUALITY CHECKS PASSED SUCCESSFULLY';
END $$;