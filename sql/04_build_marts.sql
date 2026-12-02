-- ============================================================================
-- Construcción de marts analíticos (analytics.daily_tag_metrics)
-- ============================================================================

WITH aggregated_metrics AS (
    SELECT
        date_tag,
        country,
        color,
        COUNT(*) AS total_events,
        SUM(click_count) AS total_clicks,
        COUNT(DISTINCT user_id) AS unique_users
    FROM clean.tag_events
    -- Ejemplo de filtro incremental por fechas afectadas (útil en Airflow):
    -- WHERE date_tag >= CURRENT_DATE - INTERVAL '7 days'
    GROUP BY date_tag, country, color
)
INSERT INTO analytics.daily_tag_metrics (
    date_tag,
    country,
    color,
    total_events,
    total_clicks,
    unique_users,
    updated_at
)
SELECT
    date_tag,
    country,
    color,
    total_events,
    total_clicks,
    unique_users,
    NOW()
FROM aggregated_metrics
ON CONFLICT (date_tag, country, color)
DO UPDATE SET
    total_events = EXCLUDED.total_events,
    total_clicks = EXCLUDED.total_clicks,
    unique_users = EXCLUDED.unique_users,
    updated_at = NOW();