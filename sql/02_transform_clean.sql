-- ============================================================================
-- Transformación de raw.tag_events hacia clean.tag_events
-- ============================================================================

WITH filtered_raw AS (
    SELECT
        r.id AS raw_id,
        r.tag_id,
        r.post_id,
        r.product_id,
        r.user_id,
        TRIM(r.date_tag) AS date_tag_raw,
        TRIM(r.color) AS color_raw,
        r.click_count,
        TRIM(r.country) AS country_raw,
        r.ingested_at
    FROM raw.tag_events r
    WHERE r.tag_id IS NOT NULL
      AND r.post_id IS NOT NULL
      AND r.product_id IS NOT NULL
      AND r.user_id IS NOT NULL
      AND r.click_count IS NOT NULL
      AND r.click_count > 0
      AND r.date_tag IS NOT NULL
      AND TRIM(r.date_tag) ~ '^\d{4}-\d{2}-\d{2}$'
      AND r.country IS NOT NULL
      AND TRIM(r.country) <> ''
      AND r.color IS NOT NULL
      AND TRIM(r.color) <> ''
      -- Ejemplo de filtro por intervalo (útil al invocar desde Airflow):
      -- AND r.ingested_at >= NOW() - INTERVAL '1 hour'
),
typed_and_normalized AS (
    SELECT
        tag_id,
        post_id,
        product_id,
        user_id,
        CAST(date_tag_raw AS DATE) AS date_tag,
        CAST(
            UPPER(LEFT(color_raw, 1)) || LOWER(SUBSTRING(color_raw FROM 2))
            AS VARCHAR(30)
        ) AS color,
        click_count,
        CAST(
            CASE LOWER(country_raw)
                WHEN 'españa' THEN 'España'
                WHEN 'espana' THEN 'España'
                WHEN 'spain' THEN 'España'
                WHEN 'es' THEN 'España'
                WHEN 'francia' THEN 'Francia'
                WHEN 'france' THEN 'Francia'
                WHEN 'fr' THEN 'Francia'
                WHEN 'uk' THEN 'UK'
                WHEN 'united kingdom' THEN 'UK'
                WHEN 'gb' THEN 'UK'
                WHEN 'eeuu' THEN 'EEUU'
                WHEN 'ee.uu.' THEN 'EEUU'
                WHEN 'usa' THEN 'EEUU'
                WHEN 'us' THEN 'EEUU'
                WHEN 'argentina' THEN 'Argentina'
                WHEN 'ar' THEN 'Argentina'
                ELSE UPPER(LEFT(country_raw, 1)) || LOWER(SUBSTRING(country_raw FROM 2))
            END
            AS VARCHAR(50)
        ) AS country,
        ingested_at,
        raw_id
    FROM filtered_raw
),
deduplicated_batch AS (
    SELECT
        tag_id,
        post_id,
        product_id,
        user_id,
        date_tag,
        color,
        click_count,
        country,
        ROW_NUMBER() OVER (
            PARTITION BY tag_id, post_id, product_id, user_id, date_tag, color, country
            ORDER BY click_count DESC, ingested_at DESC, raw_id DESC
        ) AS rn
    FROM typed_and_normalized
)
INSERT INTO clean.tag_events (
    tag_id,
    post_id,
    product_id,
    user_id,
    date_tag,
    color,
    click_count,
    country,
    processed_at
)
SELECT
    d.tag_id,
    d.post_id,
    d.product_id,
    d.user_id,
    d.date_tag,
    d.color,
    d.click_count,
    d.country,
    NOW()
FROM deduplicated_batch d
WHERE d.rn = 1
  AND NOT EXISTS (
      SELECT 1
      FROM clean.tag_events c
      WHERE c.tag_id = d.tag_id
        AND c.post_id = d.post_id
        AND c.product_id = d.product_id
        AND c.user_id = d.user_id
        AND c.date_tag = d.date_tag
        AND c.color = d.color
        AND c.country = d.country
        AND c.click_count = d.click_count
  );