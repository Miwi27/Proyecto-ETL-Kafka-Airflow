-- ============================================================================
-- Transformación de raw.tag_errors hacia clean.tag_errors
-- ============================================================================

WITH parsed_errors AS (
    SELECT
        e.id AS raw_error_id,
        e.raw_payload,
        e.error_reason,
        e.ingested_at AS raw_ingested_at,
        -- Extrae el código numérico dentro de ERROR (<codigo>): ...
        COALESCE(
            NULLIF(SUBSTRING(e.error_reason FROM '^ERROR\s*\(([0-9]+)\)\s*:'), ''),
            '000'
        ) AS parsed_code,
        -- Extrae el texto posterior a "ERROR (<codigo>): "
        TRIM(
            COALESCE(
                NULLIF(REGEXP_REPLACE(e.error_reason, '^ERROR\s*\([0-9]+\)\s*:\s*', ''), ''),
                e.error_reason
            )
        ) AS parsed_detail,
        -- Extracción segura de tag_id sin forzar cast ::jsonb si el payload está roto
        CASE
            WHEN e.raw_payload IS NOT NULL
             AND e.raw_payload ~ '"tag_id"\s*:\s*-?[0-9]+'
            THEN CAST(
                SUBSTRING(e.raw_payload FROM '"tag_id"\s*:\s*(-?[0-9]+)')
                AS BIGINT
            )
            ELSE NULL
        END AS extracted_tag_id
    FROM raw.tag_errors e
    WHERE NOT EXISTS (
        SELECT 1
        FROM clean.tag_errors c
        WHERE c.raw_error_id = e.id
    )
    -- Ejemplo de filtro por intervalo (útil al invocar desde Airflow):
    -- AND e.ingested_at >= NOW() - INTERVAL '1 hour'
),
mapped_errors AS (
    SELECT
        raw_error_id,
        extracted_tag_id AS tag_id,
        CAST(parsed_code AS VARCHAR(50)) AS error_code,
        CAST(
            CASE parsed_code
                WHEN '400' THEN 'payload'
                WHEN '401' THEN
                    CASE
                        WHEN parsed_detail ~* 'tag_id' THEN 'tag_id'
                        WHEN parsed_detail ~* 'post_id' THEN 'post_id'
                        WHEN parsed_detail ~* 'product_id' THEN 'product_id'
                        WHEN parsed_detail ~* 'user_id' THEN 'user_id'
                        WHEN parsed_detail ~* 'date_tag' THEN 'date_tag'
                        WHEN parsed_detail ~* 'color' THEN 'color'
                        WHEN parsed_detail ~* 'click_count' THEN 'click_count'
                        WHEN parsed_detail ~* 'country' THEN 'country'
                        ELSE 'required_fields'
                    END
                WHEN '402' THEN 'ids'
                WHEN '403' THEN 'click_count'
                WHEN '404' THEN 'click_count'
                WHEN '405' THEN 'date_tag'
                WHEN '406' THEN 'country'
                WHEN '407' THEN 'color'
                ELSE 'unknown'
            END
            AS VARCHAR(50)
        ) AS field_name,
        parsed_detail AS error_detail,
        raw_ingested_at
    FROM parsed_errors
)
INSERT INTO clean.tag_errors (
    raw_error_id,
    tag_id,
    error_code,
    field_name,
    error_detail,
    raw_ingested_at,
    processed_at
)
SELECT
    raw_error_id,
    tag_id,
    error_code,
    field_name,
    error_detail,
    raw_ingested_at,
    NOW()
FROM mapped_errors
ON CONFLICT (raw_error_id) DO NOTHING;