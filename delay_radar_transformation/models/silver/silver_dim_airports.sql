{{ config(order_by='airport_iata') }}

WITH source AS (
  SELECT * FROM {{ source('delay_radar_raw', 'airports') }}
  WHERE NULLIF(trimBoth(airport_iata), '') IS NOT NULL
),

cleaned AS (
  SELECT
    COALESCE(NULLIF(trimBoth(airport_iata), ''), 'XXX')           AS airport_iata,
    COALESCE(NULLIF(trimBoth(airport_icao), ''), 'XXXX')          AS airport_icao,
    COALESCE(NULLIF(trimBoth(airport_name), ''), 'Unknown')       AS airport_name,
    COALESCE(NULLIF(trimBoth(airport_timezone), ''), 'Unknown')   AS airport_timezone,
    now64(3, 'UTC')                                               AS processed_at
  FROM
    source
),

deduplicated AS (
  SELECT
    *,
    row_number() OVER (PARTITION BY airport_iata ORDER BY airport_iata ASC) AS _row_num
  FROM
    cleaned
)

SELECT * EXCEPT (_row_num)
FROM deduplicated
WHERE _row_num = 1