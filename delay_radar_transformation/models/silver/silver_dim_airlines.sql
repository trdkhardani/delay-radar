{{ config(order_by='airline_iata') }}

WITH source AS (
  SELECT * FROM {{ source('delay_radar_raw', 'airlines') }}
  WHERE NULLIF(trimBoth(airline_iata), '') IS NOT NULL
),

cleaned AS (
  SELECT
    COALESCE(NULLIF(trimBoth(airline_iata), ''), 'XX')      AS airline_iata,
    COALESCE(NULLIF(trimBoth(airline_icao), ''), 'XXX')     AS airline_icao,
    COALESCE(NULLIF(trimBoth(airline_name), ''), 'Unknown') AS airline_name,
    now64(3, 'UTC')                                         AS processed_at
  FROM
    source
),

deduplicated AS (
  SELECT
    *,
    row_number() OVER (PARTITION BY airline_iata ORDER BY airline_iata ASC) AS _row_num
  FROM
    cleaned
)

SELECT * EXCEPT (_row_num)
FROM deduplicated
WHERE _row_num = 1