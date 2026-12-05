{{ config(order_by='departure_airport_iata') }}

WITH source AS (
  SELECT * FROM {{ source('delay_radar_raw', 'flights') }}
  WHERE NULLIF(trimBoth(flight_iata), '') IS NOT NULL
),

cleaned AS (
  SELECT
    CONCAT(COALESCE(NULLIF(trimBoth(flight_iata), ''), 'XXXXX'), '_', generateUUIDv4())  AS flight_id,
    COALESCE(NULLIF(trimBoth(airline_iata), ''), 'XX')              AS airline_iata,
    COALESCE(NULLIF(trimBoth(departure_airport_iata), ''), 'XXX')   AS departure_airport_iata,
    COALESCE(NULLIF(trimBoth(arrival_airport_iata), ''), 'XXX')     AS arrival_airport_iata,
    COALESCE(NULLIF(trimBoth(flight_iata), ''), 'XXXXX')     AS flight_iata,
    COALESCE(NULLIF(trimBoth(flight_date), ''), 'Not Set')     AS flight_date,
    COALESCE(NULLIF(trimBoth(flight_status), ''), 'Unknown')     AS flight_status,
    COALESCE(toUInt32(departure_delay), 0)     AS departure_delay,
    COALESCE(NULLIF(trimBoth(scheduled_departure), ''), 'Unscheduled')     AS scheduled_departure,
    COALESCE(NULLIF(trimBoth(estimated_departure), ''), 'Not Set')     AS estimated_departure,
    COALESCE(NULLIF(trimBoth(actual_departure), ''), 'Not Set')     AS actual_departure,
    multiIf(
      departure_delay < 15, 'ON_TIME',
      departure_delay BETWEEN 15 AND 44, 'MINOR_DELAY',
      departure_delay BETWEEN 45 AND 179, 'MAJOR_DELAY',
      'SEVERE_DELAY'
    ) AS punctuality_status,
    COALESCE(NULLIF(trimBoth(flight_number), ''), 'XXXX')     AS flight_number,
    now64(3, 'UTC')                                                 AS processed_at
  FROM
    source
),

deduplicated AS (
  SELECT
    *,
    row_number() OVER (
      PARTITION BY
        flight_iata,
        departure_airport_iata,
        scheduled_departure
      ORDER BY
        (actual_departure = 'Not Set') ASC,  -- rows with an actual_departure first
        actual_departure DESC                -- then the latest actual_departure
    ) AS _row_num
  FROM
    cleaned
)

SELECT * EXCEPT (_row_num)
FROM deduplicated
WHERE _row_num = 1