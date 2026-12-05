{{ config(order_by='') }}

SELECT
    arp.airport_iata AS airport_iata,
    arp.airport_name AS airport_name,
    countIf(f.actual_departure <> 'Not Set' AND f.punctuality_status = 'ON_TIME') AS on_time_flights,
    count() AS all_flights,
    round(on_time_flights / all_flights * 100, 2) AS on_time_rate_pct,
    round(AVG(f.departure_delay), 2) AS average_delay_mins
FROM {{ ref('silver_fct_flights') }} f
INNER JOIN {{ ref('silver_dim_airports') }} arp ON f.departure_airport_iata = arp.airport_iata
GROUP BY
  airport_iata,
  airport_name
ORDER BY
  on_time_rate_pct DESC,
  all_flights DESC,
  average_delay_mins ASC