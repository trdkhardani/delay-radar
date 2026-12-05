{{ config(order_by='') }}

SELECT
    arl.airline_iata AS airline_iata,
    arl.airline_name AS airline_name,
    countIf(actual_departure <> 'Not Set' AND f.punctuality_status = 'ON_TIME') AS on_time_flights,
    count() AS all_flights,
    round(on_time_flights / all_flights * 100, 2) AS on_time_rate_pct,
    round(AVG(departure_delay), 2) AS average_delay_mins
FROM {{ ref('silver_fct_flights') }} f
INNER JOIN {{ ref('silver_dim_airlines') }} arl ON f.airline_iata = arl.airline_iata
GROUP BY
  airline_iata,
  airline_name
ORDER BY
  on_time_rate_pct DESC,
  all_flights DESC,
  average_delay_mins ASC