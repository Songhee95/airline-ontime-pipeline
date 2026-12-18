-- grain: 1 row = 1 scheduled flight leg (cancelled flights included)
-- key: flight_date, airline, flight_number, origin, dest

SELECT
    flight_date,
    airline,
    flight_number,
    origin,
    dest,
    dep_delay,
    is_cancelled
FROM {{ ref('stg_bts_flights') }}
