-- grain: 1 row = 1 scheduled flight leg (cancelled flights included)
-- key: flight_date, airline, flight_number, origin, dest

WITH source AS (
    SELECT * FROM {{ source('bronze', 'bts_flights')}}
),
renamed AS (
    SELECT
        CAST(flightdate AS DATE) AS flight_date,
        reporting_airline AS airline,
        flight_number_reporting_airline AS flight_number,
        origin,
        dest,
        origincityname AS origin_city_name,
        originstate AS origin_state,
        destcityname AS dest_city_name,
        deststate AS dest_state,
        CAST(depdelay AS DOUBLE) AS dep_delay,
        CASE cancelled
            WHEN '0.00' THEN false
            WHEN '1.00' THEN true
            ELSE NULL
        END AS is_cancelled
    FROM source
)

SELECT * FROM renamed
