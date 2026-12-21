-- grain: 1 row = 1 airport (airport_code)

WITH airports AS (
    SELECT origin AS airport_code, origin_city_name AS city_name, origin_state AS state
    FROM {{ ref('stg_bts_flights') }}

    UNION

    SELECT dest AS airport_code, dest_city_name AS city_name, dest_state AS state
    FROM {{ ref('stg_bts_flights') }}
)

SELECT * FROM airports
