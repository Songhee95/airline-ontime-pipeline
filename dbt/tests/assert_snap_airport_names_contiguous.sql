-- Each airport's versions must line up end-to-start: no gap, no overlap.
-- Returns the bad rows; the test fails if any row comes back.

WITH versions AS (
    SELECT
        airport_code,
        dbt_valid_from,
        LAG(dbt_valid_to) OVER (PARTITION BY airport_code ORDER BY dbt_valid_from) AS prev_valid_to
    FROM {{ ref('snap_airport_names') }}
)

SELECT *
FROM versions
WHERE prev_valid_to IS NOT NULL
    AND prev_valid_to <> dbt_valid_from
