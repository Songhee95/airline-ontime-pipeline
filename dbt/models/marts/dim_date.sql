-- grain: 1 row = 1 calendar date  (date_key)
-- range: fixed, not current_date

WITH spine AS (
    {{
        dbt_utils.date_spine(
            datepart="day",
            start_date = "CAST('2025-01-01' AS DATE)",
            end_date = "CAST('2027-01-01' AS DATE)"
        )
    }}
)

SELECT
    CAST(date_day AS DATE) AS date_day,
    YEAR(date_day) AS year,
    QUARTER(date_day) AS quarter,
    MONTH(date_day) AS month,
    ISODOW(date_day) AS day_of_week,
    ISODOW(date_day) IN (6, 7) AS is_weekend
FROM spine
