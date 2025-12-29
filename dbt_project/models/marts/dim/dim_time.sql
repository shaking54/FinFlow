{{
    config(
        materialized='table',
        tags=['dimension', 'time']
    )
}}

-- Use existing dim_time table populated during database initialization
SELECT
    time_key,
    date_value,
    year,
    quarter,
    month,
    month_name,
    week,
    day,
    day_name,
    is_weekend,
    is_holiday
FROM olap.dim_time

