-- models/mart/mart_quarterly_trend.sql
-- ========================================
-- Mart model: adverse event counts by quarter over time
-- Powers Dashboard Tile 2: Trend line chart over time

{{ config(materialized='table') }}

SELECT
    year,
    quarter,
    year_quarter,

    COUNT(*)                                        AS total_reports,
    SUM(CASE WHEN serious = 'Serious' THEN 1 END)   AS serious_reports,
    SUM(CASE WHEN is_fatal THEN 1 END)               AS fatal_reports,
    SUM(CASE WHEN is_hospitalized THEN 1 END)        AS hospitalization_reports,

    COUNT(DISTINCT drug_name)                        AS unique_drugs,
    COUNT(DISTINCT country)                          AS unique_countries,
    AVG(total_reactions)                             AS avg_reactions_per_report,

    -- % serious that quarter
    ROUND(
        SAFE_DIVIDE(
            SUM(CASE WHEN serious = 'Serious' THEN 1 END),
            COUNT(*)
        ) * 100, 2
    ) AS serious_pct

FROM {{ ref('stg_adverse_events') }}
WHERE year IS NOT NULL
GROUP BY year, quarter, year_quarter
ORDER BY year, quarter
