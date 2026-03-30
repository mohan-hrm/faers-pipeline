-- models/mart/mart_drug_adverse_events.sql
-- ===========================================
-- Mart model: aggregated adverse events per drug
-- Powers Dashboard Tile 1: Top drugs by adverse event count

{{ config(
    materialized='table',
    cluster_by=['drug_name']
) }}

SELECT
    drug_name,
    drug_indication,

    COUNT(*)                                        AS total_reports,
    SUM(CASE WHEN serious = 'Serious' THEN 1 END)   AS serious_reports,
    SUM(CASE WHEN is_fatal THEN 1 END)               AS fatal_reports,
    SUM(CASE WHEN is_hospitalized THEN 1 END)        AS hospitalization_reports,

    ROUND(
        SAFE_DIVIDE(
            SUM(CASE WHEN serious = 'Serious' THEN 1 END),
            COUNT(*)
        ) * 100, 2
    )                                                AS serious_pct,

    AVG(patient_age)                                 AS avg_patient_age,
    COUNT(DISTINCT country)                          AS countries_reported

FROM {{ ref('stg_adverse_events') }}
WHERE drug_name IS NOT NULL
GROUP BY drug_name, drug_indication
HAVING total_reports >= 5   -- filter out noise
