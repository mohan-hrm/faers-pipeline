-- models/staging/stg_adverse_events.sql
-- ==========================================
-- Staging model: clean and standardize raw FAERS data
-- This is the foundation all other models build on

{{ config(materialized='view') }}

SELECT
    report_id,
    receive_date,
    year,
    quarter,
    year_quarter,

    -- Normalize drug name (uppercase, trimmed)
    UPPER(TRIM(drug_name))        AS drug_name,
    UPPER(TRIM(drug_indication))  AS drug_indication,

    -- Clean patient fields
    CASE patient_sex
        WHEN 'Male'   THEN 'Male'
        WHEN 'Female' THEN 'Female'
        ELSE 'Unknown'
    END AS patient_sex,

    SAFE_CAST(patient_age AS FLOAT64) AS patient_age,
    patient_age_unit,

    -- Seriousness flags
    serious,
    CASE WHEN serious_death = '1' THEN TRUE ELSE FALSE END AS is_fatal,
    CASE WHEN serious_hosp  = '1' THEN TRUE ELSE FALSE END AS is_hospitalized,

    country,
    reactions,
    total_reactions,
    total_drugs,
    ingested_at

FROM {{ source('faers', 'adverse_events') }}

-- Basic data quality filter
WHERE report_id IS NOT NULL
  AND drug_name IS NOT NULL
  AND drug_name != ''
