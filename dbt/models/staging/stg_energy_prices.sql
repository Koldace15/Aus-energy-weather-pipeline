SELECT
    CAST(settlement_date AS TIMESTAMP) AS settlement_at,
    region_id,
    CAST(price AS DOUBLE) AS PRICE,
    CAST(demand AS DOUBLE) AS DEMAND
FROM {{ source('raw', 'raw_energy_prices') }}
WHERE CAST(intervention AS INTEGER) = 0