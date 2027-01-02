SELECT
    CAST(weather_time AS TIMESTAMP) AS weather_at,
    region_id,
    CAST(temperature AS DOUBLE) AS temperature,
    CAST(humidity AS DOUBLE) AS humidity,
    CAST(wind_speed AS DOUBLE) AS wind_speed,
    CAST(solar_radiation AS DOUBLE) AS solar_radiation
FROM {{ source('raw', 'raw_weather') }}
