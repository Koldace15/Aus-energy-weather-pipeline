from datetime import datetime, timedelta, timezone
import requests
import os
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from energy_producer import send_records


"""
Sends hourly weather data for five cities to kafka.
Gets yesterday's and today's weather data from Open-Meteo, up to current hour
Times are in AEST (UTC+10) and formatted as YYYY-MM-DDTHH:MM with no DST
"""

session = requests.Session()
retry = Retry(total=4, backoff_factor=2, status_forcelist=[429, 500,502,503,504])
session.mount("https://", HTTPAdapter(max_retries=retry))

URL = "https://api.open-meteo.com/v1/forecast"
TIME = timezone(timedelta(hours=10))  # AEST

#Regions: (city, lat, lon)
CITIES = {
    "NSW1": ("SYDNEY", -33.8688, 151.2093),
    "VIC1": ("MELBOURNE", -37.8136, 144.9631),
    "QLD1": ("BRISBANE", -27.4698, 153.0251),
    "SA1": ("ADELAIDE", -34.9285, 138.6007),
    "TAS1": ("HOBART", -42.8821, 147.3272),
}

FIELDS = {
    "temperature_2m": "temperature",
    "relativehumidity_2m": "humidity",
    "windspeed_10m": "wind_speed",
    "shortwave_radiation": "solar_radiation",
}

def get_weather_data(region_id):
    city, lat, lon = CITIES[region_id]
    response = session.get(
        URL,
        params={
            "latitude": lat,
            "longitude": lon,
            "hourly": ",".join(FIELDS),
            "timezone": "Australia/Sydney",
            "past_days": 1,
            "forecast_days": 1,
        },
        timeout=10,
    )
    response.raise_for_status()
    hourly = response.json()["hourly"]
    
    now = datetime.now(TIME).strftime("%Y-%m-%dT%H:%M")
    records = []
    for i, time in enumerate(hourly["time"]):
        if time >= now:
            break
        record = {
            "weather_time": time,
            "region_id": region_id,
            "city": city,
        }
        for api_name, our_name in FIELDS.items():
            record[our_name] = hourly[api_name][i]
        records.append(record)
    return records

if __name__ == "__main__":
    records = []
    for region_id in CITIES:
        records.extend(get_weather_data(region_id))
    print(records[-1])
    send_records(records, topic="weather")