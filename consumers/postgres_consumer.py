import json
import os

import psycopg
from confluent_kafka import Consumer, KafkaException
from dotenv import load_dotenv

"""
Consumer: save energy and weather messages from kafka to postgres.

Runs until interrupted. Repeated messages update current row so running
a producer twice will not create duplicates in the database.
"""

load_dotenv()

CREATE_TABLE_SQL = [
    """
    CREATE TABLE IF NOT EXISTS raw_energy_prices(
        settlement_date TIMESTAMP,
        region_id       TEXT,
        intervention    INTEGER,
        price           DOUBLE PRECISION,
        demand          DOUBLE PRECISION,
        loaded_at       TIMESTAMPTZ DEFAULT now(),
        PRIMARY KEY (settlement_date, region_id, intervention)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS raw_weather(
        weather_time TIMESTAMP,
        region_id TEXT,
        city TEXT,
        temperature DOUBLE PRECISION,
        humidity DOUBLE PRECISION,
        wind_speed DOUBLE PRECISION,
        solar_radiation DOUBLE PRECISION,
        loaded_at TIMESTAMPTZ DEFAULT now(),
        PRIMARY KEY(weather_time, region_id)
    )
    """,   
]

#Kafka topic: how to save its messages
INSERTS = {
    "energy_prices": """
        INSERT INTO raw_energy_prices
            (settlement_date, region_id, intervention, price, demand)
        VALUES
            (%(settlement_date)s, %(region_id)s, %(intervention)s,
             %(price)s, %(demand)s)
        ON CONFLICT (settlement_date, region_id, intervention) DO UPDATE SET
            price = EXCLUDED.price,
            demand = EXCLUDED.demand,
            loaded_at = now()
    """,
    "weather": """
                INSERT INTO raw_weather
            (weather_time, region_id, city, temperature, humidity,
             wind_speed, solar_radiation)
        VALUES
            (%(weather_time)s, %(region_id)s, %(city)s, %(temperature)s,
             %(humidity)s, %(wind_speed)s, %(solar_radiation)s)
        ON CONFLICT (weather_time, region_id) DO UPDATE SET
            city = EXCLUDED.city,
            temperature = EXCLUDED.temperature,
            humidity = EXCLUDED.humidity,
            wind_speed = EXCLUDED.wind_speed,
            solar_radiation = EXCLUDED.solar_radiation,
            loaded_at = now()
    """,
}

def save_message(conn, messages):
    """
    Save a batch of messages to Postgres.
    Args:
        conn (psycopg.Connection): Postgres connection
        messages (list[confluent_kafka.Message]): Messages to save
    Raises:
        KafkaException: If any message has an error
    """
    with conn.cursor() as cur:
        for msg in messages:
            if msg.error():
                raise KafkaException(msg.error())
            cur.execute(INSERTS[msg.topic()], json.loads(msg.value()))
        conn.commit()
        
def main():
    conn = psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=5432,
        dbname="energy",
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    for statement in CREATE_TABLE_SQL:
        conn.execute(statement)
    conn.commit()
    
    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP","localhost:9092"),
        "group.id": "postgres-writer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(list(INSERTS))
    print("Waiting for messages...")
    
    try:
        while True:
            messages = consumer.consume(num_messages=500, timeout=1)
            if not messages:
                continue
            save_message(conn, messages)
            consumer.commit(asynchronous=False)
            print(f"Saved {len(messages)} messages to Postgres")
    except KeyboardInterrupt:
        print("Stopping consumer...")
    finally:
        consumer.close()
        conn.close()
        
if __name__ == "__main__":
    main()