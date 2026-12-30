import csv
import os
import json
import io 
import re
import zipfile
import requests
from confluent_kafka import Producer

BASE_URL = "https://nemweb.com.au/Reports/Current/DispatchIS_Reports/"

def download_latest_dispatch(folder="tmp/aemo"):
    """
    Downloads the latest dispatch file from AEMO amd return the CSV.
    
    Fetches the AEMO DISPATCHIS directory listing, finds the newest
    dispatch zip, downloads it, and extracts the CSV to the given folder.
    
    Args:
        folder (str): Directory to extract the CSV to
        
    Returns:
        str: Path to the extracted CSV file
    
    Raises:
        RuntimeError: If no dispatch files are found    
        requests.HTTPError: If the download fails.
    """
    #Fetch the directory listing page
    page = requests.get(BASE_URL, timeout=30)
    page.raise_for_status()
    
    #Extract the dispatch zip filename
    names = re.findall(r"PUBLIC_DISPATCHIS_\d+_\d+\.zip", page.text, re.IGNORECASE)
    
    if not names:
        raise RuntimeError("No dispatch files found")
    latest = max(names)
    
    #Download the chosen zip and extracts its first file into the folder
    response = requests.get(BASE_URL + latest, timeout=30)
    response.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(response.content)) as zf:
        path = zf.extract(zf.namelist()[0], folder)
        
    print("Downloaded: ", latest)
    return path

def read_table(path, table):
    """
    Reads an AEMO dispatch file and prints the price in each region

    Args:
        path (str): Path to the dispatch file
        table (str): Table name in capitals
    Returns:
        list[dict]: One dict per row with column names as keys 
    """
    header, rows = None, []
    with open(path, newline='') as f:
        for row in csv.reader(f):
            if not row:
                continue
            if row[0] == "I":
                if len(row) >=4 and row[1] == "DISPATCH" and row [2] == table:
                    header = row[4:]
                else:
                    header = None
                continue
            if row[0] == "D" and header is not None:
                rows.append(dict(zip(header, row[4:])))
    return rows

def build_records(path):
    """
    Join PRICE and REGIONSUM data into one record per (region, interval).
    
    Args:
        path (str): Path from the dispatch file
    Returns:
        list[dict]: One record per PRICE rows with keys:
            settlement_date, region_id, intervention, price, demand.
    """
    
    demand = {}
    for r in read_table(path, "REGIONSUM"):
        key = (r["REGIONID"], r["SETTLEMENTDATE"], r["INTERVENTION"])
        demand[key] = float(r["TOTALDEMAND"])
    
    records = []
    for r in read_table(path, "PRICE"):
        key = (r["REGIONID"], r["SETTLEMENTDATE"], r["INTERVENTION"])
        records.append({
            "settlement_date": r["SETTLEMENTDATE"],
            "region_id": r["REGIONID"],
            "intervention": int(r["INTERVENTION"]),
            "price": float(r["RRP"]),
            "demand": demand.get(key),
        })
    return records

def send_records(records, topic = "energy_prices"):
    """
    Publish a batch of energy records to a Kafka topic.
    
    Each record is sent as a JSON string so that all records 
    for the same region are routed to the same partition.
    
    Args:
        records (list[dict]): Records to publish
        topic (str): Kafka topic to publish to
        
    Returns:
        None. Prints how many records were sent successfully.
    """
    producer = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP","localhost:9092")})
    for rec in records:
        producer.produce(
            topic,
            key=rec["region_id"],
            value=json.dumps(rec), 
        )
    left = producer.flush(10)
    print(f"Sent {len(records) - left} of {len(records)} records")
    
if __name__ == "__main__":
    path = download_latest_dispatch()
    records = build_records(path)
    send_records(records)