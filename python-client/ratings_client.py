"""
Python client for writing MovieLens ratings directly to InfluxDB 3 Core.
Uses the official influxdb3-python library with batching and retry logic.
"""
import csv
import os
import time
from pathlib import Path
from influxdb_client_3 import InfluxDBClient3, Point, WriteOptions
from influxdb_client_3.write_client.client.exceptions import InfluxDBError

# Configuration from environment variables
INFLUXDB_HOST = os.getenv("INFLUXDB_HOST", "influxdb3-core:8181")
INFLUXDB_TOKEN = os.getenv("INFLUXDB_TOKEN", "")
INFLUXDB_DATABASE = os.getenv("INFLUXDB_DATABASE", "telegraf")
RATINGS_FILE = Path(os.getenv("RATINGS_FILE", "/data/ratings-small.csv"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))
EMIT_DELAY = float(os.getenv("EMIT_DELAY", "0.01"))

# Retry configuration
MAX_RETRIES = 3
RETRY_DELAY = 2  # seconds


def create_client():
    """Initialize the InfluxDB 3 client with connection parameters."""
    print(f"Connecting to InfluxDB at {INFLUXDB_HOST}")
    print(f"Database: {INFLUXDB_DATABASE}")
    
    # For local InfluxDB 3 Core, use HTTP (not HTTPS) on port 8181
    # The host format should be: http://hostname:port
    influx_url = f"http://{INFLUXDB_HOST}"
    print(f"Using URL: {influx_url}")
    
    client = InfluxDBClient3(
        host=influx_url,
        token=INFLUXDB_TOKEN,
        database=INFLUXDB_DATABASE,
        timeout=30_000,  # 30 seconds
        enable_gzip=False
    )
    return client


def read_ratings(file_path):
    """Read ratings from CSV file and yield Point objects."""
    print(f"Reading ratings from {file_path}")
    
    with file_path.open("r", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            try:
                user_id = row["userId"].strip()
                movie_id = row["movieId"].strip()
                rating = float(row["rating"].strip())
                timestamp_sec = int(float(row["timestamp"].strip()))
                
                # Create a Point object (InfluxDB data structure)
                point = (
                    Point("ratings")
                    .tag("userId", user_id)
                    .tag("movieId", movie_id)
                    .field("rating", rating)
                    .time(timestamp_sec, write_precision="s")
                )
                
                yield point
                
            except (KeyError, ValueError, AttributeError) as e:
                print(f"Skipping malformed row: {e}")
                continue


def write_batch_with_retry(client, batch, retry_count=0):
    """
    Write a batch of points to InfluxDB with exponential backoff retry logic.
    
    Args:
        client: InfluxDB client
        batch: List of Point objects
        retry_count: Current retry attempt number
    """
    try:
        client.write(batch)
        return True
        
    except InfluxDBError as e:
        if retry_count < MAX_RETRIES:
            # Exponential backoff: 2s, 4s, 8s
            delay = RETRY_DELAY * (2 ** retry_count)
            print(f"Write failed: {e}. Retrying in {delay}s... (attempt {retry_count + 1}/{MAX_RETRIES})")
            time.sleep(delay)
            return write_batch_with_retry(client, batch, retry_count + 1)
        else:
            print(f"Failed to write batch after {MAX_RETRIES} retries: {e}")
            return False


def main():
    """Main execution: read ratings and write to InfluxDB in batches."""
    if not RATINGS_FILE.exists():
        raise FileNotFoundError(f"Ratings file not found: {RATINGS_FILE}")
    
    # Initialize client
    client = create_client()
    
    # Batch writing
    batch = []
    total_written = 0
    failed_batches = 0
    
    print(f"Starting data ingestion with batch size: {BATCH_SIZE}")
    
    try:
        for point in read_ratings(RATINGS_FILE):
            batch.append(point)
            
            # Write when batch is full
            if len(batch) >= BATCH_SIZE:
                if write_batch_with_retry(client, batch):
                    total_written += len(batch)
                    print(f"✓ Wrote batch of {len(batch)} points (Total: {total_written})")
                else:
                    failed_batches += 1
                
                batch = []  # Reset batch
                time.sleep(EMIT_DELAY)  # Rate limiting
        
        # Write remaining points
        if batch:
            if write_batch_with_retry(client, batch):
                total_written += len(batch)
                print(f"✓ Wrote final batch of {len(batch)} points")
            else:
                failed_batches += 1
        
        print(f"\n=== Summary ===")
        print(f"Total points written: {total_written}")
        print(f"Failed batches: {failed_batches}")
        print(f"Ingestion complete!")
        
    except Exception as e:
        print(f"Fatal error during ingestion: {e}")
        raise
    
    finally:
        client.close()


if __name__ == "__main__":
    main()
