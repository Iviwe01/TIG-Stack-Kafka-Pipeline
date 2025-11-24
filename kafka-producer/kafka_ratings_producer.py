#!/usr/bin/env python3
"""
Kafka Ratings Producer - Part 8
Reads MovieLens ratings from CSV and produces messages to Kafka topic.
This replaces direct socket/InfluxDB writes with message queue architecture.
"""

import csv
import json
import os
import sys
import time
from confluent_kafka import Producer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

# Configuration from environment variables
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'ratings')
RATINGS_FILE = os.getenv('RATINGS_FILE', '/data/ratings-small.csv')
BATCH_SIZE = int(os.getenv('BATCH_SIZE', '100'))
EMIT_DELAY = float(os.getenv('EMIT_DELAY', '0.01'))  # Delay between batches


def create_topic_if_not_exists(bootstrap_servers, topic_name):
    """Create Kafka topic if it doesn't exist"""
    admin_client = AdminClient({'bootstrap.servers': bootstrap_servers})
    
    # Check if topic exists
    metadata = admin_client.list_topics(timeout=10)
    if topic_name in metadata.topics:
        print(f"✓ Topic '{topic_name}' already exists")
        return
    
    # Create topic
    print(f"Creating topic '{topic_name}'...")
    new_topic = NewTopic(topic_name, num_partitions=3, replication_factor=1)
    
    fs = admin_client.create_topics([new_topic])
    
    for topic, f in fs.items():
        try:
            f.result()  # Wait for topic creation
            print(f"✓ Topic '{topic}' created successfully")
        except Exception as e:
            print(f"Failed to create topic '{topic}': {e}")


def create_producer():
    """
    Initialize Kafka producer with JSON serialization.
    Retry logic ensures connection even if Kafka takes time to start.
    """
    print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Target topic: {KAFKA_TOPIC}")
    
    max_retries = 10
    retry_delay = 2
    
    for attempt in range(max_retries):
        try:
            # Create topic first
            create_topic_if_not_exists(KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC)
            
            producer = Producer({
                'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
                'compression.type': 'gzip',
                'linger.ms': 10,
                'acks': 'all',
                'retries': 3,
                'max.in.flight.requests.per.connection': 5,
            })
            print(f"✓ Connected to Kafka successfully!")
            return producer
            
        except KafkaException as e:
            print(f"Attempt {attempt + 1}/{max_retries}: Failed to connect - {e}")
            if attempt < max_retries - 1:
                print(f"Retrying in {retry_delay} seconds...")
                time.sleep(retry_delay)
            else:
                raise Exception(f"Failed to connect to Kafka after {max_retries} attempts")


def delivery_callback(err, msg):
    """Callback for message delivery reports"""
    if err:
        print(f"✗ Message delivery failed: {err}")
    # Silent on success to reduce log noise


def read_ratings(csv_file):
    """
    Generator that yields rating records from CSV file.
    Each record is a dictionary with userId, movieId, rating, timestamp.
    """
    print(f"Reading ratings from {csv_file}")
    
    try:
        with open(csv_file, 'r') as f:
            reader = csv.DictReader(f)
            count = 0
            
            for row in reader:
                try:
                    # Parse and validate fields
                    record = {
                        'userId': int(row['userId']),
                        'movieId': int(row['movieId']),
                        'rating': float(row['rating']),
                        'timestamp': int(row['timestamp'])
                    }
                    count += 1
                    yield record
                    
                except (ValueError, KeyError) as e:
                    print(f"Warning: Skipping malformed row: {row} - {e}")
                    continue
            
            print(f"Read {count} ratings from file")
            
    except FileNotFoundError:
        print(f"Error: File not found: {csv_file}")
        sys.exit(1)
    except Exception as e:
        print(f"Error reading file: {e}")
        sys.exit(1)


def main():
    """
    Main execution: Read ratings from CSV and produce to Kafka topic.
    Messages are sent in batches for efficiency.
    """
    print("=" * 60)
    print("Kafka Ratings Producer - Part 8")
    print("=" * 60)
    
    # Initialize producer
    producer = create_producer()
    
    print(f"\nStarting data ingestion with batch size: {BATCH_SIZE}")
    print(f"Emit delay between batches: {EMIT_DELAY}s\n")
    
    # Statistics
    total_sent = 0
    total_failed = 0
    batch_count = 0
    
    try:
        batch = []
        
        for record in read_ratings(RATINGS_FILE):
            batch.append(record)
            
            # Send batch when full
            if len(batch) >= BATCH_SIZE:
                batch_count += 1
                
                for rating in batch:
                    try:
                        # Use movieId as partition key for consistent routing
                        key = str(rating['movieId'])
                        value = json.dumps(rating)
                        
                        # Send message asynchronously
                        producer.produce(
                            KAFKA_TOPIC,
                            key=key.encode('utf-8'),
                            value=value.encode('utf-8'),
                            callback=delivery_callback
                        )
                        
                        total_sent += 1
                        
                    except BufferError:
                        # Local queue is full, wait for messages to be delivered
                        producer.poll(0.1)
                        # Retry
                        producer.produce(
                            KAFKA_TOPIC,
                            key=key.encode('utf-8'),
                            value=value.encode('utf-8'),
                            callback=delivery_callback
                        )
                        total_sent += 1
                    except Exception as e:
                        print(f"✗ Failed to send message: {e}")
                        total_failed += 1
                
                # Poll to handle delivery callbacks
                producer.poll(0)
                
                print(f"✓ Sent batch {batch_count} ({len(batch)} messages) - Total: {total_sent}")
                
                # Clear batch and apply delay
                batch = []
                time.sleep(EMIT_DELAY)
        
        # Send remaining messages in final batch
        if batch:
            batch_count += 1
            for rating in batch:
                try:
                    key = str(rating['movieId'])
                    value = json.dumps(rating)
                    
                    producer.produce(
                        KAFKA_TOPIC,
                        key=key.encode('utf-8'),
                        value=value.encode('utf-8'),
                        callback=delivery_callback
                    )
                    total_sent += 1
                except Exception as e:
                    print(f"✗ Failed to send message: {e}")
                    total_failed += 1
            
            producer.poll(0)
            print(f"✓ Sent final batch ({len(batch)} messages) - Total: {total_sent}")
        
        # Ensure all messages are delivered
        print("\nFlushing remaining messages...")
        producer.flush()
        
        print("\n" + "=" * 60)
        print("=== Summary ===")
        print(f"Total messages sent: {total_sent}")
        print(f"Total batches: {batch_count}")
        print(f"Failed messages: {total_failed}")
        print("=" * 60)
        print("✓ Ingestion complete!")
        
    except KeyboardInterrupt:
        print("\n\nInterrupted by user. Flushing messages...")
        producer.flush()
        print(f"Sent {total_sent} messages before interruption")
        
    except Exception as e:
        print(f"\n✗ Fatal error during ingestion: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
        
    finally:
        # Clean up
        print("\nClosing Kafka producer...")
        producer.flush()
        print("✓ Producer closed")


if __name__ == "__main__":
    main()



def read_ratings(csv_file):
    """
    Generator that yields rating records from CSV file.
    Each record is a dictionary with userId, movieId, rating, timestamp.
    """
    print(f"Reading ratings from {csv_file}")
    
    try:
        with open(csv_file, 'r') as f:
            reader = csv.DictReader(f)
            count = 0
            
            for row in reader:
                try:
                    # Parse and validate fields
                    record = {
                        'userId': int(row['userId']),
                        'movieId': int(row['movieId']),
                        'rating': float(row['rating']),
                        'timestamp': int(row['timestamp'])
                    }
                    count += 1
                    yield record
                    
                except (ValueError, KeyError) as e:
                    print(f"Warning: Skipping malformed row: {row} - {e}")
                    continue
            
            print(f"Read {count} ratings from file")
            
    except FileNotFoundError:
        print(f"Error: File not found: {csv_file}")
        sys.exit(1)
    except Exception as e:
        print(f"Error reading file: {e}")
        sys.exit(1)


def on_send_success(record_metadata):
    """Callback for successful message delivery"""
    pass  # Silent success to reduce log noise


def on_send_error(excp):
    """Callback for failed message delivery"""
    print(f"✗ Message delivery failed: {excp}", file=sys.stderr)


def main():
    """
    Main execution: Read ratings from CSV and produce to Kafka topic.
    Messages are sent in batches for efficiency.
    """
    print("=" * 60)
    print("Kafka Ratings Producer - Part 8")
    print("=" * 60)
    
    # Initialize producer
    producer = create_producer()
    
    print(f"\nStarting data ingestion with batch size: {BATCH_SIZE}")
    print(f"Emit delay between batches: {EMIT_DELAY}s\n")
    
    # Statistics
    total_sent = 0
    total_failed = 0
    batch_count = 0
    
    try:
        batch = []
        
        for record in read_ratings(RATINGS_FILE):
            batch.append(record)
            
            # Send batch when full
            if len(batch) >= BATCH_SIZE:
                batch_count += 1
                
                for rating in batch:
                    try:
                        # Use movieId as partition key for consistent routing
                        key = str(rating['movieId'])
                        value = json.dumps(rating)
                        
                        # Send message asynchronously
                        producer.produce(
                            KAFKA_TOPIC,
                            key=key.encode('utf-8'),
                            value=value.encode('utf-8'),
                            callback=delivery_callback
                        )
                        
                        total_sent += 1
                        
                    except BufferError:
                        # Local queue is full, wait for messages to be delivered
                        producer.poll(0.1)
                        # Retry
                        producer.produce(
                            KAFKA_TOPIC,
                            key=key.encode('utf-8'),
                            value=value.encode('utf-8'),
                            callback=delivery_callback
                        )
                        total_sent += 1
                    except Exception as e:
                        print(f"✗ Failed to send message: {e}")
                        total_failed += 1
                
                # Poll to handle delivery callbacks
                producer.poll(0)
                
                print(f"✓ Sent batch {batch_count} ({len(batch)} messages) - Total: {total_sent}")
                
                # Clear batch and apply delay
                batch = []
                time.sleep(EMIT_DELAY)
        
        # Send remaining messages in final batch
        if batch:
            batch_count += 1
            for rating in batch:
                try:
                    key = str(rating['movieId'])
                    value = json.dumps(rating)
                    
                    producer.produce(
                        KAFKA_TOPIC,
                        key=key.encode('utf-8'),
                        value=value.encode('utf-8'),
                        callback=delivery_callback
                    )
                    total_sent += 1
                except Exception as e:
                    print(f"✗ Failed to send message: {e}")
                    total_failed += 1
            
            producer.poll(0)
            print(f"✓ Sent final batch ({len(batch)} messages) - Total: {total_sent}")
        
        # Ensure all messages are delivered
        print("\nFlushing remaining messages...")
        producer.flush()
        
        print("\n" + "=" * 60)
        print("=== Summary ===")
        print(f"Total messages sent: {total_sent}")
        print(f"Total batches: {batch_count}")
        print(f"Failed messages: {total_failed}")
        print("=" * 60)
        print("✓ Ingestion complete!")
        
    except KeyboardInterrupt:
        print("\n\nInterrupted by user. Flushing messages...")
        producer.flush()
        print(f"Sent {total_sent} messages before interruption")
        
    except Exception as e:
        print(f"\n✗ Fatal error during ingestion: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
        
    finally:
        # Clean up
        print("\nClosing Kafka producer...")
        producer.close()
        print("✓ Producer closed")


if __name__ == "__main__":
    main()
