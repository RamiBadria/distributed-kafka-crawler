import json
from datetime import datetime
from confluent_kafka import Consumer, KafkaException, KafkaError
from pymongo import MongoClient
from pymongo.errors import PyMongoError
import os
import time 
from pymongo.errors import BulkWriteError


# Configuration variables
KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
MONGO_URI = os.environ.get('MONGO_URI', 'mongodb://mongodb:27017')
MONGO_DB_NAME = 'wikipedia_crawl'
RAW_HTML_TOPIC = 'raw_html' # This worker consumes from raw_html

# Batching settings for MongoDB inserts  (insert many documents is more effecient than insert one at a time)
BATCH_SIZE = 100        # Number of documents to collect before a batch insert
BATCH_TIMEOUT_SECONDS = 5 # Max time to wait before flushing a partial batch


# --- MongoDB Client Setup ---
mongo_client = MongoClient(MONGO_URI)
db = mongo_client[MONGO_DB_NAME]
wiki_pages_collection = db['wikipedia_pages']
wiki_pages_collection.create_index("url", unique=True)

# --- Kafka Consumer Setup ---
consumer_conf = {
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
    'group.id': 'html_storage_group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': True,
    'session.timeout.ms': 60000,
    'heartbeat.interval.ms': 3000,
    'client.id': 'html-storage-worker-client'
}
consumer = Consumer(consumer_conf)
print(f"Kafka Consumer initialized for topic: {RAW_HTML_TOPIC} with group.id: {consumer_conf['group.id']}")



def flush_batch(batch_buffer):
    '''
    Insert all documents currently in the batch buffer into MongoDB.

    Args:
        batch_buffer (list): A list of dictionaries representing MongoDB documents to insert.

    Behavior:
        - If the buffer is not empty, attempts to insert all documents using insert_many.
        - Uses ordered=False so that if any individual insert fails (e.g., duplicate key), the remaining documents still succeed.
        - Logs the outcome (success or failure).
        - Clears the buffer after the attempt, regardless of whether insertion succeeded or failed.
    '''
    if batch_buffer:
        try:
            wiki_pages_collection.insert_many(batch_buffer, ordered=False) # ordered=False  -->if one insert fails, the others still succeed.
            print(f"Flushed batch of {len(batch_buffer)} documents to MongoDB.")

        except BulkWriteError as bwe: #A BulkWriteError happens when one or more inserts in the batch failed 
            write_errors = bwe.details.get('writeErrors', []) #list of dicts describing which documents failed and why.
            failed_docs = []
            for err in write_errors:
                idx = err['index']
                code = err['code']
                if code == 11000: # Duplicate key error, safe to skip
                    pass
            else: # Non-duplicate error, keep for retry
                failed_docs.append(batch_buffer[idx])

            if failed_docs:
                print(f"{len(failed_docs)} documents failed. Retrying individually...")
                for doc in failed_docs:
                    try:
                        wiki_pages_collection.insert_one(doc)
                    except Exception as e:
                        print(f"Final failure inserting document {doc.get('url')}: {e}")

        except PyMongoError as e:
            print(f"MongoDB batch insert failed: {e}")
        finally:
            batch_buffer.clear() # Clear the buffer regardless of success or failure



# --- Main HTML Storage Loop ---
if __name__ == "__main__":
    print("HTML Storage Worker starting. Waiting for raw HTML messages...")

    batch_buffer = []
    last_flush_time = time.time()

    try:
        consumer.subscribe([RAW_HTML_TOPIC])
        print(f"Successfully subscribed to topic: {RAW_HTML_TOPIC}")

        while True: #main worker loop
            message = consumer.poll(timeout=1.0) # Poll for a message

            if message is None: 
                # If no message and timeout reached, flush any partial batch
                if len(batch_buffer) > 0 and (time.time() - last_flush_time) >= BATCH_TIMEOUT_SECONDS:
                    print("Batch timeout reached, flushing partial batch.")
                    flush_batch(batch_buffer)
                    last_flush_time = time.time()
                continue

            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    # End of partition, nothing to do, wait for more messages.
                    continue
                elif message.error():
                    raise KafkaException(message.error())
            else:
                try:
                    raw_data = json.loads(message.value().decode('utf-8'))

                    #validating the json, and adding stored_at field
                    url = raw_data.get("url")
                    raw_html = raw_data.get("raw_html")

                    if url and raw_html:
                        doc = {
                            "url": url,
                            "raw_html": raw_html,
                            "stored_at": datetime.now().isoformat()
                        }
                        batch_buffer.append(doc)

                        if len(batch_buffer) >= BATCH_SIZE:
                            print(f"Batch size {BATCH_SIZE} reached, flushing batch.")
                            flush_batch(batch_buffer)
                            last_flush_time = time.time()
                    else:
                        print(f"Received invalid message: {raw_data}")

                except json.JSONDecodeError as e:
                    print(f"Invalid JSON: {e}. Message: {message.value()[:100]}...")
                except Exception as e:
                    print(f"Unexpected error processing message: {e}")


    except KafkaException as e:
        print(f"Kafka error in main loop: {e}")
    finally:
        flush_batch(batch_buffer) # Ensure any remaining documents in the buffer are flushed on shutdown
        consumer.close()
        mongo_client.close()
        print("Connections closed.")
