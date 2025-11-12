import time
import requests
from bs4 import BeautifulSoup
from confluent_kafka import Producer, Consumer, KafkaException, KafkaError
from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError
from urllib.parse import urlparse, urlunparse, urljoin
from datetime import datetime
import json
import re
import os


# configuration variables
KAFKA_BOOTSTRAP_SERVERS = os.environ.get(
    'KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
MONGO_URI = os.environ.get('MONGO_URI', 'mongodb://mongodb:27017')
MONGO_DB_NAME = 'wikipedia_crawl'
URLS_TO_CRAWL_TOPIC = 'urls_to_crawl'
RAW_HTML_TOPIC = 'raw_html'


# --- Kafka Producer Setup (producer must be defined before the following functions so they can reference it.)---
producer_conf = {
    # connecting the producer to the kafka broker/cluster of brokers.
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
    # the  broker waits for all in-sync replicas to confirm they got the message(ensures messages won’t be lost.)
    'acks': 'all',
    'retries': 5,  # if the send fails, the producer will retry up to 5 times.
    # time the producer waits (in milliseconds --> 30 seconds) for a broker response before giving up.
    'request.timeout.ms': 30000,
    # waiting time between retries, in miliseconds(0.5 seconds)
    'retry.backoff.ms': 500,
    # This matches the 2MB (2 * 1024 * 1024) setting on the broker
    'message.max.bytes': 2097152
}
# producer object to send messages to Kafka topics.
producer = Producer(producer_conf)
print(f"Kafka Producer initialized for: {KAFKA_BOOTSTRAP_SERVERS}")


# --- MongoDB Client Setup ---
mongo_client = MongoClient(MONGO_URI)  # connects to the MongoDB server
db = mongo_client[MONGO_DB_NAME]
visited_urls_collection = db['visited_urls']
# for faster lookups, and uniquness of urls(raises DuplicateKeyError, if url inserted twice).
visited_urls_collection.create_index("url", unique=True)
print(f"MongoDB Client initialized for DB: {MONGO_DB_NAME}")


def normalize_url(url):
    '''Normalize a URL by enforcing HTTPS, removing query parameters, fragments,
    and trailing slashes in the path (except for the root path).

    Example:
         normalize_url("http://example.com/page/?q=search#section")

        --> 'https://example.com/page'
        '''
    parsed = urlparse(
        # breaks the URL into tokens: scheme, netloc, path, params, query, fragment.
        url)

    normalized = urlunparse(parsed._replace(
        scheme='https',
        # Remove any trailing slashes from the path, except when the path is just /, which must stay /.
        path=parsed.path.rstrip('/') if parsed.path != '/' else '/',
        query='',
        fragment=''
    ))
    return normalized


# --- Kafka Delivery Report Callback ---
def delivery_report(err, msg):
    '''This function is asynchronously called by the Kafka producer after a message is sent to Kafka.
        Args:
            err: An error object if delivery failed, or None on success.
            msg: The Kafka message object containing metadata about the delivery.

        When producing a message with confluent_kafka.Producer, this callback can be attached.
    '''
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        pass  # could display the metadata of the msg, but that'll do.


# --- Deduplication and Push to Kafka topic ---
def handle_new_url(raw_url):
    '''
    Normalize a URL, deduplicate it against MongoDB collection (visited_urls), and push it to Kafka if it is new, for future crawling.
    Does nothing if the url already been handled.
    Returns:
        True if the URL was new and pushed to Kafka, False if it was already visited or an error occurred.
    '''
    normalized_url = normalize_url(
        # This helps avoid duplicate URLs that look different but actually point to the same page.
        raw_url)

    try:
        visited_urls_collection.insert_one({  # because of the unique index on url, this line will raise a DuplicateKeyError, if url's already inserted.
            "url": normalized_url,
            "added_timestamp": datetime.now().isoformat()
        })

        # JSON is the most convenient default to pass massages to kafka topics.
        message_to_push = json.dumps({"url": normalized_url})

        producer.produce(URLS_TO_CRAWL_TOPIC, value=message_to_push.encode(  # Kafka only stores and delivers binary data (bytes).
            'utf-8'), callback=delivery_report)

        # Immediately process any delivery(to the topic) reports, and internal events(of the producer); required to trigger callbacks.
        producer.poll(0)
        return True

    except DuplicateKeyError:
        pass  # URL already visited
        return False

    except Exception as e:
        print(f"Error handling URL {normalized_url}: {e}")
        return False


# --- Fetch and Process Page ---
def fetch_and_process_page(url):
    '''
        Synchronously fetch a web page, store its raw HTML in Kafka's topic, and extract new Wikipedia links.

        This function:
        - Downloads the HTML content of the given URL.
        - Pushes the raw HTML to the designated Kafka topic along with metadata.
        - Parses the HTML to find internal Wikipedia article links.
        - Filters out non-article links (files, categories, help pages, etc.).
        - For each valid link, normalizes and deduplicates it, and enqueues it for crawling.

        Raises:
            requests.exceptions.RequestException: If the HTTP request fails.
            Exception: For any other unexpected errors.
    '''
    normalized_url = normalize_url(url)

    # Check if this URL has already been successfully scraped and stored
    # This prevents re-fetching and re-processing pages already in your final DB
    if db.wikipedia_pages.find_one({"url": normalized_url}):
        print(f"Skipping already scraped URL: {normalized_url}")
        return
    try:
        print(f"Fetching URL: {normalized_url}")
        time.sleep(1)
        response = requests.get(normalized_url, timeout=10)
        # Raises an exception if HTTP status is 4xx or 5xx.
        response.raise_for_status()

        raw_html = response.text

        raw_data = json.dumps({  # data that'll be sent to kafka's topic
            "url": normalized_url,
            "raw_html": raw_html,
        })

        producer.produce(RAW_HTML_TOPIC, value=raw_data.encode(
            'utf-8'), callback=delivery_report)
        producer.poll(0)

        # beautifulsoup object -> parsed HTML
        soup = BeautifulSoup(raw_html, 'html.parser')

        wikipedia_link_pattern = re.compile(  # Absolute URLs starting with https://[lang].wikipedia.org/
            # Or relative URLs starting with /wiki/
            # Ignores...
            r"^(https?://[a-z]+\.wikipedia\.org/|/wiki/)[^:#?%]+\Z")

        # link is of the shape:  <a href="regex patern">Link 1</a>
        for link in soup.find_all('a', href=wikipedia_link_pattern):
            href = link.get('href')  # extracts the href attribute.
            # If the link was relative, convert it to absolute URL using urljoin.
            absolute_url = urljoin(normalized_url, href)

            parsed_url = urlparse(absolute_url)

            excluded_prefixes = (  # Ignore non-article pages
                '/wiki/File:',
                '/wiki/Special:',
                '/wiki/Category:',
                '/wiki/Template:',
                '/wiki/Help:',
                '/wiki/User:',
                '/wiki/Talk:',
                '/wiki/Draft:',
                '/wiki/Portal:',
                '/wiki/Wikipedia:',
                '/wiki/Main_Page'
            )

            if parsed_url.path.startswith('/wiki/') and \
               not parsed_url.path.startswith(excluded_prefixes):
                handle_new_url(absolute_url)

    except requests.exceptions.RequestException as e:
        print(f"Request failed for {url}: {e}")
    except Exception as e:
        print(f"Error processing page {url}: {e}")


# --- Main Crawler Loop ---
if __name__ == "__main__":
    print(
        f"Crawler Worker starting. Connecting to Kafka: {KAFKA_BOOTSTRAP_SERVERS}")

    consumer_conf = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': 'crawler_group',  # enables partition balancing.
        # start from the beginning if no committed offset.
        'auto.offset.reset': 'earliest',
        # automatically commit offsets (marks messages as processed).
        'enable.auto.commit': True,
        # how long before Kafka considers this consumer dead.
        'session.timeout.ms': 60000,
        'heartbeat.interval.ms': 3000,  # frequency of heartbeats to Kafka.
        'client.id': 'crawler-worker-client'  # label for monitoring/debugging.
    }
    consumer = Consumer(consumer_conf)
    print(
        f"Kafka Consumer initialized, trying to subscribe for topic: {URLS_TO_CRAWL_TOPIC}..")

    try:
        consumer.subscribe([URLS_TO_CRAWL_TOPIC])
        print(f"Successfully subscribed to topic: {URLS_TO_CRAWL_TOPIC}")

        print("Crawler Worker waiting for URLs to crawl...")
        processed_pages = 0  # for testing purposes

        while True:  # Main loop
            # waits up to 1 second for a message. msg can be a valid message, or a message representing an error.
            msg = consumer.poll(timeout=1.0)

            if msg is None:    # if no messages received, wait a little more.
                time.sleep(0.1)
                continue

            if msg.error():  # error encountred
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # End of partition, nothing to do, wait for more messages.
                    continue
                elif msg.error():
                    raise KafkaException(msg.error())

            else:
                try:  # for distinguishing the error area.

                    # Decode message bytes to string.
                    message_value = msg.value().decode('utf-8')
                    parsed_message = json.loads(message_value)  # Parse JSON.
                    # Extract the URL.
                    url_to_crawl = parsed_message.get('url')

                    if url_to_crawl:
                        fetch_and_process_page(url_to_crawl)
                        processed_pages += 1  # testing purposes
                        print(f"Processed pages: {processed_pages}")

                    else:
                        print(
                            f"Received message without 'url' key: {message_value}")

                except json.JSONDecodeError as e:
                    print(
                        f"Invalid JSON: {e}. Message: {message_value[:100]}...")

                except Exception as e:
                    print(
                        f"Error processing consumed message: {message_value} -----> with Error : {e}")

    except KafkaException as e:
        print(f"Kafka exception in main loop: {e}")

    except Exception as e:
        print(f"An unexpected error occurred in main loop: {e}")

    finally:
        consumer.close()  # leaves the consumer group.
        # ensures any buffered messages get sent to Kafka.
        producer.flush(timeout=10)
        mongo_client.close()  # closes DB connection.
        print("Connections closed.")
