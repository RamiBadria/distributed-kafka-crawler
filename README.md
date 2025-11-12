# Distributed Wikipedia Crawler

This project is a scalable, distributed web crawling and scraping system built with Python, Kafka, and MongoDB. It is designed to efficiently fetch, process, and store articles from Wikipedia in a fault-tolerant way.

The system is fully containerized with Docker and ready for scaled deployment using Docker Swarm.

## 🚀 Core Features

* **Distributed Architecture:** Decouples the crawling (fetching HTML) and scraping (parsing data) into separate, scalable worker services.
* **Message Queue Backbone:** Uses **Apache Kafka** (in KRaft mode) as a high-throughput message bus for the URL frontier (`urls_to_crawl`) and the raw HTML pipeline (`raw_html`).
* **Scalable & Resilient:** Workers can be scaled to any number of replicas using `docker stack deploy`. Kafka ensures no data is lost if a worker fails.
* **Persistent Storage:** Uses **MongoDB** to store all final, extracted data.
* **Duplicate Prevention:** A dedicated MongoDB collection (`visited_urls`) is used to track all visited URLs, preventing redundant work and infinite loops.
* **Automatic Seeding:** A dedicated service creates the Kafka topics and seeds the queue with an initial URL (`Special:random`) to kickstart the crawl.

## 🏛️ Architecture Diagram

Here is the high-level data flow for the system:

```
+-------------------+
|  Seed URL Service |
| (Runs Once)       |
+-------+-----------+
        |
        V
+---------------------------------+
|  Apache Kafka (URL Frontier)    |
|  (urls_to_crawl topic)          |
|  (KRaft Mode)                   |
+---------------------------------+
        ^
        |
(New URLs Discovered)
        |
        |
(Consumes URLs)
        V
+----------------+      +----------------+
|                |      |                |
| Crawler Worker |<---->| Crawler Worker |... (3 Replicas)
| (Python/BS/Req)|      | (Python/BS/Req)|
|                |      |                |
+-------+--------+      +-------+--------+
        |
        |
 (Raw HTML)
        V
+---------------------------------+
|  Apache Kafka (Data Pipelines)  |
|  (raw_html topic)               |
|  (KRaft Mode)                   |
+---------------------------------+
        |
        |
(Consumes Raw HTML)
        V
+----------------+      +----------------+
|                |      |                |
| Scraper Worker |<---->| Scraper Worker |... (3 Replicas)
| (Python/BS)    |      | (Python/BS)    |
|                |      |                |
+-------+--------+      +-------+--------+
        |
        |
(Processed Text)
        V
+---------------------------------+
|  MongoDB Database               |
|  ('wikipedia_crawl')            |
|  -----------------------------  |
|  - Collection: 'wikipedia_pages'| (Final Data)
|  - Collection: 'visited_urls'   | (Deduplication)
+---------------------------------+
```

## 🛠️ How to Run

This project is designed to be run using Docker Swarm to enable service scaling.

### Prerequisites

* [Docker](https://www.docker.com/get-started)
* [Docker Compose](https://docs.docker.com/compose/install/)

### Deployment

1.  **Initialize Docker Swarm:**
    ```bash
    docker swarm init
    ```
    *(If you are already in a swarm, you can skip this.)*

2.  **Make Scripts Executable:**
    This is a one-time step to ensure the wait scripts are runnable.
    ```bash
    chmod +x wait-for.sh
    chmod +x create_topics_and_seed.sh
    ```

3.  **Deploy the Stack:**
    This command will build the images and deploy all services, including 3 replicas each of the crawler and scraper workers.
    ```bash
    docker stack deploy -c docker-compose.yml wiki_crawler
    ```

4.  **Monitor the Services:**
    To see the status of your services and confirm the 3/3 replicas are running:
    ```bash
    docker stack services wiki_crawler
    ```

5.  **Shut Down the Stack:**
    To stop and remove all services:
    ```bash
    docker stack rm wiki_crawler
    ```

## 📂 Project Structure

```
.
├── docker-compose.yml        # Main Docker Compose file for stack deployment
├── requirements.txt            # Python dependencies for workers
├── wait-for.sh                 # Utility script to wait for services
├── crawler_worker.py           # Python script for the Crawler Worker
├── html_storage_worker.py      # Python script for the Scraper Worker
├── create_topics_and_seed.sh     # Utility script to init Kafka topics
│
├── kafka-config/
│   └── server.properties       # Kafka KRaft mode configuration
│
└── docker/
    ├── Dockerfile.crawler      # Dockerfile for the Crawler Worker
    ├── Dockerfile.html_storage # Dockerfile for the Scraper Worker
    └── Dockerfile.seed         # Dockerfile for the Kafka seed service
```