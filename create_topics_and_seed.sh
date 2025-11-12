#!/bin/bash
set -e # Exit immediately if a command exits with a non-zero status

/usr/local/bin/wait-for.sh kafka:9092 -t 60 -- \
/bin/bash -c " \
echo 'Creating urls_to_crawl topic...' && \
/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic urls_to_crawl --partitions 3 --replication-factor 1 && \
echo 'Creating raw_html topic...' && \
/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic raw_html --partitions 3 --replication-factor 1 && \
echo 'Producing initial URL...' && \
printf '{\"url\":\"https://en.wikipedia.org/wiki/Special:random\"}\n' | \
/opt/kafka/bin/kafka-console-producer.sh --broker-list kafka:9092 --topic urls_to_crawl \
"

echo "Topic creation and initial URL seeding complete."