#!/bin/bash
docker exec kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka-1:9092 --topic transactions | awk -F: '{s+=$3} END{print s}'
