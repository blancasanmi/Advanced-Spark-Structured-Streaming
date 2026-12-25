#!/bin/bash

docker exec kafka kafka-topics --create --if-not-exists --topic valid_topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

docker exec kafka kafka-topics --create --if-not-exists --topic invalid_topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1