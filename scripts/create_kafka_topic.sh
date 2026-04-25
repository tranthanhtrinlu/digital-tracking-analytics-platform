#!/bin/bash

kafka-topics --create \
  --topic tracking_events \
  --bootstrap-server dt-kafka:29092 \
  --partitions 1 \
  --replication-factor 1

kafka-topics --list \
  --bootstrap-server dt-kafka:29092