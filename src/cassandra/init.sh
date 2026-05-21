#!/bin/bash

echo "Waiting for Cassandra to be ready..."
until cqlsh cassandra-1 -e "SELECT release_version FROM system.local" > /dev/null 2>&1; do
  sleep 2
done

echo "Cassandra is up -- creating keyspace and tables"
cqlsh cassandra-1 -f /src/cassandra/init.cql

if [ $? -eq 0 ]; then
  echo "Tables created successfully"
else
  echo "Failed to create tables" >&2
  exit 1
fi
