-- Create keyspace
CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3};

USE warehouse;

CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id VARCHAR,
    zone_id VARCHAR,
    available BIGINT,
    reserved BIGINT,
    update_time TIMESTAMP,
    PRIMARY KEY (product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS inventory_by_zone (
    product_id VARCHAR,
    zone_id VARCHAR,
    available BIGINT,
    reserved BIGINT,
    update_time TIMESTAMP,
    PRIMARY KEY (zone_id, product_id)
);

CREATE TABLE IF NOT EXISTS orders (
    order_id BIGINT PRIMARY KEY,
    status VARCHAR,
    update_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS orders_to_products (
    order_id BIGINT,
    product_id VARCHAR,
    zone_id VARCHAR,
    quantity BIGINT,
    PRIMARY KEY (order_id, product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id BIGINT PRIMARY KEY
);
