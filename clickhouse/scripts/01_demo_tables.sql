CREATE DATABASE IF NOT EXISTS kafka_tables;
CREATE DATABASE IF NOT EXISTS demo_tables;

-- demo_tables.products definition
CREATE TABLE demo_tables.products (
  `id` UInt32,
  `name` LowCardinality(String),
  `description` Nullable(String),
  `price` Decimal(10, 2),
  `cost_price` Decimal(10, 2),
  `created_at` DateTime,
  `updated_at` DateTime,
  `ts_debezium_ms` DateTime,
  `is_deleted` UInt8,
  `kafka_timestamp` DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(updated_at, is_deleted)
ORDER BY (name, id) SETTINGS index_granularity = 8192;
-- demo_tables.orders definition
CREATE TABLE demo_tables.orders (
  `id` UInt64,
  `customer_name` String,
  `status` LowCardinality(String),
  `total_amount` Decimal(10, 2),
  `created_at` DateTime,
  `updated_at` DateTime,
  `ts_debezium_ms` DateTime,
  `is_deleted` UInt8,
  `kafka_timestamp` DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(updated_at, is_deleted)
ORDER BY (customer_name, status, id) SETTINGS index_granularity = 8192;
-- demo_tables.order_items definition
CREATE TABLE demo_tables.order_items (
  `id` UInt64,
  `order_id` UInt64,
  `product_id` UInt32,
  `quantity` UInt32,
  `price` Decimal(10, 2),
  `cost_price` Decimal(10, 2),
  `created_at` DateTime,
  `updated_at` DateTime,
  `ts_debezium_ms` DateTime,
  `is_deleted` UInt8,
  `kafka_timestamp` DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(updated_at, is_deleted)
ORDER BY (order_id, product_id, id) SETTINGS index_granularity = 8192;