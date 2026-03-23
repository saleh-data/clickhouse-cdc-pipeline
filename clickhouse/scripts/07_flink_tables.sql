-- demo_tables.products_flink definition
CREATE TABLE demo_tables.products_flink (
  `id` UInt32,
  `name` LowCardinality(String),
  `description` Nullable(String),
  `price` Decimal(10, 2),
  `cost_price` Decimal(10, 2),
  `created_at` DateTime,
  `updated_at` DateTime,
  `kafka_timestamp` DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (name, id) SETTINGS index_granularity = 8192;
-- demo_tables.orders_flink definition
CREATE TABLE demo_tables.orders_flink (
  `id` UInt64,
  `customer_name` String,
  `status` LowCardinality(String),
  `total_amount` Decimal(10, 2),
  `created_at` DateTime,
  `updated_at` DateTime,
  `kafka_timestamp` DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (customer_name, status, id) SETTINGS index_granularity = 8192;
-- demo_tables.order_items_flink definition
CREATE TABLE demo_tables.order_items_flink (
  `id` UInt64,
  `order_id` UInt64,
  `product_id` UInt32,
  `quantity` UInt32,
  `price` Decimal(10, 2),
  `cost_price` Decimal(10, 2),
  `created_at` DateTime,
  `updated_at` DateTime,
  `kafka_timestamp` DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (order_id, product_id, id) SETTINGS index_granularity = 8192;
-- demo_tables.daily_sales_stats_flink definition
CREATE TABLE demo_tables.daily_sales_stats_flink (
  `day` Date,
  `total_orders` Float64,
  `total_items_sold` Float64,
  `total_revenue` Float64,
  `total_cost` Float64,
  `total_profit` Float64,
  `average_order_value` Float64
) ENGINE = MergeTree
ORDER BY day SETTINGS index_granularity = 8192;