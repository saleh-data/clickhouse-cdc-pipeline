-- kafka_tables.order_items definition
CREATE TABLE kafka_tables.order_items (
  `before` Tuple(
    id Int32,
    order_id Int32,
    product_id Int32,
    quantity Int32,
    price Decimal(10, 2),
    cost_price Decimal(10, 2),
    created_at String,
    updated_at String
  ),
  `after` Tuple(
    id Int32,
    order_id Int32,
    product_id Int32,
    quantity Int32,
    price Decimal(10, 2),
    cost_price Decimal(10, 2),
    created_at String,
    updated_at String
  ),
  `source` Tuple(
    version String,
    connector String,
    name String,
    ts_ms DateTime,
    snapshot Nullable(String),
    db String,
    sequence Nullable(String),
    `table` Nullable(String),
    server_id UInt64,
    gtid Nullable(String),
    file String,
    pos UInt64,
    row Int32,
    thread UInt64,
    query Nullable(String)
  ),
  `op` String,
  `ts_ms` Nullable(DateTime),
  `transaction` Tuple(
    id String,
    total_order UInt64,
    data_collection_order UInt64
  )
) ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092',
kafka_topic_list = 'demo_db_master.demo.order_items',
kafka_group_name = 'clickhouse_order_items',
kafka_format = 'AvroConfluent',
kafka_num_consumers = 1,
format_avro_schema_registry_url = 'http://schema-registry:8081';