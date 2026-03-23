-- materialized for products
CREATE MATERIALIZED VIEW demo_tables.materialized_products TO demo_tables.products
(
    id UInt32,
    name LowCardinality(String),
    description Nullable(String),
    price Decimal(10,2),
    cost_price Decimal(10,2),
    created_at DateTime,
    updated_at DateTime,
    ts_debezium_ms DateTime,
    is_deleted UInt8,
    kafka_timestamp DateTime 
) AS
SELECT
    if(op = 'd', before.id, after.id) AS id,
    if(op = 'd', before.name, after.name) AS name,
    if(op = 'd', before.description, after.description) AS description,
    if(op = 'd', before.price, after.price) AS price,
    if(op = 'd', before.cost_price, after.cost_price) AS cost_price,
    if(op = 'd', toDateTime(trim(TRAILING 'Z' FROM before.created_at)), toDateTime(trim(TRAILING 'Z' FROM after.created_at))) AS created_at,
    if(op = 'd', toDateTime(trim(TRAILING 'Z' FROM before.updated_at)), toDateTime(trim(TRAILING 'Z' FROM after.updated_at))) AS updated_at,
    if(op = 'd', 1, 0) AS is_deleted,
    if(op = 'd', source.ts_ms, source.ts_ms) AS ts_debezium_ms
FROM kafka_tables.products
WHERE (op = 'c') OR (op = 'r') OR (op = 'u') OR (op = 'd');
-- materialized for orders
CREATE MATERIALIZED VIEW demo_tables.materialized_orders TO demo_tables.orders
(
    id UInt64,
    customer_name String,
    status LowCardinality(String),
    total_amount Decimal(10,2),
    created_at DateTime,
    updated_at DateTime,
    ts_debezium_ms DateTime,
    is_deleted UInt8,
    kafka_timestamp DateTime
) AS
SELECT
    if(op = 'd', before.id, after.id) AS id,
    if(op = 'd', before.customer_name, after.customer_name) AS customer_name,
    if(op = 'd', before.status, after.status) AS status,
    if(op = 'd', before.total_amount, after.total_amount) AS total_amount,
    if(op = 'd', toDateTime(trim(TRAILING 'Z' FROM before.created_at)), toDateTime(trim(TRAILING 'Z' FROM after.created_at))) AS created_at,
    if(op = 'd', toDateTime(trim(TRAILING 'Z' FROM before.updated_at)), toDateTime(trim(TRAILING 'Z' FROM after.updated_at))) AS updated_at,
    if(op = 'd', 1, 0) AS is_deleted,
    source.ts_ms AS ts_debezium_ms
FROM kafka_tables.orders
WHERE (op = 'c') OR (op = 'r') OR (op = 'u') OR (op = 'd');
-- materialized for order_items
CREATE MATERIALIZED VIEW demo_tables.materialized_order_items TO demo_tables.order_items
(
    id UInt64,
    order_id UInt64,
    product_id UInt32,
    quantity UInt32,
    price Decimal(10,2),
    cost_price Decimal(10,2),
    created_at DateTime,
    updated_at DateTime,
    ts_debezium_ms DateTime,
    is_deleted UInt8,
    kafka_timestamp DateTime
) AS
SELECT
    if(op = 'd', before.id, after.id) AS id,
    if(op = 'd', before.order_id, after.order_id) AS order_id,
    if(op = 'd', before.product_id, after.product_id) AS product_id,
    if(op = 'd', before.quantity, after.quantity) AS quantity,
    if(op = 'd', before.price, after.price) AS price,
    if(op = 'd', before.cost_price, after.cost_price) AS cost_price,
    if(op = 'd', toDateTime(trim(TRAILING 'Z' FROM before.created_at)), toDateTime(trim(TRAILING 'Z' FROM after.created_at))) AS created_at,
    if(op = 'd', toDateTime(trim(TRAILING 'Z' FROM before.updated_at)), toDateTime(trim(TRAILING 'Z' FROM after.updated_at))) AS updated_at,
    if(op = 'd', 1, 0) AS is_deleted,
    source.ts_ms AS ts_debezium_ms
FROM kafka_tables.order_items
WHERE (op = 'c') OR (op = 'r') OR (op = 'u') OR (op = 'd');
