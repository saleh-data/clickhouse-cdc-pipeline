# Real-Time E-Commerce Analytics Pipeline

A data engineering project demonstrating real-time CDC (Change Data Capture) from MySQL to ClickHouse via Kafka, with two processing approaches: **batch** (ClickHouse Kafka Engine + Airflow) and **streaming** (Apache Flink).

## Architecture

```mermaid
graph LR
    MySQL -- CDC via Debezium --> Kafka

    subgraph "Path A: Batch"
        Kafka --> KE[ClickHouse Kafka Engine]
        KE --> MV[Materialized Views]
        MV --> DT[Demo Tables]
        DT --> Airflow
        Airflow --> DS[daily_sales_stats]
    end

    subgraph "Path B: Streaming"
        Kafka --> Flink[Apache Flink]
        Flink --> FT[Flink Tables]
        Flink --> FSS[daily_sales_stats_flink]
    end
```

### Components

| Component | Purpose |
|-----------|---------|
| **MySQL** | Source OLTP database (products, orders, order_items) |
| **Debezium** | CDC connector capturing row-level changes from MySQL binlog |
| **Kafka + Schema Registry** | Event streaming with Avro serialization |
| **ClickHouse** | OLAP database for analytics (ReplacingMergeTree / AggregatingMergeTree) |
| **Conduktor** | Kafka management UI |
| **Apache Airflow** | Batch job scheduler computing daily sales metrics every 6 hours |
| **Apache Flink** | Stream processing alternative — sinks data and computes metrics in real time |

## Project Structure

```
.
├── .env.example                    # Environment variable template
├── docker-compose.yml              # Main stack (Kafka, MySQL, ClickHouse, Airflow, Flink, Conduktor)
├── kafka/
│   ├── debezium-mysql-connector.json   # Debezium connector configuration
│   └── scripts/
│       ├── first_migration.sql         # MySQL schema + seed data
│       ├── register-connector.sh       # Script to register Debezium connector via REST API
│       ├── conduktor-config.yaml       # Conduktor platform configuration
│       └── postgres-init.sql           # PostgreSQL init for Conduktor
├── clickhouse/
│   └── scripts/
│       ├── 01_demo_tables.sql          # Target tables (ReplacingMergeTree)
│       ├── 02_kafka_orders.sql         # Kafka Engine tables for orders
│       ├── 03_kafka_products.sql       # Kafka Engine tables for products
│       ├── 04_kafka_order_items.sql    # Kafka Engine tables for order_items
│       ├── 05_materialized_views.sql   # Materialized views (Kafka → demo tables)
│       ├── 06_daily_metrics.sql        # Daily sales stats (AggregatingMergeTree)
│       └── 07_flink_tables.sql         # Alternative tables for Flink path
├── airflow/
│   ├── Dockerfile
│   └── dags/
│       └── daily_metrics.py            # DAG: incremental daily metrics computation
└── flink/
    ├── Dockerfile                      # Multi-stage: builds ClickHouse connector + PyFlink
    └── job/
        ├── sink_products.py            # Stream products from Kafka → ClickHouse
        ├── sink_orders.py              # Stream orders from Kafka → ClickHouse
        ├── sink_order_items.py         # Stream order_items from Kafka → ClickHouse
        └── daily_metrics.py            # Tumbling window aggregation for daily metrics
```

## Prerequisites

- Docker & Docker Compose
- ~8 GB of free RAM (all services run simultaneously)
- A database client that supports ClickHouse (e.g., DBeaver, DataGrip) or use the built-in `clickhouse-client`

> **Note:** The Flink image builds the ClickHouse connector from source on first run. The initial `docker-compose up` may take 10-15 minutes.

## Getting Started

### 1. Configure Environment Variables

```bash
cp .env.example .env
```

Edit `.env` with your own values. To generate an Airflow Fernet key:

```bash
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### 2. Start the Stack

```bash
docker-compose up -d
```

This starts: Zookeeper, Kafka, Schema Registry, Debezium Connect, MySQL, PostgreSQL, Conduktor, ClickHouse, Flink (JobManager + TaskManager), and Airflow.

Wait for all services to be healthy before proceeding:

```bash
docker-compose ps
```

Key services to watch: `kafka`, `schema-registry`, `connect`, and `mysql` should all show `healthy`. This can take 1-2 minutes.

### 3. Register the Debezium Connector

Update the password in `kafka/debezium-mysql-connector.json` to match `MYSQL_PASSWORD` from your `.env` file, then register it:

```bash
curl -X POST -H "Content-Type: application/json" \
  --data @kafka/debezium-mysql-connector.json \
  http://localhost:8083/connectors
```

Verify the connector is running:

```bash
curl http://localhost:8083/connectors/debezium-mysql-connector/status
```

You should see `"state": "RUNNING"` for both the connector and its task.

### 4. Set Up ClickHouse Tables

Connect to ClickHouse using the built-in client:

```bash
docker exec -it clickhouse-server clickhouse-client
```

Then run each SQL script in order. You can copy-paste the contents, or execute them from outside the container:

```bash
for f in 01_demo_tables 02_kafka_orders 03_kafka_products 04_kafka_order_items 05_materialized_views 06_daily_metrics; do
  docker exec -i clickhouse-server clickhouse-client --multiquery < clickhouse/scripts/${f}.sql
done

# Only if using Flink path (Path B):
docker exec -i clickhouse-server clickhouse-client --multiquery < clickhouse/scripts/07_flink_tables.sql
```

### 5. Verify CDC Is Working

After registering the connector and creating the ClickHouse tables, the seed data from MySQL should flow through automatically. Verify:

```bash
docker exec -it clickhouse-server clickhouse-client --query "SELECT count() FROM demo_tables.products"
docker exec -it clickhouse-server clickhouse-client --query "SELECT count() FROM demo_tables.orders"
docker exec -it clickhouse-server clickhouse-client --query "SELECT count() FROM demo_tables.order_items"
```

Expected: 3 products, 3 orders, 6 order items.

### 6. Choose Your Processing Path

#### Path A: Batch (Kafka Engine + Airflow)

Data flows automatically through ClickHouse Kafka Engine tables and materialized views. Airflow computes daily sales metrics every 6 hours.

Access Airflow UI at `http://localhost:8080`:
- Username: `admin`
- Password: run `docker exec -it airflow-standalone cat /opt/airflow/standalone_admin_password.txt`

Enable the `daily_metrics_pipeline` DAG from the Airflow UI, or trigger it manually for testing.

#### Path B: Streaming (Flink)

Submit Flink jobs to stream data directly from Kafka to ClickHouse:

```bash
# Sink tables (run each in order)
docker exec -it flink-jobmanager flink run -py /job/sink_products.py
docker exec -it flink-jobmanager flink run -py /job/sink_orders.py
docker exec -it flink-jobmanager flink run -py /job/sink_order_items.py

# Daily metrics (tumbling window aggregation)
docker exec -it flink-jobmanager flink run -py /job/daily_metrics.py
```

Monitor jobs at the Flink Dashboard: `http://localhost:18081`.

### 7. Test with Live Data

Insert a new order in MySQL and watch it propagate:

```bash
docker exec -it $(docker ps -qf "ancestor=mysql:5.7") mysql -uroot -p${MYSQL_ROOT_PASSWORD} demo -e "
  INSERT INTO orders (customer_name, status, total_amount) VALUES ('Test User', 'completed', 29.99);
  INSERT INTO order_items (order_id, product_id, quantity, price, cost_price) VALUES (LAST_INSERT_ID(), 1, 1, 29.99, 20.0);
"
```

Then check ClickHouse:

```bash
docker exec -it clickhouse-server clickhouse-client --query "SELECT * FROM demo_tables.orders FINAL ORDER BY id DESC LIMIT 5"
```

## UI Access

| Service | URL | Credentials |
|---------|-----|-------------|
| Conduktor (Kafka UI) | http://localhost:8087 | `CONDUKTOR_ADMIN_EMAIL` / `CONDUKTOR_ADMIN_PASSWORD` from `.env` |
| Airflow | http://localhost:8080 | `admin` / see step 6 |
| Flink Dashboard | http://localhost:18081 | No auth |
| ClickHouse HTTP | http://localhost:18123 | No auth |

### Conduktor First-Time Setup

On first login to Conduktor, you need to register the Kafka cluster:
1. Go to **Clusters** and add a new cluster
2. Set bootstrap server to `kafka:9092`
3. Add the Schema Registry URL: `http://schema-registry:8081`

This allows you to browse topics, monitor consumer groups, and inspect CDC messages.

## Data Model

### Source Tables (MySQL — `demo` database)

| Table | Description | Key Columns |
|-------|-------------|-------------|
| `products` | Product catalog | `id`, `name`, `description`, `price`, `cost_price` |
| `orders` | Customer orders | `id`, `customer_name`, `status` (pending/completed/canceled), `total_amount` |
| `order_items` | Line items per order | `id`, `order_id` → orders, `product_id` → products, `quantity`, `price`, `cost_price` |

### ClickHouse — `kafka_tables` database

Raw CDC messages consumed directly from Kafka using the **Kafka Engine**. These are transient tables — data is read once and forwarded via materialized views.

| Table | Kafka Topic | Description |
|-------|-------------|-------------|
| `products` | `demo_db_master.demo.products` | Raw Debezium CDC events for products |
| `orders` | `demo_db_master.demo.orders` | Raw Debezium CDC events for orders |
| `order_items` | `demo_db_master.demo.order_items` | Raw Debezium CDC events for order items |

### ClickHouse — `demo_tables` database (Path A: Batch)

| Table | Engine | Description |
|-------|--------|-------------|
| `products` | `ReplacingMergeTree` | Deduplicated product data with `is_deleted` flag for CDC deletes |
| `orders` | `ReplacingMergeTree` | Deduplicated order data, versioned by `updated_at` |
| `order_items` | `ReplacingMergeTree` | Deduplicated order items, versioned by `updated_at` |
| `daily_sales_stats` | `AggregatingMergeTree` | Aggregated daily metrics: total orders, revenue, cost, profit, avg order value. Uses `sumState`/`avgState` for incremental aggregation |

Materialized views (`materialized_products`, `materialized_orders`, `materialized_order_items`) transform CDC events from `kafka_tables` into the final `demo_tables`, handling inserts, updates, and deletes.

### ClickHouse — `demo_tables` database (Path B: Flink)

| Table | Engine | Description |
|-------|--------|-------------|
| `products_flink` | `ReplacingMergeTree` | Products sinked by Flink directly from Kafka |
| `orders_flink` | `ReplacingMergeTree` | Orders sinked by Flink directly from Kafka |
| `order_items_flink` | `ReplacingMergeTree` | Order items sinked by Flink directly from Kafka |
| `daily_sales_stats_flink` | `MergeTree` | Daily metrics computed by Flink using tumbling window aggregation |

## Stopping the Stack

```bash
docker-compose down
```

To also remove all volumes (databases, Kafka data, etc.):

```bash
docker-compose down -v
```

## Troubleshooting

| Problem | Solution |
|---------|----------|
| Debezium connector fails to start | Check MySQL is healthy: `docker-compose logs mysql`. Ensure binlog is enabled. |
| ClickHouse Kafka tables not consuming | Verify topics exist in Conduktor. Check Schema Registry is reachable: `curl http://localhost:8081/subjects` |
| Airflow DAG not visible | Wait ~30s for Airflow to scan the dags folder. Check logs: `docker-compose logs airflow` |
| Flink job fails | Check Flink logs at `http://localhost:18081`. Ensure ClickHouse tables (step 4) were created first. |
| Port conflict | Edit port mappings in `docker-compose.yml`. Key ports: 9092 (Kafka), 3306 (MySQL), 8080 (Airflow), 18123 (ClickHouse). |
