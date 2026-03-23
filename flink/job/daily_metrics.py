# from pyflink.table import EnvironmentSettings, TableEnvironment
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment, EnvironmentSettings
import os

def run_flink_job():
    # Create streaming environment
    env = StreamExecutionEnvironment.get_execution_environment()

    settings = EnvironmentSettings.new_instance()\
                      .in_streaming_mode()\
                      .build()

    # create table environment
    tbl_env = StreamTableEnvironment.create(stream_execution_environment=env,
                                            environment_settings=settings)
        
    source_orders_sql = """
        CREATE TABLE source_orders (
            id INT,
            customer_name STRING,
            status STRING,
            total_amount DECIMAL(10, 2),
            created_at STRING,
            updated_at STRING,
            created_at_ms AS to_timestamp(REPLACE(TRIM(TRAILING 'Z' from created_at), 'T', ' ')),
            updated_at_ms AS to_timestamp(REPLACE(TRIM(TRAILING 'Z' from updated_at), 'T', ' ')),
            WATERMARK FOR updated_at_ms AS updated_at_ms - INTERVAL '6' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'demo_db_master.demo.orders',
            'properties.bootstrap.servers' = 'kafka:9092',
            'properties.group.id' = 'test_group',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'debezium-avro-confluent',
            'debezium-avro-confluent.url' = 'http://schema-registry:8081'
        )
    """ 
    source_order_items_sql = """
        CREATE TABLE source_order_items (
            id INT,
            order_id INT,
            product_id INT,
            quantity INT,
            cost_price DECIMAL(10, 2),
            price DECIMAL(10, 2),
            created_at STRING,
            updated_at STRING,
            created_at_ms AS to_timestamp(REPLACE(TRIM(TRAILING 'Z' from created_at), 'T', ' ')),
            updated_at_ms AS to_timestamp(REPLACE(TRIM(TRAILING 'Z' from updated_at), 'T', ' ')),
            WATERMARK FOR updated_at_ms AS updated_at_ms - INTERVAL '6' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'demo_db_master.demo.order_items',
            'properties.bootstrap.servers' = 'kafka:9092',
            'properties.group.id' = 'test_group',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'debezium-avro-confluent',
            'debezium-avro-confluent.url' = 'http://schema-registry:8081'
        )
    """

    sink_daily_sales_stats_sql = """
      CREATE TABLE sink_daily_sales_stats (
      `day` Date,
      `total_orders` DOUBLE,
      `total_items_sold` DOUBLE,
      `total_revenue` DOUBLE,
      `total_cost` DOUBLE,
      `total_profit` DOUBLE,
      `average_order_value` DOUBLE
    ) WITH (
      'connector' = 'clickhouse',
      'url' = 'clickhouse://clickhouse-server:8123',
      'database-name'='demo_tables',
      'table-name' = 'daily_sales_stats_flink'
    );
    """
    tbl_env.execute_sql(source_orders_sql)
    tbl_env.execute_sql(source_order_items_sql)
    tbl_env.execute_sql(sink_daily_sales_stats_sql)


    tbl_env.execute_sql(""" INSERT INTO sink_daily_sales_stats select
                        o.updated_at_ms AS `day`,
                        count(distinct  o.id) as total_orders,
                        sum(oi.quantity) AS total_items_sold,
                        sum(oi.quantity * oi.price) AS total_revenue,
                        sum(oi.quantity * oi.cost_price) AS total_cost,
                        sum(oi.quantity * oi.price) - sum(oi.quantity * oi.cost_price) AS total_profit,
                        sum(oi.quantity * oi.price) / count(distinct o.id) AS average_order_value
                        from source_orders AS o
                        left join source_order_items AS oi on o.id = oi.order_id
                         Where o.status ='completed'
                        GROUP BY TUMBLE(o.updated_at_ms, INTERVAL '1' MINUTE),
                         o.updated_at_ms """).wait()
if __name__ == "__main__":
    run_flink_job()