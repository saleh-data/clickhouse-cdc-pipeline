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
    sink_order_items_sql = """
      CREATE TABLE sink_order_items (
      id DECIMAL(20, 0),
      `order_id` DECIMAL(20, 0),
      `product_id` DECIMAL(20, 0),
      `quantity` INT,
      `price` Decimal(10,2),
      `cost_price` Decimal(10,2),
      created_at TIMESTAMP ,
      updated_at TIMESTAMP ,
      kafka_timestamp TIMESTAMP,
      PRIMARY KEY (id) NOT ENFORCED
    ) WITH (
      'connector' = 'clickhouse',
      'url' = 'clickhouse://clickhouse-server:8123',
      'database-name'='demo_tables',
      'table-name' = 'order_items_flink'
    );
    """

    tbl_env.execute_sql(source_order_items_sql)
    tbl_env.execute_sql(sink_order_items_sql)
    tbl_env.execute_sql("""INSERT INTO  sink_order_items  select id,order_id,product_id,quantity,
                        cost_price, price, created_at_ms,updated_at_ms,now() from source_order_items""").wait()
if __name__ == "__main__":
    run_flink_job()