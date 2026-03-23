from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.models import Variable
from datetime import datetime, timedelta
import clickhouse_connect

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 2, 2)
}

# Define the DAG (daily schedule or backfill)
dag = DAG(
    'daily_metrics_pipeline',
    default_args=default_args,
    description='Compute and insert daily e-commerce metrics (incremental/backfill) into ClickHouse',
    schedule_interval='0 */6 * * *', 
    catchup=True
)

def compute_daily_metrics(**kwargs):
    """
    Connects to ClickHouse and computes daily metrics. The query is designed so that:
      - When processing a single execution_date, it returns one row.
      - When backfilling (or if you relax the date filter), it may return multiple rows.
    The complete result set is pushed via XCom.
    """
    last_processed_ts = Variable.get("last_processed_ts", default_var="1970-01-01 00:00:00")
    client = clickhouse_connect.get_client(host='clickhouse-server', port=8123)
    query = """SELECT
          toDate(o.created_at) AS day,
          count(o.id) AS total_orders,
          sum(oi.quantity) AS total_items_sold,
          sum(oi.quantity * oi.price) AS total_revenue,
          sum(oi.quantity * oi.cost_price) AS total_cost,
          sum(oi.quantity * oi.price) - sum(oi.quantity * oi.cost_price) AS total_profit,
          sum(oi.quantity * oi.price) / count(o.id) AS average_order_value,
          max(o.updated_at) AS max_updated_at
      FROM demo_tables.orders AS o final
      JOIN demo_tables.order_items AS oi ON o.id = oi.order_id
      Where o.status ='completed' and o.updated_at > %(v1)s
      GROUP BY day
      ORDER BY day;"""
    parameters={'v1':last_processed_ts}
    results= client.query(query,parameters=parameters)
    client.close()
    # Push the list of rows to XCom. Each row has the structure:
    kwargs['ti'].xcom_push(key='daily_metrics', value=results.result_rows)
    
    if results.result_rows:
        # update the watermark using the maximum updated_at value.
        max_updated_at = max(row[-1] for row in results.result_rows)
        Variable.set("last_processed_ts", max_updated_at)
    return results

def insert_daily_metrics(**kwargs):
    """
    Retrieves computed daily metrics from XCom (which may be a list of rows) and inserts
    each row into the target ClickHouse table.
    """
    ti = kwargs['ti']
    daily_metrics_list = ti.xcom_pull(key='daily_metrics', 
                                      task_ids='compute_daily_metrics')
    
    if not daily_metrics_list:
        print("No new or updated metrics found for this period; nothing to insert.")
        return "No Data"
    
    client = clickhouse_connect.get_client(host='clickhouse-server', port=8123)
    
    # Loop over each row and insert it into the target table.
    for row in daily_metrics_list:
        # Unpack each row. The last column (max_updated_at) is used only for watermark update.
        day, total_orders, total_items_sold, total_revenue, total_cost, total_profit, average_order_value, _ = row
        insert_query = f"""
        INSERT INTO demo_tables.daily_sales_stats 
        select '{day}', sumState({float(total_orders)}), 
        sumState({float(total_items_sold)}), sumState({float(total_revenue)}),
        sumState({float(total_cost)}), sumState({float(total_profit)}),
        avgState({float(average_order_value)})
        """
        result_native= client.query(insert_query)
    
    return "Success"

# Task 1: Compute Daily Metrics (incremental/backfill)
compute_metrics_task = PythonOperator(
    task_id='compute_daily_metrics',
    python_callable=compute_daily_metrics,
    provide_context=True,
    dag=dag
)

# Task 2: Insert Daily Metrics into the target table
insert_metrics_task = PythonOperator(
    task_id='insert_daily_metrics',
    python_callable=insert_daily_metrics,
    provide_context=True,
    dag=dag
)

# Define task dependencies
compute_metrics_task >> insert_metrics_task
