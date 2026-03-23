-- demo_tables.daily_sales_stats definition
CREATE TABLE demo_tables.daily_sales_stats (
  `day` Date,
  `total_orders` AggregateFunction(sum, Float64),
  `total_items_sold` AggregateFunction(sum, Float64),
  `total_revenue` AggregateFunction(sum, Float64),
  `total_cost` AggregateFunction(sum, Float64),
  `total_profit` AggregateFunction(sum, Float64),
  `average_order_value` AggregateFunction(avg, Float64)
) ENGINE = AggregatingMergeTree
ORDER BY day SETTINGS index_granularity = 8192;