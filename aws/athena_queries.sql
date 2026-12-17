-- Gold layer: query silver Parquet in S3 with Athena (partition pruning on order_date)
CREATE EXTERNAL TABLE IF NOT EXISTS silver_orders (
  order_id string, customer_id string, product string,
  quantity int, unit_price double, status string, revenue double
)
PARTITIONED BY (order_date date)
STORED AS PARQUET
LOCATION 's3://<bucket>/silver/orders/';

-- Daily revenue by product
SELECT order_date, product, COUNT(*) AS orders, SUM(quantity) AS units,
       ROUND(SUM(revenue), 2) AS revenue
FROM silver_orders
WHERE status = 'completed'
GROUP BY order_date, product
ORDER BY order_date, product;
