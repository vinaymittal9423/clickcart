UNLOAD (
  SELECT p.category,
         COUNT(*)                  AS orders,
         SUM(o.quantity)           AS units,
         ROUND(SUM(o.amount), 2)   AS revenue
  FROM {database}.clean_orders o
  JOIN {database}.products p ON p.product_id = o.product_id
  WHERE o.run_id = '{run_id}'
  GROUP BY p.category
)
TO 's3://{bucket}/marts/category_sales/run_id={run_id}/'
WITH (format = 'PARQUET', compression = 'SNAPPY')
