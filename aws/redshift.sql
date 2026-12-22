-- Rows of one product live together, so joins on product_id need no data movement.
CREATE TABLE IF NOT EXISTS fact_order (
  order_id VARCHAR(32), customer_id VARCHAR(16), product_id VARCHAR(8), quantity INTEGER,
  unit_price DOUBLE PRECISION, city VARCHAR(32), status VARCHAR(16), ordered_at TIMESTAMP, amount DOUBLE PRECISION
) DISTKEY (product_id) SORTKEY (ordered_at);

-- Small table, copied to every node.
CREATE TABLE IF NOT EXISTS dim_product (
  category VARCHAR(32), list_price BIGINT, product_id VARCHAR(8), product_name VARCHAR(64)
) DISTSTYLE ALL;

TRUNCATE fact_order;
TRUNCATE dim_product;
COPY fact_order FROM 's3://{bucket}/lake/curated/orders/order_date={day}/' IAM_ROLE default FORMAT AS PARQUET;
COPY dim_product FROM 's3://{bucket}/lake/curated/products/' IAM_ROLE default FORMAT AS PARQUET;

SELECT p.category, COUNT(*) AS orders, SUM(f.quantity) AS units, ROUND(SUM(f.amount)) AS revenue
FROM fact_order f JOIN dim_product p ON p.product_id = f.product_id
GROUP BY p.category ORDER BY revenue DESC;
