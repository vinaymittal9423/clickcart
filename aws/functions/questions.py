"""The fixed questions a visitor can ask. Visitors choose a key; they never send SQL."""

QUESTIONS = {
    "top_products": ("Which products earned the most?", """
SELECT p.product_name, SUM(o.quantity) AS units, ROUND(SUM(o.amount), 2) AS revenue
FROM {database}.clean_orders o
JOIN {database}.products p ON p.product_id = o.product_id
WHERE o.run_id = '{run_id}'
GROUP BY p.product_name
ORDER BY revenue DESC
LIMIT 5"""),
    "busy_hours": ("When do customers order?", """
SELECT CAST(SUBSTR(ordered_at, 12, 2) AS INTEGER) AS hour_utc, COUNT(*) AS orders
FROM {database}.clean_orders
WHERE run_id = '{run_id}'
GROUP BY 1
ORDER BY orders DESC
LIMIT 5"""),
    "city_rank": ("What sells best in each city?", """
WITH sales AS (
  SELECT o.city, p.category, SUM(o.amount) AS revenue
  FROM {database}.clean_orders o
  JOIN {database}.products p ON p.product_id = o.product_id
  WHERE o.run_id = '{run_id}'
  GROUP BY o.city, p.category
), ranked AS (
  SELECT city, category, ROUND(revenue, 2) AS revenue,
         ROW_NUMBER() OVER (PARTITION BY city ORDER BY revenue DESC) AS place
  FROM sales
)
SELECT city, category, revenue FROM ranked WHERE place = 1 ORDER BY revenue DESC"""),
    "rejects": ("Why were rows rejected?", """
SELECT reject_reason, COUNT(*) AS orders
FROM {database}.rejected_orders
WHERE run_id = '{run_id}'
GROUP BY reject_reason
ORDER BY orders DESC"""),
}
