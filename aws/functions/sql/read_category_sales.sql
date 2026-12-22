SELECT category, orders, units, revenue
FROM {database}.category_sales
WHERE run_id = '{run_id}'
ORDER BY revenue DESC
