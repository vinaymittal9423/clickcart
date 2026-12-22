-- Outside the transaction, because any CREATE statement commits it.
CREATE OR REPLACE TEMPORARY TABLE CLICKCART.RAW.CUSTOMER_SNAPSHOT AS
SELECT $1:customer_id::STRING AS customer_id, $1:city::STRING AS city, $1:segment::STRING AS segment
FROM '@CLICKCART.RAW.LAKE/customers/load_date={day}/';

-- Consume the stream inside one transaction: either everything is merged or nothing is.
BEGIN;

MERGE INTO CLICKCART.CORE.DIM_PRODUCT t
USING (
  SELECT $1:product_id::STRING AS product_id, $1:product_name::STRING AS product_name,
         $1:category::STRING AS category, $1:list_price::NUMBER(12,2) AS list_price
  FROM '@CLICKCART.RAW.LAKE/products/'
) s ON t.product_id = s.product_id
WHEN MATCHED THEN UPDATE SET product_name = s.product_name, category = s.category, list_price = s.list_price
WHEN NOT MATCHED THEN INSERT (product_id, product_name, category, list_price)
  VALUES (s.product_id, s.product_name, s.category, s.list_price);

-- A re-run can deliver an order twice, so keep the newest copy before merging.
MERGE INTO CLICKCART.CORE.FACT_ORDER t
USING (
  SELECT order_id, customer_id, product_id, ordered_at, quantity, amount, status
  FROM CLICKCART.RAW.NEW_ORDERS
  QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY loaded_at DESC, source_file DESC) = 1
) s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET quantity = s.quantity, amount = s.amount, status = s.status
WHEN NOT MATCHED THEN INSERT (order_id, customer_id, product_id, order_date, ordered_at, quantity, amount, status)
  VALUES (s.order_id, s.customer_id, s.product_id, s.ordered_at::DATE, s.ordered_at, s.quantity, s.amount, s.status);

-- Type 2 change: close the old version, then open a new one. Days older than the
-- current version are ignored, so a backfill never rewrites newer history.
UPDATE CLICKCART.CORE.DIM_CUSTOMER t SET valid_to = '{day}'::DATE
FROM CLICKCART.RAW.CUSTOMER_SNAPSHOT s
WHERE t.customer_id = s.customer_id AND t.valid_to IS NULL AND t.valid_from < '{day}'::DATE
  AND (t.city <> s.city OR t.segment <> s.segment);

INSERT INTO CLICKCART.CORE.DIM_CUSTOMER (customer_id, city, segment, valid_from, valid_to)
SELECT s.customer_id, s.city, s.segment, '{day}'::DATE, NULL
FROM CLICKCART.RAW.CUSTOMER_SNAPSHOT s
LEFT JOIN CLICKCART.CORE.DIM_CUSTOMER t ON t.customer_id = s.customer_id AND t.valid_to IS NULL
WHERE t.customer_id IS NULL;

COMMIT;
