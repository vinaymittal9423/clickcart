-- Copy the day's Parquet from S3. Files already loaded are skipped by COPY itself.
COPY INTO CLICKCART.RAW.ORDERS
  (order_id, customer_id, product_id, quantity, unit_price, city, status, ordered_at, amount, source_file)
FROM (
  SELECT $1:order_id::STRING, $1:customer_id::STRING, $1:product_id::STRING, $1:quantity::NUMBER,
         $1:unit_price::NUMBER(12,2), $1:city::STRING, $1:status::STRING, $1:ordered_at::TIMESTAMP_NTZ,
         $1:amount::NUMBER(14,2), METADATA$FILENAME
  FROM '@CLICKCART.RAW.LAKE/orders/order_date={day}/'
);
