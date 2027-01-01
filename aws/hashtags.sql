-- Athena: the table over the files Kafka Connect writes, and the trend report.
-- Replace LAKE_BUCKET with your bucket name.
CREATE EXTERNAL TABLE clickcart_learn.hashtags (
  source string,
  hashtag string,
  language string,
  `time` string
)
PARTITIONED BY (`day` string)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://LAKE_BUCKET/lake/hashtags/';

-- Run once for each new day, so Athena finds its folder.
MSCK REPAIR TABLE clickcart_learn.hashtags;

-- Fastest-rising hashtags: the last 15 minutes against the 15 before.
WITH tags AS (
  SELECT hashtag, from_iso8601_timestamp("time") AS seen
  FROM clickcart_learn.hashtags
  -- Labels for paid posts, and adult tags that were stored before the producer blocked them.
  WHERE hashtag NOT IN ('fcf', 'fansly', 'ad', 'paidlink')
),
newest AS (
  SELECT MAX(seen) AS latest FROM tags
)
SELECT hashtag,
       COUNT_IF(seen <= latest - INTERVAL '15' MINUTE) AS before_15_min,
       COUNT_IF(seen >  latest - INTERVAL '15' MINUTE) AS last_15_min,
       COUNT_IF(seen >  latest - INTERVAL '15' MINUTE)
         - COUNT_IF(seen <= latest - INTERVAL '15' MINUTE) AS rise
FROM tags CROSS JOIN newest
WHERE seen > latest - INTERVAL '30' MINUTE
GROUP BY hashtag
HAVING COUNT(*) >= 5
ORDER BY rise DESC, last_15_min DESC, hashtag
LIMIT 15;
