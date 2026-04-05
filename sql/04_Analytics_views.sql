USE DATABASE crypto_db;
USE SCHEMA crypto_schema;

-- =====================================================
-- TOP PRICE GAINERS
-- =====================================================
CREATE OR REPLACE VIEW top_gainers AS
WITH ranked_data AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY coin_id
               ORDER BY timestamp ASC
           ) AS first_row,
           ROW_NUMBER() OVER (
               PARTITION BY coin_id
               ORDER BY timestamp DESC
           ) AS last_row
    FROM CRYPTO_PRICE_CHANGE
),

price_calc AS (
    SELECT
        f.coin_id,
        f.name,
        f.price AS start_price,
        l.price AS end_price,
        (l.price - f.price) AS price_change
    FROM ranked_data f
    JOIN ranked_data l
        ON f.coin_id = l.coin_id
    WHERE f.first_row = 1
      AND l.last_row = 1
)

SELECT
    name,
    price_change
FROM price_calc
ORDER BY price_change DESC
LIMIT 10;


-- =====================================================
-- TOP PRICE LOSERS
-- =====================================================
CREATE OR REPLACE VIEW top_losers AS
WITH ranked_data AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY coin_id
               ORDER BY timestamp ASC
           ) AS first_row,
           ROW_NUMBER() OVER (
               PARTITION BY coin_id
               ORDER BY timestamp DESC
           ) AS last_row
    FROM CRYPTO_PRICE_CHANGE
),

price_calc AS (
    SELECT
        f.coin_id,
        f.name,
        f.price AS start_price,
        l.price AS end_price,
        (l.price - f.price) AS price_change
    FROM ranked_data f
    JOIN ranked_data l
        ON f.coin_id = l.coin_id
    WHERE f.first_row = 1
      AND l.last_row = 1
)

SELECT
    name,
    price_change
FROM price_calc
ORDER BY price_change ASC
LIMIT 10;


-- =====================================================
-- TOP MARKET LEADERS
-- =====================================================
CREATE OR REPLACE VIEW top_market_coins AS
SELECT
    t.name,
    t.market_cap,
    t.rank,
    v.max_volume
FROM crypto_top_coins t
LEFT JOIN volume_metrics v
    ON t.coin_id = v.coin_id
ORDER BY t.market_cap DESC
LIMIT 10;