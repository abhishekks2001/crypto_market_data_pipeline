-- Row count validation
SELECT COUNT(*) AS total_rows
FROM CRYPTO_TOP_COINS;

-- Null validation
SELECT COUNT(*) AS null_coin_ids
FROM CRYPTO_TOP_COINS
WHERE coin_id IS NULL;

-- Duplicate validation
SELECT coin_id, COUNT(*)
FROM CRYPTO_TOP_COINS
GROUP BY coin_id
HAVING COUNT(*) > 1;

-- Freshness validation
SELECT MAX(timestamp) AS latest_timestamp
FROM CRYPTO_TOP_COINS;
