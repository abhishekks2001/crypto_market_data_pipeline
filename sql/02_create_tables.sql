CREATE OR REPLACE TABLE daily_trend (
    avg_price FLOAT,
    processed_time TIMESTAMP,
    date DATE
);

CREATE OR REPLACE TABLE volume_metrics (
    coin_id STRING,
    processed_time TIMESTAMP,
    max_volume INT
);

CREATE OR REPLACE TABLE crypto_price_change (
    date DATE,
    coin_id STRING,
    symbol STRING,
    name STRING,
    price FLOAT,
    market_cap FLOAT,
    rank INT,
    prev_price FLOAT,
    price_change FLOAT,
    volume_category STRING,
    timestamp TIMESTAMP
);

CREATE OR REPLACE TABLE crypto_top_coins (
    coin_id STRING,
    symbol STRING,
    name STRING,
    price FLOAT,
    market_cap FLOAT,
    volume FLOAT,
    rank INT,
    timestamp TIMESTAMP,
    price_category STRING,
    processed_time TIMESTAMP
);