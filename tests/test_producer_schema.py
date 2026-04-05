def test_crypto_message_schema():
    sample = {
        "coin_id": "bitcoin",
        "symbol": "BTC",
        "name": "Bitcoin",
        "price": 65000.50,
        "market_cap": 1200000000,
        "volume": 900000000,
        "rank": 1,
        "timestamp": "2026-03-31T10:00:00"
    }

    required_keys = {
        "coin_id", "symbol", "name", "price",
        "market_cap", "volume", "rank", "timestamp"
    }

    assert required_keys.issubset(sample.keys())
    assert isinstance(sample["price"], float)
    assert sample["rank"] > 0