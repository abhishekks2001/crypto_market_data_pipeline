def get_price_category(price):
    if price > 1000:
        return "HIGH"
    elif price > 100:
        return "MEDIUM"
    return "LOW"


def test_price_category_logic():
    assert get_price_category(65000) == "HIGH"
    assert get_price_category(500) == "MEDIUM"
    assert get_price_category(0.2) == "LOW"