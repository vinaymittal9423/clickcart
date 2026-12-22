from pipeline import generate, rules

PRODUCTS = {p["product_id"] for p in generate.products()}


def test_same_day_gives_same_data():
    assert generate.orders(100, "2026-12-01", bad_rate=0.2) == generate.orders(100, "2026-12-01", bad_rate=0.2)


def test_clean_data_passes_whole():
    clean, rejected = rules.split(generate.orders(500, "2026-12-01"), PRODUCTS)
    assert len(clean) == 500 and not rejected


def test_every_kind_of_fault_is_caught_and_nothing_is_lost():
    rows = generate.orders(3000, "2026-12-01", bad_rate=0.3)
    clean, rejected = rules.split(rows, PRODUCTS)
    assert len(clean) + len(rejected) == 3000
    assert {r["reject_reason"] for r in rejected} == {
        "missing order id", "duplicate order id", "quantity not positive",
        "price not positive", "unreadable timestamp", "unknown product"}
    assert len({r["order_id"] for r in clean}) == len(clean)


def test_good_copy_after_a_bad_one_is_kept():
    good = generate.orders(1, "2026-12-01")[0]
    clean, rejected = rules.split([{**good, "quantity": 0}, good, good], PRODUCTS)
    assert len(clean) == 1
    assert [r["reject_reason"] for r in rejected] == ["quantity not positive", "duplicate order id"]
