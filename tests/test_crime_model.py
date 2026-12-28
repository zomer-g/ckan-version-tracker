from app.services.crime import model


def test_small_counts_are_not_shown_and_zero_is():
    assert model.shown_count(4) == {"count": None, "label": "פחות מ-5", "small": True}
    assert model.shown_count(0)["count"] == 0
    assert model.shown_count(1234)["label"] == "1,234"
    assert model.shown_count(None)["label"] == "הוסתר במקור"


def test_no_rate_that_gives_a_small_count_away():
    assert model.rate_per_1000(3, 5000) is None
    assert model.rate_per_1000(50, 999) is None
    assert model.rate_per_1000(50, 5000) == 10.0
    assert model.rate_per_1000(0, 5000) == 0.0


def test_sensitive_groups_never_reach_a_statistical_area():
    assert not any(model.allowed(g, "stat_area") for g in model.SENSITIVE_GROUPS)
    assert model.allowed("עבירות מין", "settlement")
    assert model.allowed("", "stat_area")
