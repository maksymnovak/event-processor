"""Currency conversion tests."""

from __future__ import annotations

from decimal import Decimal

import pytest

from app import rates
from app.rates import (
    RateUnavailable,
    UnsupportedCurrency,
    convert_to_usd,
    get_rate,
    supported_currencies,
)


@pytest.fixture(autouse=True)
def _reset_cache():
    """Each test starts with an empty rate cache."""
    rates._clear_cache_for_tests()
    yield
    rates._clear_cache_for_tests()


class TestConvertToUsd:
    def test_usd_is_identity(self):
        amount_usd, rate = convert_to_usd(Decimal("100.00"), "USD")
        assert amount_usd == Decimal("100.0000")
        assert rate == Decimal("1.00000000")

    def test_eur_to_usd(self):
        # 100 EUR * 1.10 = 110 USD
        amount_usd, rate = convert_to_usd(Decimal("100.00"), "EUR")
        assert amount_usd == Decimal("110.0000")
        assert rate == Decimal("1.10000000")

    def test_jpy_small_rate(self):
        # Small rates exercise the 4-dp rounding.
        amount_usd, rate = convert_to_usd(Decimal("10000"), "JPY")
        # 10000 * 0.0067 = 67.0000
        assert amount_usd == Decimal("67.0000")
        assert rate == Decimal("0.00670000")

    def test_rounding_is_banker(self):
        # 1.00005 * 1 USD rounds to 1.0000 (not 1.0001) under ROUND_HALF_EVEN.
        amount_usd, _ = convert_to_usd(Decimal("1.00005"), "USD")
        assert amount_usd == Decimal("1.0000")

    def test_lowercase_currency_is_accepted(self):
        # get_rate uppercases internally, so we accept both forms.
        amount_usd, _ = convert_to_usd(Decimal("10"), "eur")
        assert amount_usd == Decimal("11.0000")

    def test_unsupported_currency_raises(self):
        with pytest.raises(UnsupportedCurrency):
            convert_to_usd(Decimal("10"), "XYZ")

    @pytest.mark.parametrize("bad", [Decimal("0"), Decimal("-1"), Decimal("-0.0001")])
    def test_non_positive_amount_rejected(self, bad):
        with pytest.raises(ValueError):
            convert_to_usd(bad, "USD")


class TestRateCache:
    def test_second_call_is_cache_hit(self, monkeypatch):
        # Toggle failure rate to 1.0 *after* the first successful lookup.
        # If the cache works, the second call should still succeed because
        # it never touches the "upstream" code path.
        first = get_rate("EUR")
        assert first == Decimal("1.10000000")

        from app.config import get_settings

        settings = get_settings()
        original = settings.rate_failure_rate
        object.__setattr__(settings, "rate_failure_rate", 1.0)
        try:
            second = get_rate("EUR")
        finally:
            object.__setattr__(settings, "rate_failure_rate", original)
        assert second == first


class TestFailureInjection:
    def test_failure_rate_one_raises(self, monkeypatch):
        from app.config import get_settings

        settings = get_settings()
        original = settings.rate_failure_rate
        object.__setattr__(settings, "rate_failure_rate", 1.0)
        try:
            # Use a currency that isn't cached yet.
            with pytest.raises(RateUnavailable):
                get_rate("GBP")
        finally:
            object.__setattr__(settings, "rate_failure_rate", original)


class TestSupportedSet:
    def test_usd_always_supported(self):
        assert "USD" in supported_currencies()

    def test_set_is_nonempty_and_upper(self):
        codes = supported_currencies()
        assert len(codes) >= 3
        assert all(c == c.upper() and len(c) == 3 for c in codes)
