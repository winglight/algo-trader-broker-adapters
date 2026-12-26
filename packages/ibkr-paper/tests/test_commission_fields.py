"""CommissionReport compatibility across IB client generations."""

from types import SimpleNamespace

from algo_trader_broker_adapter_ibkr_paper.client import _safe_get


def test_new_commission_field_precedes_deprecated_property_even_for_zero():
    class Report:
        commissionAndFees = 0.0

        @property
        def commission(self):
            raise AssertionError("unexpected deprecated property access")

    assert _safe_get(Report(), "commission") == 0.0
    assert _safe_get({"commissionAndFees": 1.75, "commission": 2}, "commission") == 1.75
    assert _safe_get(SimpleNamespace(commission=0.61), "commission") == 0.61
    assert _safe_get({"commission": 1}, "commission") == 1
