"""Clears the aggregator's process-level tally state before every test."""
import pytest


@pytest.fixture(autouse=True)
def _clear_tally_state():
    import aggregator_app as agg

    sent = getattr(agg, "_TALLY_SENT", None)
    if sent is not None:
        sent.clear()
    left_out = getattr(agg, "_TALLY_COUNTS_LEFT_OUT", None)
    if left_out is not None:
        left_out["counts"] = 0
    yield
