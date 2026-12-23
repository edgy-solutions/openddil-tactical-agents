"""The conftest fixture clears the tally state between tests, in file order.

This file has no fixture of its own and does not import the tally message.
"""
import aggregator_app as agg


def test_the_set_of_tallies_sent_is_empty_at_the_start_of_every_test():
    assert not agg._TALLY_SENT
    agg._TALLY_SENT.add(("R-left-behind", "fleet"))


def test_the_set_is_empty_again_in_the_next_test():
    assert not agg._TALLY_SENT
