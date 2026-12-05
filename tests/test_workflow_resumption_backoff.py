"""Tests for the workflow-resumption idle backoff computation."""


def test_workflow_resumption_backoff_default_ceiling_base_one():
    from edda.app import _workflow_resumption_backoff

    assert _workflow_resumption_backoff(1, None, 5) == 32
    assert _workflow_resumption_backoff(1, 0, 5) == 32
    assert _workflow_resumption_backoff(1, -2, 5) == 32


def test_workflow_resumption_backoff_default_ceiling_base_three():
    from edda.app import _workflow_resumption_backoff

    assert _workflow_resumption_backoff(3, None, 5) == 60


def test_workflow_resumption_backoff_custom_ceiling():
    from edda.app import _workflow_resumption_backoff

    assert _workflow_resumption_backoff(1, 10, 1) == 2
    assert _workflow_resumption_backoff(1, 10, 2) == 4
    assert _workflow_resumption_backoff(1, 10, 3) == 8
    assert _workflow_resumption_backoff(1, 10, 4) == 10
    assert _workflow_resumption_backoff(1, 10, 5) == 10


def test_workflow_resumption_backoff_ceiling_below_base_means_base():
    from edda.app import _workflow_resumption_backoff

    assert _workflow_resumption_backoff(2, 1, 5) == 2


def test_workflow_resumption_backoff_zero_empty_polls_is_base():
    from edda.app import _workflow_resumption_backoff

    assert _workflow_resumption_backoff(3, 10, 0) == 3
    assert _workflow_resumption_backoff(3, None, 0) == 3


def test_workflow_resumption_backoff_custom_ceiling_above_the_default():
    from edda.app import _workflow_resumption_backoff

    assert _workflow_resumption_backoff(1, 120, 6) == 64
    assert _workflow_resumption_backoff(1, 120, 7) == 120
    assert _workflow_resumption_backoff(1, 120, 10_000) == 120
    assert _workflow_resumption_backoff(1, None, 10_000) == 32
