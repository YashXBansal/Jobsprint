from __future__ import annotations

import pytest

from app.services.discovery_schedule_policy import DiscoverySchedulePolicy


@pytest.fixture
def policy() -> DiscoverySchedulePolicy:
    return DiscoverySchedulePolicy(
        success_interval_seconds=600,
        provider_success_intervals={"greenhouse": 900},
        minimum_interval_seconds=60,
        maximum_interval_seconds=3600,
        retry_base_seconds=10,
        retry_max_seconds=35,
    )


def test_provider_success_interval_overrides_global(policy):
    assert policy.success_interval("GREENHOUSE") == 900
    assert policy.success_interval("lever") == 600


def test_failure_backoff_is_capped_and_counter_saturates(policy):
    assert policy.failure_outcome(0).failure_count == 1
    assert policy.failure_outcome(0).delay_seconds == 10
    assert policy.failure_outcome(1).delay_seconds == 20
    assert policy.failure_outcome(2).delay_seconds == 35
    assert policy.failure_outcome(2_147_483_647).failure_count == 2_147_483_647
    assert policy.failure_outcome(2_147_483_647).delay_seconds == 35


def test_valid_provider_delay_is_not_shortened_by_local_retry_max(policy):
    outcome = policy.failure_outcome(0, retry_after_seconds=120)
    assert outcome.delay_seconds == 120


@pytest.mark.parametrize(
    "values",
    [
        dict(success_interval_seconds=0),
        dict(success_interval_seconds=True),
        dict(minimum_interval_seconds=1200),
        dict(provider_success_intervals={"greenhouse": -1}),
        dict(retry_base_seconds=40),
        dict(retry_max_seconds=0),
    ],
)
def test_invalid_schedule_configuration_is_rejected(values):
    base = dict(
        success_interval_seconds=600,
        provider_success_intervals={},
        minimum_interval_seconds=60,
        maximum_interval_seconds=3600,
        retry_base_seconds=10,
        retry_max_seconds=35,
    )
    base.update(values)
    with pytest.raises(ValueError):
        DiscoverySchedulePolicy(**base)


@pytest.mark.parametrize("delay", [-1, float("inf"), float("nan"), 253_402_300_800])
def test_invalid_provider_retry_delay_is_rejected(policy, delay):
    with pytest.raises(ValueError):
        policy.failure_outcome(0, retry_after_seconds=delay)
