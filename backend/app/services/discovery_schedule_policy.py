"""Validated, independently testable recurring discovery schedule policy."""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Mapping, Optional

from app.core.config import settings


_MAX_DATETIME_DELTA_SECONDS = 253_402_300_799
_MAX_FAILURE_COUNT = 2_147_483_647


@dataclass(frozen=True)
class ScheduleOutcome:
    failure_count: int
    delay_seconds: int


@dataclass(frozen=True)
class DiscoverySchedulePolicy:
    success_interval_seconds: int
    provider_success_intervals: Mapping[str, int]
    minimum_interval_seconds: int
    maximum_interval_seconds: int
    retry_base_seconds: int
    retry_max_seconds: int

    def __post_init__(self) -> None:
        values = (
            self.success_interval_seconds,
            self.minimum_interval_seconds,
            self.maximum_interval_seconds,
            self.retry_base_seconds,
            self.retry_max_seconds,
        )
        if any(type(value) is not int or value <= 0 for value in values):
            raise ValueError("Schedule intervals and retry delays must be positive integers.")
        if self.maximum_interval_seconds < self.minimum_interval_seconds:
            raise ValueError("Maximum poll interval must not be less than the minimum.")
        if not (
            self.minimum_interval_seconds
            <= self.success_interval_seconds
            <= self.maximum_interval_seconds
        ):
            raise ValueError("Global success interval must be within configured bounds.")
        if self.retry_max_seconds < self.retry_base_seconds:
            raise ValueError("Retry maximum must not be less than retry base.")
        if any(value > _MAX_DATETIME_DELTA_SECONDS for value in values):
            raise ValueError("Schedule durations exceed supported timestamp range.")
        normalized: dict[str, int] = {}
        for provider, interval in self.provider_success_intervals.items():
            if not isinstance(provider, str) or not provider.strip():
                raise ValueError("Provider interval keys must be non-empty strings.")
            if type(interval) is not int or not (
                self.minimum_interval_seconds
                <= interval
                <= self.maximum_interval_seconds
            ):
                raise ValueError("Provider success intervals must be integers within bounds.")
            normalized[provider.strip().lower()] = interval
        object.__setattr__(self, "provider_success_intervals", normalized)

    @classmethod
    def from_settings(cls) -> "DiscoverySchedulePolicy":
        configured = (
            settings.DISCOVERY_SUCCESS_POLL_INTERVAL_SECONDS,
            settings.DISCOVERY_MIN_POLL_INTERVAL_SECONDS,
            settings.DISCOVERY_MAX_POLL_INTERVAL_SECONDS,
            settings.DISCOVERY_RETRY_BASE_SECONDS,
            settings.DISCOVERY_RETRY_MAX_SECONDS,
        )
        if any(value is None for value in configured):
            if settings.APP_ENV.strip().lower() == "production":
                raise ValueError(
                    "Production discovery scheduling requires explicit global, "
                    "minimum, maximum, and retry interval settings."
                )
            return cls(
                success_interval_seconds=86_400,
                provider_success_intervals={},
                minimum_interval_seconds=60,
                maximum_interval_seconds=2_592_000,
                retry_base_seconds=60,
                retry_max_seconds=3_600,
            )
        return cls(
            success_interval_seconds=settings.DISCOVERY_SUCCESS_POLL_INTERVAL_SECONDS,
            provider_success_intervals=(
                settings.DISCOVERY_PROVIDER_SUCCESS_POLL_INTERVAL_SECONDS
            ),
            minimum_interval_seconds=settings.DISCOVERY_MIN_POLL_INTERVAL_SECONDS,
            maximum_interval_seconds=settings.DISCOVERY_MAX_POLL_INTERVAL_SECONDS,
            retry_base_seconds=settings.DISCOVERY_RETRY_BASE_SECONDS,
            retry_max_seconds=settings.DISCOVERY_RETRY_MAX_SECONDS,
        )

    def success_interval(self, provider: str) -> int:
        return self.provider_success_intervals.get(
            provider.strip().lower(),
            self.success_interval_seconds,
        )

    def failure_outcome(
        self,
        current_failure_count: int,
        *,
        retry_after_seconds: Optional[float] = None,
    ) -> ScheduleOutcome:
        if type(current_failure_count) is not int or current_failure_count < 0:
            raise ValueError("schedule failure count must be a non-negative integer.")
        next_count = min(current_failure_count + 1, _MAX_FAILURE_COUNT)
        exponent = min(
            next_count - 1,
            max(0, (self.retry_max_seconds // self.retry_base_seconds).bit_length()),
        )
        delay = min(self.retry_max_seconds, self.retry_base_seconds << exponent)
        if retry_after_seconds is not None:
            if (
                isinstance(retry_after_seconds, bool)
                or not isinstance(retry_after_seconds, (int, float))
                or not math.isfinite(retry_after_seconds)
                or retry_after_seconds < 0
                or retry_after_seconds > _MAX_DATETIME_DELTA_SECONDS
            ):
                raise ValueError("Retry-After delay is invalid or unrepresentable.")
            delay = max(delay, math.ceil(retry_after_seconds))
        return ScheduleOutcome(failure_count=next_count, delay_seconds=delay)


__all__ = ["DiscoverySchedulePolicy", "ScheduleOutcome"]
