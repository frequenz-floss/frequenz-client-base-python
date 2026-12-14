# License: MIT
# Copyright © 2022 Frequenz Energy-as-a-Service GmbH

"""Tests for retry strategies."""

# pylint: disable=chained-comparison

import math

import pytest
from pytest_mock import MockerFixture

from frequenz.client.base import retry


def _param_id(value: object) -> str | None:
    """Return a short test ID for a value too large for a float."""
    if isinstance(value, int) and value > 10**300:
        return "huge_int"
    return None


class TestLinearBackoff:
    """Tests for the linear backoff retry strategy."""

    @pytest.mark.parametrize(
        "value", [-1.0, math.nan, math.inf, -math.inf, 10**400], ids=_param_id
    )
    @pytest.mark.parametrize("parameter", ["interval", "jitter"])
    def test_rejects_invalid_timing_parameters(
        self, parameter: str, value: float
    ) -> None:
        """Reject timing parameters outside the finite, nonnegative range."""
        with pytest.raises(ValueError, match=parameter):
            retry.LinearBackoff(
                interval=value if parameter == "interval" else 3.0,
                jitter=value if parameter == "jitter" else 1.0,
            )

    def test_accepts_zero_timing_parameters(self) -> None:
        """Allow zero as the interval and jitter."""
        strategy = retry.LinearBackoff(interval=0.0, jitter=0.0)
        assert strategy.next_interval() == 0.0

    def test_no_limit(self) -> None:
        """Test base case."""
        interval = 3
        jitter = 0
        limit = None
        strategy = retry.LinearBackoff(interval=interval, jitter=jitter, limit=limit)

        for _ in range(10):
            assert strategy.next_interval() == interval

    def test_iter(self) -> None:
        """Test iterator."""
        assert list(retry.LinearBackoff(interval=1, jitter=0, limit=3)) == [1, 1, 1]

    def test_with_limit(self) -> None:
        """Test limit works."""
        interval = 3
        jitter = 0
        limit = 5
        strategy: retry.Strategy = retry.LinearBackoff(
            interval=interval, jitter=jitter, limit=limit
        )

        for _ in range(limit):
            assert strategy.next_interval() == interval
        assert strategy.next_interval() is None

        strategy.reset()
        for _ in range(limit - 1):
            assert strategy.next_interval() == interval
        strategy.reset()
        for _ in range(limit):
            assert strategy.next_interval() == interval
        assert strategy.next_interval() is None

    def test_with_jitter_no_limit(self) -> None:
        """Test with jitter but no limit."""
        interval = 3
        jitter = 1
        limit = None
        strategy: retry.Strategy = retry.LinearBackoff(
            interval=interval, jitter=jitter, limit=limit
        )

        prev = 0.0
        for _ in range(5):
            next_val = strategy.next_interval()
            assert next_val is not None
            assert next_val > interval and next_val < (interval + jitter)
            assert next_val != prev
            prev = next_val

    def test_with_jitter_with_limit(self) -> None:
        """Test with jitter and limit."""
        interval = 3
        jitter = 1
        limit = 2
        strategy: retry.Strategy = retry.LinearBackoff(
            interval=interval, jitter=jitter, limit=limit
        )

        prev = 0.0
        for _ in range(2):
            next_val = strategy.next_interval()
            assert next_val is not None
            assert next_val > interval and next_val < (interval + jitter)
            assert next_val != prev
            prev = next_val
        assert strategy.next_interval() is None

        strategy.reset()
        next_val = strategy.next_interval()
        assert next_val is not None
        assert next_val > interval and next_val < (interval + jitter)
        assert next_val != prev

    def test_deep_copy(self) -> None:
        """Test if deep copies are really deep copies."""
        strategy = retry.LinearBackoff(interval=1.0, jitter=0.0, limit=2)

        copy1 = strategy.copy()
        assert copy1.next_interval() == 1.0
        assert copy1.next_interval() == 1.0
        assert copy1.next_interval() is None

        copy2 = copy1.copy()
        assert copy1.next_interval() is None
        assert copy2.next_interval() == 1.0
        assert copy2.next_interval() == 1.0
        assert copy2.next_interval() is None


class TestExponentialBackoff:
    """Tests for the exponential backoff retry strategy."""

    @pytest.mark.parametrize(
        "parameter, value",
        [
            (parameter, value)
            for parameter in (
                "initial_interval",
                "max_interval",
                "multiplier",
                "jitter",
            )
            for value in (-1.0, math.nan, math.inf, -math.inf, 10**400)
            if not (parameter == "max_interval" and value == math.inf)
        ],
        ids=_param_id,
    )
    def test_rejects_invalid_timing_parameters(
        self, parameter: str, value: float
    ) -> None:
        """Reject timing parameters outside their valid range."""
        with pytest.raises(ValueError, match=parameter):
            retry.ExponentialBackoff(
                initial_interval=value if parameter == "initial_interval" else 3.0,
                max_interval=value if parameter == "max_interval" else 60.0,
                multiplier=value if parameter == "multiplier" else 2.0,
                jitter=value if parameter == "jitter" else 1.0,
            )

    def test_accepts_zero_timing_parameters(self) -> None:
        """Allow zero as an interval, multiplier, and jitter."""
        strategy = retry.ExponentialBackoff(
            initial_interval=0.0, max_interval=0.0, multiplier=0.0, jitter=0.0
        )
        assert strategy.next_interval() == 0.0

    def test_infinite_max_interval_means_no_cap(self) -> None:
        """Grow without a cap until the interval overflows to infinity."""
        strategy = retry.ExponentialBackoff(max_interval=math.inf, jitter=0.0)

        intervals = [strategy.next_interval() for _ in range(1_100)]
        assert intervals[:4] == [3.0, 6.0, 12.0, 24.0]
        assert intervals[1_022] == 3.0 * 2.0**1_022
        assert intervals[1_023:] == [math.inf] * 77

    def test_no_limit(self) -> None:
        """Test base case."""
        strategy = retry.ExponentialBackoff(
            initial_interval=3, max_interval=30, multiplier=2, jitter=0.0
        )

        assert strategy.next_interval() == 3.0
        assert strategy.next_interval() == 6.0
        assert strategy.next_interval() == 12.0
        assert strategy.next_interval() == 24.0
        assert strategy.next_interval() == 30.0
        assert strategy.next_interval() == 30.0

    def test_stays_capped_without_overflow(self) -> None:
        """Keep retrying at the cap after the multiplier power would overflow."""
        strategy = retry.ExponentialBackoff(jitter=0.0)
        assert [strategy.next_interval() for _ in range(5)] == [3, 6, 12, 24, 48]

        for _ in range(1_025):
            assert strategy.next_interval() == 60.0
        assert strategy.get_progress() == "(1030/∞)"

        assert strategy.copy().next_interval() == 3.0
        strategy.reset()
        assert strategy.next_interval() == 3.0

    def test_zero_initial_interval_keeps_retrying(self, mocker: MockerFixture) -> None:
        """Use only jitter when the initial interval is zero."""
        mocker.patch("random.uniform", return_value=0.5)
        strategy = retry.ExponentialBackoff(initial_interval=0.0)

        for _ in range(1_025):
            assert strategy.next_interval() == 0.5

    def test_large_multiplier_reaches_cap_after_power_overflows(self) -> None:
        """Apply the cap when the power overflows before reaching it."""
        strategy = retry.ExponentialBackoff(
            initial_interval=1e-200, multiplier=1e200, max_interval=60.0, jitter=0.0
        )

        assert [strategy.next_interval() for _ in range(4)] == [1e-200, 1.0, 60.0, 60.0]

    def test_power_overflow_can_still_leave_interval_below_cap(self) -> None:
        """Return the scaled interval if it is below the cap."""
        strategy = retry.ExponentialBackoff(
            initial_interval=1e-300, multiplier=1e160, max_interval=1e30, jitter=0.0
        )

        assert strategy.next_interval() == 1e-300
        assert strategy.next_interval() == pytest.approx(1e-140, abs=0.0)
        assert strategy.next_interval() == pytest.approx(1e20)
        assert strategy.next_interval() == 1e30

    def test_scaled_interval_can_overflow_before_reaching_cap(self) -> None:
        """Apply the cap even if the scaled interval cannot fit in a float."""
        strategy = retry.ExponentialBackoff(
            initial_interval=1.0, multiplier=1e200, max_interval=1e300, jitter=0.0
        )

        assert [strategy.next_interval() for _ in range(4)] == [
            1.0,
            1e200,
            1e300,
            1e300,
        ]

    def test_decreasing_interval_can_drop_below_cap(self) -> None:
        """Keep calculating intervals for a multiplier smaller than one."""
        strategy = retry.ExponentialBackoff(
            initial_interval=8, max_interval=3, multiplier=0.5, jitter=0
        )
        assert [strategy.next_interval() for _ in range(3)] == [3, 3, 2]

    def test_with_limit(self) -> None:
        """Test limit works."""
        strategy = retry.ExponentialBackoff(initial_interval=3, jitter=0.0, limit=3)

        assert strategy.next_interval() == 3.0
        assert strategy.next_interval() == 6.0
        assert strategy.next_interval() == 12.0
        assert strategy.next_interval() is None

    def test_deep_copy(self) -> None:
        """Test if deep copies are really deep copies."""
        strategy = retry.ExponentialBackoff(
            initial_interval=3.0, max_interval=30.0, multiplier=2, jitter=0.0, limit=2
        )

        copy1 = strategy.copy()
        assert copy1.next_interval() == 3.0
        assert copy1.next_interval() == 6.0
        assert copy1.next_interval() is None

        copy2 = copy1.copy()
        assert copy1.next_interval() is None
        assert copy2.next_interval() == 3.0
        assert copy2.next_interval() == 6.0
        assert copy2.next_interval() is None

    def test_with_jitter_no_limit(self) -> None:
        """Test with jitter but no limit."""
        initial_interval = 3
        max_interval = 100
        jitter = 1
        multiplier = 2
        limit = None
        strategy: retry.Strategy = retry.ExponentialBackoff(
            initial_interval=initial_interval,
            max_interval=max_interval,
            multiplier=multiplier,
            jitter=jitter,
            limit=limit,
        )

        prev = 0.0
        for count in range(5):
            next_val = strategy.next_interval()
            exp_backoff_interval = initial_interval * multiplier**count
            assert next_val is not None
            assert initial_interval <= next_val <= max_interval
            assert next_val >= min(exp_backoff_interval, max_interval)
            assert next_val <= min(exp_backoff_interval + jitter, max_interval)
            assert next_val != prev
            prev = next_val

    def test_with_jitter_with_limit(self) -> None:
        """Test with jitter and limit."""
        initial_interval = 3
        max_interval = 100
        jitter = 1
        multiplier = 2
        limit = 2
        strategy: retry.Strategy = retry.ExponentialBackoff(
            initial_interval=initial_interval,
            max_interval=max_interval,
            multiplier=multiplier,
            jitter=jitter,
            limit=limit,
        )

        prev = 0.0
        for count in range(2):
            next_val = strategy.next_interval()
            exp_backoff_interval = initial_interval * multiplier**count
            assert next_val is not None
            assert initial_interval <= next_val <= max_interval
            assert next_val >= min(exp_backoff_interval, max_interval)
            assert next_val <= min(exp_backoff_interval + jitter, max_interval)
            assert next_val != prev
            prev = next_val
        assert strategy.next_interval() is None

        strategy.reset()
        next_val = strategy.next_interval()
        count = 0
        exp_backoff_interval = initial_interval * multiplier**count
        assert next_val is not None
        assert initial_interval <= next_val <= max_interval
        assert next_val >= min(exp_backoff_interval, max_interval)
        assert next_val <= min(exp_backoff_interval + jitter, max_interval)
        assert next_val != prev
