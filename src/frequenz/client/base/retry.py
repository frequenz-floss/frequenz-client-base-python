# License: MIT
# Copyright © 2022 Frequenz Energy-as-a-Service GmbH

"""Implementations for retry strategies."""

import math
import random
from abc import ABC, abstractmethod
from collections.abc import Iterator
from copy import deepcopy
from sys import float_info
from typing import Self

from typing_extensions import override

DEFAULT_RETRY_INTERVAL = 3.0
"""Default retry interval, in seconds."""

DEFAULT_RETRY_JITTER = 1.0
"""Default retry jitter, in seconds."""


def _is_finite_nonnegative(value: float) -> bool:
    """Return whether `value` is a finite, nonnegative float."""
    return 0.0 <= value <= float_info.max


class Strategy(ABC):
    """Interface for implementing retry strategies."""

    _limit: int | None
    _count: int

    @abstractmethod
    def next_interval(self) -> float | None:
        """Return the time to wait before the next retry.

        Returns `None` if the retry limit has been reached, and no more retries
        are possible.

        Returns:
            Time until next retry when below retry limit, and None otherwise.
        """

    def get_progress(self) -> str:
        """Return a string denoting the retry progress.

        Returns:
            String denoting retry progress in the form "(count/limit)"
        """
        if self._limit is None:
            return f"({self._count}/∞)"

        return f"({self._count}/{self._limit})"

    def reset(self) -> None:
        """Reset the retry counter.

        Call this when retrying worked, so the next failure starts again with the
        initial interval and the full retry limit.
        """
        self._count = 0

    def copy(self) -> Self:
        """Create a new instance of `self`.

        Returns:
            A deepcopy of `self`.
        """
        ret = deepcopy(self)
        ret.reset()
        return ret

    def __iter__(self) -> Iterator[float]:
        """Return an iterator over the retry intervals.

        Yields:
            Next retry interval in seconds.
        """
        while True:
            interval = self.next_interval()
            if interval is None:
                break
            yield interval


class LinearBackoff(Strategy):
    """Provides methods for calculating the interval between retries."""

    def __init__(
        self,
        *,
        interval: float = DEFAULT_RETRY_INTERVAL,
        jitter: float = DEFAULT_RETRY_JITTER,
        limit: int | None = None,
    ) -> None:
        """Create a `LinearBackoff` instance.

        Args:
            interval: time to wait for before the next retry, in seconds.
                Must be finite and nonnegative.
            jitter: a jitter to add to the retry interval.
                Must be finite and nonnegative.
            limit: max number of retries before giving up.  `None` means no
                limit, and `0` means no retry.

        Raises:
            ValueError: If `interval` or `jitter` is invalid.
        """
        for name, value in (("interval", interval), ("jitter", jitter)):
            if not _is_finite_nonnegative(value):
                raise ValueError(
                    f"{name} must be finite and nonnegative, got {value!r}"
                )
        self._interval = interval
        self._jitter = jitter
        self._limit = limit

        self._count = 0

    @override
    def next_interval(self) -> float | None:
        """Return the time to wait before the next retry.

        Returns `None` if the retry limit has been reached, and no more retries
        are possible.

        Returns:
            Time until next retry when below retry limit, and None otherwise.
        """
        if self._limit is not None and self._count >= self._limit:
            return None
        self._count += 1
        return self._interval + random.uniform(0.0, self._jitter)


class ExponentialBackoff(Strategy):
    """Provides methods for calculating the exponential interval between retries."""

    DEFAULT_INTERVAL = DEFAULT_RETRY_INTERVAL
    """Default retry interval, in seconds."""

    DEFAULT_MAX_INTERVAL = 60.0
    """Default maximum retry interval, in seconds."""

    DEFAULT_MULTIPLIER = 2.0
    """Default multiplier for exponential increment."""

    def __init__(  # pylint: disable=too-many-arguments
        self,
        *,
        initial_interval: float = DEFAULT_INTERVAL,
        max_interval: float = DEFAULT_MAX_INTERVAL,
        multiplier: float = DEFAULT_MULTIPLIER,
        jitter: float = DEFAULT_RETRY_JITTER,
        limit: int | None = None,
    ) -> None:
        """Create a `ExponentialBackoff` instance.

        Args:
            initial_interval: Base wait before the first retry, in seconds.
                Must be finite and nonnegative.
            max_interval: Maximum wait, including jitter, in seconds.
                Must be nonnegative and fit in a finite float.
                [`math.inf`][] is also accepted and means no maximum.
            multiplier: Factor applied for each retry after the first.
                Must be finite and nonnegative.
            jitter: Maximum jitter to add to the base interval, in seconds.
                Must be finite and nonnegative.
            limit: Maximum number of retries as an integer, or `None` for
                unlimited retries. A value of `0` or less disables retries.

        Raises:
            ValueError: If any timing argument is invalid.
        """
        for name, value in (
            ("initial_interval", initial_interval),
            ("multiplier", multiplier),
            ("jitter", jitter),
        ):
            if not _is_finite_nonnegative(value):
                raise ValueError(
                    f"{name} must be finite and nonnegative, got {value!r}"
                )
        if not (_is_finite_nonnegative(max_interval) or max_interval == math.inf):
            raise ValueError(
                "max_interval must be nonnegative and fit in a finite float, "
                f"or be math.inf, got {max_interval!r}"
            )

        self._initial = float(initial_interval)
        self._max = float(max_interval)
        self._multiplier = float(multiplier)
        self._jitter = float(jitter)
        self._limit = limit

        self._count = 0
        self._capped_from: int | None = None

    @override
    def next_interval(self) -> float | None:
        """Return the time to wait before the next retry.

        Returns `None` if the retry limit has been reached, and no more retries
        are possible.

        Returns:
            Time until next retry when below retry limit, and None otherwise.
        """
        if self._limit is not None and self._count >= self._limit:
            return None
        self._count += 1
        if self._capped_from is not None and self._count >= self._capped_from:
            exp_backoff_interval = self._max
        elif self._initial == 0.0:
            exp_backoff_interval = 0.0
        else:
            exponent = self._count - 1
            try:
                exp_backoff_interval = self._initial * self._multiplier**exponent
            except OverflowError:
                if self._multiplier <= 1.0:
                    # The exponent itself is too large to convert to float.
                    exp_backoff_interval = (
                        self._initial if self._multiplier == 1.0 else 0.0
                    )
                else:
                    # The power can overflow even when the scaled interval fits.
                    try:
                        log_interval = math.log2(self._initial) + exponent * math.log2(
                            self._multiplier
                        )
                        exp_backoff_interval = math.exp2(log_interval)
                    except OverflowError:
                        exp_backoff_interval = math.inf

            # With a growing interval and nonnegative jitter, all later retries
            # will hit the cap once the base interval reaches it.
            if self._multiplier > 1.0 and exp_backoff_interval >= self._max:
                self._capped_from = self._count
        return min(exp_backoff_interval + random.uniform(0.0, self._jitter), self._max)
