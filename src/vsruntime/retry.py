from __future__ import annotations

import random
from dataclasses import dataclass


@dataclass(frozen=True)
class RetryPolicy:
    """How often and how fast to try again.

    max_attempts counts every try, the first included. None means no limit.
    """

    max_attempts: int | None = 5
    initial_delay: float = 0.5
    factor: float = 2.0
    max_delay: float = 30.0
    jitter: float = 0.1
    retry_on: tuple = (Exception,)

    def allows(self, failures: int, error: BaseException | None = None) -> bool:
        if error is not None and not isinstance(error, self.retry_on):
            return False
        return self.max_attempts is None or failures < self.max_attempts

    def delay(self, failures: int) -> float:
        base = min(self.max_delay, self.initial_delay * (self.factor ** max(0, failures - 1)))
        if self.jitter:
            base *= 1 + random.uniform(-self.jitter, self.jitter)
        return max(0.0, base)


NO_RETRY = RetryPolicy(max_attempts=1)
