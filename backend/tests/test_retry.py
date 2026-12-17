import pytest

from orderpipe.retry import PermanentError, Route, TransientError, backoff_ms, route_failure


def test_transient_errors_retry_until_the_last_attempt():
    assert route_failure(TransientError(), attempt=1, max_attempts=4) is Route.RETRY
    assert route_failure(TransientError(), attempt=3, max_attempts=4) is Route.RETRY
    assert route_failure(TransientError(), attempt=4, max_attempts=4) is Route.DLQ


def test_permanent_errors_skip_retries():
    assert route_failure(PermanentError(), attempt=1, max_attempts=4) is Route.DLQ


def test_unknown_errors_are_retried_not_dropped():
    assert route_failure(KeyError("bug"), attempt=1, max_attempts=4) is Route.RETRY


def test_backoff_is_exponential_and_capped():
    assert [backoff_ms(n, 1000, 5000) for n in range(1, 6)] == [1000, 2000, 4000, 5000, 5000]
    with pytest.raises(ValueError):
        backoff_ms(0, 1000, 5000)


def test_a_dlq_replay_gets_a_fresh_budget():
    # Died at attempt 4 and replayed: attempts 5-7 retry, and the 4th one in the new budget goes to the DLQ.
    assert route_failure(TransientError(), attempt=5, max_attempts=4, first_attempt=5) is Route.RETRY
    assert route_failure(TransientError(), attempt=7, max_attempts=4, first_attempt=5) is Route.RETRY
    assert route_failure(TransientError(), attempt=8, max_attempts=4, first_attempt=5) is Route.DLQ


def test_backoff_restarts_after_a_replay():
    from orderpipe.config import Settings
    from orderpipe.worker import retry_delay_s

    s = Settings(retry_base_ms=2000, retry_cap_ms=30000)
    assert retry_delay_s(attempt=1, first_attempt=1, s=s) == 2.0
    # Replayed after 4 attempts: attempt 5 is the first of the new budget -> base delay, not 30s.
    assert retry_delay_s(attempt=5, first_attempt=5, s=s) == 2.0
    assert retry_delay_s(attempt=6, first_attempt=5, s=s) == 4.0
