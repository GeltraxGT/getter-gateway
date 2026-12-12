import unittest

from getter.breaker import CircuitBreaker


class FakeClock:
    def __init__(self, start=1000.0):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class TestCircuitBreaker(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.breaker = CircuitBreaker(failure_threshold=5, cooldown_s=10,
                                      clock=self.clock)

    def open_breaker(self):
        for _ in range(5):
            self.breaker.record_failure()

    def test_starts_closed_and_allows(self):
        self.assertEqual(self.breaker.state, "closed")
        self.assertTrue(self.breaker.allow())

    def test_opens_after_threshold_consecutive_failures(self):
        for _ in range(4):
            self.breaker.record_failure()
            self.assertEqual(self.breaker.state, "closed")
            self.assertTrue(self.breaker.allow())
        self.breaker.record_failure()
        self.assertEqual(self.breaker.state, "open")
        self.assertFalse(self.breaker.allow())

    def test_success_resets_consecutive_count(self):
        for _ in range(4):
            self.breaker.record_failure()
        self.breaker.record_success()
        self.assertEqual(self.breaker.consecutive_failures, 0)
        for _ in range(4):
            self.breaker.record_failure()
        self.assertEqual(self.breaker.state, "closed")

    def test_open_until_cooldown_then_half_open(self):
        self.open_breaker()
        self.clock.advance(9.999)
        self.assertEqual(self.breaker.state, "open")
        self.assertFalse(self.breaker.allow())
        self.clock.advance(0.001)
        self.assertEqual(self.breaker.state, "half_open")

    def test_half_open_single_probe(self):
        self.open_breaker()
        self.clock.advance(10)
        self.assertTrue(self.breaker.allow())   # the probe
        self.assertFalse(self.breaker.allow())  # concurrent callers refused
        self.assertFalse(self.breaker.allow())

    def test_probe_success_closes(self):
        self.open_breaker()
        self.clock.advance(10)
        self.assertTrue(self.breaker.allow())
        self.breaker.record_success()
        self.assertEqual(self.breaker.state, "closed")
        self.assertEqual(self.breaker.consecutive_failures, 0)
        self.assertTrue(self.breaker.allow())

    def test_probe_failure_reopens_for_another_cooldown(self):
        self.open_breaker()
        self.clock.advance(10)
        self.assertTrue(self.breaker.allow())
        self.breaker.record_failure()
        self.assertEqual(self.breaker.state, "open")
        self.assertFalse(self.breaker.allow())
        self.clock.advance(9.999)
        self.assertEqual(self.breaker.state, "open")
        self.clock.advance(0.001)
        self.assertEqual(self.breaker.state, "half_open")
        self.assertTrue(self.breaker.allow())

    def test_failure_while_open_does_not_extend_cooldown(self):
        self.open_breaker()
        self.clock.advance(6)
        self.breaker.record_failure()  # straggler
        self.clock.advance(4)
        self.assertEqual(self.breaker.state, "half_open")

    def test_custom_threshold_and_cooldown(self):
        breaker = CircuitBreaker(failure_threshold=2, cooldown_s=3,
                                 clock=self.clock)
        breaker.record_failure()
        self.assertEqual(breaker.state, "closed")
        breaker.record_failure()
        self.assertEqual(breaker.state, "open")
        self.clock.advance(3)
        self.assertEqual(breaker.state, "half_open")

    def test_reset(self):
        self.open_breaker()
        self.breaker.reset()
        self.assertEqual(self.breaker.state, "closed")
        self.assertEqual(self.breaker.consecutive_failures, 0)
        self.assertTrue(self.breaker.allow())

    def test_invalid_config_rejected(self):
        with self.assertRaises(ValueError):
            CircuitBreaker(failure_threshold=0)
        with self.assertRaises(ValueError):
            CircuitBreaker(cooldown_s=-1)


if __name__ == "__main__":
    unittest.main()
