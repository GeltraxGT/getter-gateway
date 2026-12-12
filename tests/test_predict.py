import unittest

from getter.predict import MarkovPredictor


class TestMarkovPredictor(unittest.TestCase):
    def test_no_observations_no_prediction(self):
        predictor = MarkovPredictor()
        self.assertIsNone(predictor.predict("/a"))
        self.assertIsNone(predictor.predict())
        self.assertFalse(predictor.should_prefetch("/a"))

    def test_single_observation_no_transition(self):
        predictor = MarkovPredictor()
        predictor.observe("/a")
        self.assertIsNone(predictor.predict("/a"))

    def test_deterministic_transition_probability_one(self):
        predictor = MarkovPredictor()
        for path in ("/home", "/product", "/home", "/product", "/home"):
            predictor.observe(path)
        self.assertEqual(predictor.predict("/home"), ("/product", 1.0))
        self.assertTrue(predictor.should_prefetch("/home"))

    def test_probability_is_empirical_share(self):
        predictor = MarkovPredictor()
        # /a -> /b three times, /a -> /c once.
        for path in ("/a", "/b", "/a", "/b", "/a", "/b", "/a", "/c"):
            predictor.observe(path)
        next_path, probability = predictor.predict("/a")
        self.assertEqual(next_path, "/b")
        self.assertAlmostEqual(probability, 0.75)
        self.assertAlmostEqual(predictor.probabilities("/a")["/c"], 0.25)

    def test_threshold_inclusive_at_half(self):
        predictor = MarkovPredictor()
        # /a -> /b once, /a -> /c once: top probability exactly 0.5.
        for path in ("/a", "/b", "/a", "/c"):
            predictor.observe(path)
        _, probability = predictor.predict("/a")
        self.assertEqual(probability, 0.5)
        self.assertTrue(predictor.should_prefetch("/a"))  # contract: >= 0.5
        self.assertFalse(predictor.should_prefetch("/a", threshold=0.51))

    def test_below_threshold_no_prefetch(self):
        predictor = MarkovPredictor()
        for path in ("/a", "/b", "/a", "/c", "/a", "/d"):
            predictor.observe(path)
        _, probability = predictor.predict("/a")
        self.assertAlmostEqual(probability, 1 / 3)
        self.assertFalse(predictor.should_prefetch("/a"))

    def test_predict_defaults_to_last_observed(self):
        predictor = MarkovPredictor()
        for path in ("/a", "/b", "/a"):
            predictor.observe(path)
        self.assertEqual(predictor.last_path, "/a")
        self.assertEqual(predictor.predict(), ("/b", 1.0))
        self.assertTrue(predictor.should_prefetch())

    def test_ties_break_deterministically(self):
        predictor = MarkovPredictor()
        for path in ("/a", "/z", "/a", "/m"):
            predictor.observe(path)
        self.assertEqual(predictor.predict("/a")[0], "/m")

    def test_unknown_path(self):
        predictor = MarkovPredictor()
        predictor.observe("/a")
        predictor.observe("/b")
        self.assertIsNone(predictor.predict("/never-seen"))
        self.assertEqual(predictor.probabilities("/never-seen"), {})

    def test_reset(self):
        predictor = MarkovPredictor()
        predictor.observe("/a")
        predictor.observe("/b")
        predictor.reset()
        self.assertIsNone(predictor.predict("/a"))
        self.assertIsNone(predictor.last_path)
        self.assertEqual(predictor.observations, 0)


if __name__ == "__main__":
    unittest.main()
