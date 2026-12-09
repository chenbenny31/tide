"""Tests for analysis/predict.py and the prediction column of analysis/summarize.py.

Run:  python3 -m unittest discover -s analysis -p 'test_*.py'
"""
import json
import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import summarize  # noqa: E402


def run_predict(out, seeds=3):
    subprocess.run([sys.executable, os.path.join(HERE, "predict.py"), "--seeds", str(seeds), "--out", out],
                   check=True, capture_output=True)
    with open(out) as f:
        return json.load(f)["predictions"]


class PredictTest(unittest.TestCase):
    def test_deterministic_and_covers_run_matrix(self):
        with tempfile.TemporaryDirectory() as d:
            a = run_predict(os.path.join(d, "a.json"))
            b = run_predict(os.path.join(d, "b.json"))
        self.assertEqual(a, b)
        matches = [p["match"] for p in a]
        for rate in ("0.0625", "0.125", "0.25", "0.5", "1"):
            self.assertIn({"experiment": "pilot", "policy": "random", "replicas": "2", "rate_name": rate}, matches)
        for policy in ("random", "least_inflight"):
            self.assertIn({"experiment": "e1", "policy": policy, "replicas": "2"}, matches)
            self.assertIn({"experiment": "e3", "policy": policy, "fault": "agent"}, matches)
        for n in ("2", "4"):
            for rate in ("2x", "8x"):
                self.assertIn({"experiment": "e2", "replicas": n, "rate_name": rate}, matches)

    def test_ranges_are_ordered(self):
        with tempfile.TemporaryDirectory() as d:
            preds = run_predict(os.path.join(d, "p.json"))
        for p in preds:
            for v in p["values"].values():
                if isinstance(v, dict):
                    self.assertLessEqual(v["min"], v["median"])
                    self.assertLessEqual(v["median"], v["max"])


class FormatPredictionTest(unittest.TestCase):
    pred = {"values": {"rejection_rate": {"median": 16.3, "min": 11.7, "max": 18.3},
                       "new_leader_s": "1-2.5"}}

    def test_in_range(self):
        # rejection_rate is a fraction in runs, a percentage in predictions
        rs = [{"rejection_rate": 0.151}, {"rejection_rate": 0.154}]
        cell = summarize.format_prediction(self.pred, rs)
        self.assertIn("rejection_rate 16.3 [11.7, 18.3] in range", cell)
        self.assertIn("new_leader_s=1-2.5", cell)

    def test_outside(self):
        cell = summarize.format_prediction(self.pred, [{"rejection_rate": 0.449}])
        self.assertIn("rejection_rate 16.3 [11.7, 18.3] outside", cell)

    def test_no_prediction(self):
        self.assertEqual(summarize.format_prediction(None, [{"rejection_rate": 0.1}]), "")


if __name__ == "__main__":
    unittest.main()
