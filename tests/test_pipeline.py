import os, sys, unittest
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from pipeline import bronze, silver, gold

class TestPipeline(unittest.TestCase):
    def setUp(self):
        self.raw = bronze()
        self.clean, self.quarantine = silver(self.raw)
    def test_quarantine_catches_bad_rows(self):
        reasons = " ".join(q["quarantine_reason"] for q in self.quarantine)
        self.assertIn("duplicate", reasons)
        self.assertIn("missing customer_id", reasons)
        self.assertIn("invalid order_date", reasons)
    def test_gold_revenue(self):
        summary = gold(self.clean)
        total = round(sum(r["revenue"] for r in summary), 2)
        self.assertEqual(total, 189.43)  # completed, valid, de-duplicated only
if __name__ == "__main__":
    unittest.main()
