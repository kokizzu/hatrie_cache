import unittest

from rpd167_profile import fixed_passes, parse, stable


SAMPLE = """RPD167-sites {"writer@65536":262144,"file@16":16}
RPD167-sites {"file@16":16}
RPD167-sites {}
RPD149-heap capture=262160 ingest=16 released=0 buffers=262144,0,0
--- PASS: TestPebbleSpoolHeap (0.1s)
"""


class Controls(unittest.TestCase):
    def test_fixed_controls(self):
        name = "runtime.concatstring3:70>os.CreateTemp:48>spool:289@96"
        phase = {name: 384}
        base = (phase, phase, {})
        self.assertTrue(fixed_passes([base] * 16, base))
        for bad in ((phase, phase, {"other@16": 16}),
                    (phase, {name: 288}, {}),
                    (phase, {name.replace("@96", "@80"): 384}, {})):
            self.assertFalse(fixed_passes([bad] * 16, bad))
        shifted = (dict(phase, extra=16), phase, {})
        self.assertFalse(fixed_passes([shifted] * 16, base))
        self.assertFalse(fixed_passes([base] * 15, base))

    def test_exact(self):
        self.assertTrue(stable([parse(SAMPLE)] * 16))
        self.assertFalse(stable([parse(SAMPLE)] * 15))

    def test_site_drift_even_with_equal_totals(self):
        for other in (SAMPLE.replace("file", "other"),
                      SAMPLE.replace("262160", "262176").replace("16}", "32}", 1)):
            self.assertFalse(stable([parse(SAMPLE)] * 15 + [parse(other)]))

    def test_incomplete_or_inconsistent(self):
        for bad in (SAMPLE.replace("RPD167-sites {}", ""),
                    SAMPLE.replace("262160", "262176"),
                    SAMPLE.replace("PASS", "SKIP"),
                    SAMPLE.replace("262144,0,0", "262144,0,65536")):
            with self.assertRaises(ValueError):
                parse(bad)
