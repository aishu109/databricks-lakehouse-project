import tempfile
import unittest
from pathlib import Path
from decimal import Decimal
from pipeline import session,process,ROOT

class LakehouseTests(unittest.TestCase):
    def test_incremental_and_rerun(self):
        spark=session()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                process(spark,ROOT/'data/batch_1.csv',tmp)
                process(spark,ROOT/'data/batch_2.csv',tmp)
                process(spark,ROOT/'data/batch_2.csv',tmp)
                def read(name):
                    return spark.read.format('delta').load(str(Path(tmp)/name))
                self.assertEqual(read('bronze').count(),8)
                self.assertEqual(read('silver').count(),4)
                self.assertEqual(read('silver').filter("order_id='O1'").first().seq,3)
                self.assertEqual(read('silver').filter("order_id='O2'").first().status,'cancelled')
                self.assertEqual(read('rejected').count(),1)
                self.assertEqual({str(r.day):r.revenue for r in read('gold').collect()},{'2026-01-01':Decimal('120.00'),'2026-01-02':Decimal('140.00')})
        finally:
            spark.stop()
