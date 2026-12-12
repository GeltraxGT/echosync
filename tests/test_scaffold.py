import unittest
import echosync
class TestScaffold(unittest.TestCase):
    def test_version(self):
        self.assertTrue(echosync.__version__)
if __name__=="__main__":
    unittest.main()
