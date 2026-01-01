import unittest

import roster_release


class PackageSmokeTest(unittest.TestCase):
    def test_package_imports(self):
        self.assertEqual(roster_release.__name__, "roster_release")
