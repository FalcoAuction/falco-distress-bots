"""_same_property.property_key: the cases of the site's own test
(falco-site tests/same-property.test.cjs), so the two stay one rule."""
import unittest

from src.bots._same_property import home, property_key, same_home


def key(address, county="shelby"):
    return property_key(address, county)


class PropertyKeyTests(unittest.TestCase):
    def test_the_same_house_written_differently_matches(self):
        for a, b in [("4 Oak Street, Memphis, TN 38104", "4 OAK ST"), ("12 N. Main Street", "12 North Main St, Memphis"),
                     ("9 Park Ave Apt 3", "9 Park Avenue, Unit 3, Memphis"), ("9 Park Ave #3", "9 Park Ave Apt 3"),
                     ("77 Elm Cove Memphis TN", "77 Elm Cv"), ("5 Court Street", "5 Court St"),
                     ("4 Oak St 38104", "4 Oak Street, Memphis"), ("1200 Old Highway 70 S, Nashville", "1200 Old Hwy 70 South"),
                     ("1234 5th Ave A", "1234 5th Avenue Unit A, Nashville")]:
            self.assertIsNotNone(key(a), a)
            self.assertEqual(key(a), key(b), f"{a} / {b}")
        self.assertEqual(key("4 Oak St", "Shelby County"), key("4 Oak St", "shelby"))

    def test_different_houses_never_match(self):
        for a, b in [("4 Oak St", "4 Oak Dr"), ("4 Oak St", "14 Oak St"), ("12 N Main St", "12 S Main St"),
                     ("9 Park Ave Apt 3", "9 Park Ave Apt 4"), ("9 Park Ave Apt 3", "9 Park Ave"), ("4 Main St E", "4 Main St W"),
                     ("4 Oak Hill", "4 Oak"), ("1234 5th Ave A", "1234 5th Ave B"), ("1200 Old Hwy 70 N", "1200 Old Hwy 70 S"),
                     ("1200 Old Hwy 70", "1200 Old Hwy 96"), ("1234 5th Ave A, Nashville", "1234 5th Ave"),
                     ("6 Avenue A", "6 Avenue B")]:
            self.assertNotEqual(key(a), key(b), f"{a} / {b}")
        self.assertNotEqual(key("4 Oak St", "shelby"), key("4 Oak St", "davidson"))

    def test_an_address_without_a_real_house_number_has_no_key(self):
        for a in (None, "", "   ", "0 Knight Drive", "Oak Street", "Map 12 Parcel 4", "4", 4):
            self.assertIsNone(key(a), str(a))

    def test_the_key_itself(self):
        # Exact strings, as the site produces them.
        self.assertEqual(key("4 Oak Street, Memphis, TN 38104"), "4 oak st||shelby")
        self.assertEqual(key("9 Park Avenue, Unit 3, Memphis"), "9 park ave|3|shelby")
        self.assertEqual(key("9 Park Ave Apt 3"), "9 park ave|3|shelby")
        self.assertEqual(key("1200 Old Highway 70 S, Nashville", "Davidson County"), "1200 old hwy 70 s||davidson")
        self.assertEqual(key("1234 5th Ave A"), "1234 5th ave|a|shelby")
        self.assertEqual(key("4 Oak St", None), "4 oak st||")

    def test_same_home_is_number_and_unit_and_needs_both_addresses(self):
        self.assertEqual(home("4 oak st|2|shelby"), "4|2")
        for a, b in [("4 Oak St", "4 Oak"), ("4 Oak St", "4 Oak Street North"), ("4 Oak St", "4 Elm Rd"), ("4 Oak St Apt 2", "4 Oak, Unit 2")]:
            self.assertTrue(same_home(key(a), key(b)), f"{a} / {b}")
        for a, b in [("1234 5th Ave A", "1234 5th Ave B"), ("4 Oak St", "6 Oak St"), ("4 Oak St Apt 1", "4 Oak St Apt 2"),
                     ("4 Oak St", "4 Oak St Unit B"), ("4 Oak St", "4A Oak St"), ("4 Oak St", None), (None, None),
                     ("4 Oak St", "Lot 9 Oak Subdivision")]:
            self.assertFalse(same_home(key(a), key(b)), f"{a} / {b}")


if __name__ == "__main__":
    unittest.main()
