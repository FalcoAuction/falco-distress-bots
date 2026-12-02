import unittest

from src.bots._co_access import colorado_robots_policy


class ColoradoRobotsTests(unittest.TestCase):
    def test_internal_dollars_remain_restricted_literal_paths(self):
        text = "User-agent: *\n\nDisallow: /$guid$/Charges-and-Bonds\nDisallow: /Training"
        self.assertEqual(colorado_robots_policy(text, "https://example.gov/Your-County/Privacy-Policy", "FALCO"), 0)
        for path in ("/$guid$/Charges-and-Bonds", "/%24guid%24/Charges-and-Bonds", "/Training/test"):
            with self.subTest(path=path), self.assertRaises(RuntimeError):
                colorado_robots_policy(text, "https://example.gov" + path, "FALCO")

    def test_wildcards_anchors_and_longest_allow(self):
        text = "User-agent: *\nDisallow: /*.pdf$\nAllow: /public/*.pdf$\nDisallow: /public/private.pdf$"
        self.assertEqual(colorado_robots_policy(text, "https://x/public/report.pdf", "FALCO"), 0)
        self.assertEqual(colorado_robots_policy(text, "https://x/report.pdf?download=1", "FALCO"), 0)
        for path in ("/report.pdf", "/public/private.pdf"):
            with self.subTest(path=path), self.assertRaises(RuntimeError):
                colorado_robots_policy(text, "https://x" + path, "FALCO")

    def test_tied_allow_case_sensitive_and_encoded_unreserved(self):
        text = "User-agent: *\nDisallow: /private\nAllow: /private/open\nDisallow: /private/open"
        self.assertEqual(colorado_robots_policy(text, "https://x/private/open", "FALCO"), 0)
        self.assertEqual(colorado_robots_policy(text, "https://x/Private", "FALCO"), 0)
        with self.assertRaises(RuntimeError):
            colorado_robots_policy(text, "https://x/%70rivate", "FALCO")

    def test_groups_combined_despite_blank_lines_and_named_agents(self):
        text = "User-agent: *\n\nDisallow: /admin\n\nCrawl-delay: 10\nUser-agent: FALCO\n\nDisallow: /search\nUser-agent: FALCO\nDisallow: /calendar\nCrawl-delay: 20"
        self.assertEqual(colorado_robots_policy(text, "https://x/privacy", "FALCO/1.0"), 20)
        for path in ("/search", "/calendar"):
            with self.subTest(path=path), self.assertRaises(RuntimeError):
                colorado_robots_policy(text, "https://x" + path, "FALCO/1.0")
        with self.assertRaises(RuntimeError):
            colorado_robots_policy(text, "https://x/admin", "OtherBot")

    def test_percent_encoded_wildcard_and_dollar_are_literal(self):
        text = "User-agent: *\nDisallow: /file-%2A.pdf\nDisallow: /money-%24"
        for path in ("/file-*.pdf", "/money-$", "/money-%24"):
            with self.subTest(path=path), self.assertRaises(RuntimeError):
                colorado_robots_policy(text, "https://x" + path, "FALCO")
        self.assertEqual(colorado_robots_policy(text, "https://x/file-ANY.pdf", "FALCO"), 0)

    def test_jefferson_policies_allowed_and_delay_retained(self):
        text = "User-agent: Baiduspider\nDisallow: /\nUser-agent: *\nDisallow: /Search\nCrawl-delay: 10\nUser-agent: GPTBot\nUser-agent: OAI-SearchBot\nDisallow: /Search\nDisallow: /FAQ.aspx"
        url = "https://www.jeffco.us/2845/Privacy-and-Site-Disclaimer"
        for agent in ("FALCO/1.0", "GPTBot", "OAI-SearchBot"):
            with self.subTest(agent=agent):
                self.assertEqual(colorado_robots_policy(text, url, agent), 10)
        with self.assertRaises(RuntimeError):
            colorado_robots_policy(text, url, "Baiduspider")

    def test_html_or_unrecognized_delay_blocks(self):
        for text in ("<html>error</html>", "User-agent: *\nCrawl-delay: unknown"):
            with self.subTest(text=text), self.assertRaises(RuntimeError):
                colorado_robots_policy(text, "https://x/privacy", "FALCO")


if __name__ == "__main__":
    unittest.main()
