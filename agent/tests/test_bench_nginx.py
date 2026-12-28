from __future__ import annotations

import re
import unittest
from types import SimpleNamespace

from jinja2 import Environment, PackageLoader


class TestBenchNginx(unittest.TestCase):
    def test_assets_location_matches_only_the_assets_directory(self):
        template = Environment(loader=PackageLoader("agent", "templates")).get_template(
            "bench/nginx.conf.jinja2"
        )
        for standalone in (False, True):
            with self.subTest(standalone=standalone):
                config = template.render(
                    bench_name="bench-1",
                    bench_name_slug="bench_1",
                    sites=[SimpleNamespace(name="site.test", host="site.test")],
                    domains={},
                    sites_directory="/home/frappe/benches/bench-1/sites",
                    standalone=standalone,
                    code_server={},
                )
                self.assertEqual(re.findall(r"location (/assets\S*) \{", config), ["/assets/"])
