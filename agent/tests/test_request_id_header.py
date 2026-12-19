from __future__ import annotations

import re
import unittest
from types import SimpleNamespace

from jinja2 import Environment, PackageLoader

CLEAR_REQUEST_ID = 'proxy_set_header X-Frappe-Request-Id "";'


def render(template_name: str, **context) -> str:
    template = Environment(loader=PackageLoader("agent", "templates")).get_template(template_name)
    return template.render(**context)


def location_blocks(config: str) -> list[str]:
    """Return the body of every `location` and named `location @x` block, without nested blocks."""
    blocks = []
    for match in re.finditer(r"location\s+[^{]*\{", config):
        depth, start = 1, match.end()
        for index in range(start, len(config)):
            if config[index] == "{":
                depth += 1
            elif config[index] == "}":
                depth -= 1
                if depth == 0:
                    blocks.append(config[start:index])
                    break
    return blocks


class TestRequestIdHeader(unittest.TestCase):
    """Frappe sets its own request ID, so a client-sent X-Frappe-Request-Id is not passed on.

    nginx inherits proxy_set_header only into a location that sets none, so every location that
    proxies to Frappe must clear the header itself.
    """

    def assert_clears_header(self, config: str, upstream: str):
        proxy_pass = re.compile(rf"proxy_pass\s+{re.escape(upstream)};")
        blocks = [block for block in location_blocks(config) if proxy_pass.search(block)]
        self.assertTrue(blocks, f"no location proxies to {upstream}")
        for block in blocks:
            self.assertIn(CLEAR_REQUEST_ID, block)

    def test_proxy_clears_request_id_header(self):
        config = render(
            "proxy/nginx.conf.jinja2",
            hosts={"a.example.com": {}, "b.example.com": {"codeserver": True}},
            upstreams={},
            domain="example.com",
            wildcards=["example.com"],
            nginx_directory="/home/frappe/agent/nginx",
            error_pages_directory="/home/frappe/agent/repo/agent/pages",
            dhparam_file="/home/frappe/agent/nginx/dhparam.pem",
        )
        self.assert_clears_header(config, "$upstream_server_hash")

    def test_bench_clears_request_id_header(self):
        for standalone in (False, True):
            with self.subTest(standalone=standalone):
                config = render(
                    "bench/nginx.conf.jinja2",
                    bench_name="bench-0001-000001-f1-test",
                    bench_name_slug="bench_0001_000001_f1_test",
                    domain="example.com",
                    sites=[SimpleNamespace(name="site.test", host="site.test")],
                    domains={},
                    http_timeout=120,
                    web_port=8000,
                    socketio_port=9000,
                    sites_directory="/home/frappe/benches/bench/sites",
                    standalone=standalone,
                    error_pages_directory="/home/frappe/agent/repo/agent/pages",
                    nginx_directory="/home/frappe/agent/nginx",
                    tls_protocols=None,
                    dhparam_file="/home/frappe/agent/nginx/dhparam.pem",
                    code_server={},
                    cors_origins=[],
                )
                self.assert_clears_header(config, "http://bench-0001-000001-f1-test-web-server")
