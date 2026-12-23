from __future__ import annotations

import unittest

from jinja2 import Environment, PackageLoader


class TestProxyListenBacklog(unittest.TestCase):
    def test_backlog_is_set_on_one_listen_line_only(self):
        # nginx accepts socket options once per address:port. A second one fails `nginx -t`.
        template = Environment(loader=PackageLoader("agent", "templates")).get_template(
            "proxy/nginx.conf.jinja2"
        )
        hosts = {
            "*.example.com": {"*.example.com": "*.example.com"},
            "a.example.com": {"a.example.com": "a.example.com"},
            "b.example.org": {"b.example.org": "b.example.org"},
        }
        config = template.render(
            hosts=hosts,
            upstreams={},
            domain="example.com",
            wildcards=["example.com"],
            nginx_directory="/home/frappe/agent/nginx",
            error_pages_directory="/home/frappe/agent/repo/agent/pages",
            dhparam_file="/home/frappe/agent/nginx/dhparam.pem",
        )
        listen_lines = [line.strip() for line in config.splitlines() if line.strip().startswith("listen 443")]

        self.assertEqual(len(listen_lines), len(hosts))
        self.assertEqual(sum("backlog=4096" in line for line in listen_lines), 1)

    def test_keepalive_requests_does_not_cut_http2_connections(self):
        # nginx 1.19.7+ counts HTTP/2 streams against keepalive_requests. 10 sent GOAWAY after 10 streams.
        template = Environment(loader=PackageLoader("agent", "templates")).get_template(
            "nginx/nginx.conf.jinja2"
        )
        config = template.render(conf_directory="/home/frappe/benches/*/nginx.conf")

        self.assertIn("keepalive_requests 1000;", config)
