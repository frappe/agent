from __future__ import annotations

import os

from filelock import FileLock


def execute():
    """Regenerate every nginx config from the templates, then reload nginx.

    Every bench is regenerated, not only the standalone ones: each one needs
    `proxy_http_version 1.0` to gunicorn. The configs get http2 where nginx is
    1.31.9 or later.
    """
    from agent.proxy import Proxy
    from agent.server import Server

    server = Server()
    server._generate_agent_nginx_config()

    if os.path.exists(os.path.join(server.nginx_directory, "proxy.conf")):
        Proxy()._generate_proxy_config()

    # Proxy and database servers have no benches directory.
    benches = server.benches.values() if os.path.exists(server.benches_directory) else []
    for bench in benches:
        with FileLock(os.path.join(bench.directory, "nginx.config.lock")):
            bench.generate_nginx_config(ignore_missing_site_configs=True)

    server._reload_nginx()
