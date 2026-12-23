from __future__ import annotations

import os


def execute():
    """Regenerate nginx.conf and the proxy config, then reload nginx.

    nginx.conf gets `keepalive_requests 1000`: nginx 1.19.7 and later count HTTP/2
    requests against this limit, and the old value of 10 sent GOAWAY after 10 streams.
    The proxy config gets `backlog=4096` on its first 443 listen line.
    """
    from agent.proxy import Proxy
    from agent.server import Server

    server = Server()
    server._generate_nginx_config()

    if os.path.exists(os.path.join(server.nginx_directory, "proxy.conf")):
        Proxy()._generate_proxy_config()

    server._reload_nginx()
