from __future__ import annotations

import os

from filelock import FileLock


def execute():
    """Regenerate the nginx config of every bench from the template, then reload nginx.

    An agent update regenerates only the server's own nginx configs. A bench gets
    `location /assets/` here, or else at its next site operation.
    """
    from agent.server import Server

    server = Server()
    # Proxy and database servers have no benches directory.
    if not os.path.exists(server.benches_directory):
        return

    for bench in server.benches.values():
        with FileLock(os.path.join(bench.directory, "nginx.config.lock")):
            bench.generate_nginx_config(ignore_missing_site_configs=True)

    server._reload_nginx()
