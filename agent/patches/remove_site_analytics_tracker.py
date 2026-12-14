from __future__ import annotations

import os
from glob import glob


def execute():
    """Remove the nightly site analytics cron job and the analytics.json files that it wrote."""
    from crontab import CronTab

    from agent.server import Server

    cron = CronTab(user=True)
    cron.remove_all(command="/agent/analytics.py")
    cron.write()

    benches_directory = Server().benches_directory
    for path in glob(os.path.join(benches_directory, "*", "sites", "*", "analytics.json")):
        os.remove(path)
