from __future__ import annotations

import subprocess
import unittest
from unittest.mock import patch

from agent.utils import get_supervisor_processes_status

# supervisorctl exits with 3 when any process in the list isn't running
STATUS = b"""agent:redis          RUNNING   pid 1, uptime 1 day, 0:00:00
agent:web            RUNNING   pid 2, uptime 1 day, 0:00:00
agent:worker-0       STOPPED   Dec 26 02:46 AM
agent:worker-1       RUNNING   pid 3, uptime 1 day, 0:00:00
filebeat             FATAL     Exited too quickly
"""


class TestSupervisorStatus(unittest.TestCase):
    def test_lists_all_processes_when_one_is_stopped(self):
        with patch("agent.utils.subprocess.run", return_value=subprocess.CompletedProcess("", 3, STATUS)):
            self.assertEqual(
                get_supervisor_processes_status(),
                {"redis": "RUNNING", "web": "RUNNING", "worker": {"0": "STOPPED", "1": "RUNNING"}},
            )


if __name__ == "__main__":
    unittest.main()
