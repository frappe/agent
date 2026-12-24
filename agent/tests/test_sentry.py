from __future__ import annotations

import os
import unittest
from unittest.mock import Mock, patch

from agent.job import setup_sentry


@patch("sentry_sdk.init")
class TestSetupSentry(unittest.TestCase):
    """Local variables can hold passwords and keys, so no event may have them"""

    def setup_sentry(self, environment_dsn: str, client_dsn: str | None):
        environment = patch.dict(os.environ, {"SENTRY_DSN": environment_dsn})
        with environment, patch("sentry_sdk.get_client", return_value=Mock(dsn=client_dsn)):
            setup_sentry()

    def test_web_process_gets_the_dsn_from_its_environment(self, init):
        self.setup_sentry("https://key@web.test/1", None)
        init.assert_called_once_with(dsn="https://key@web.test/1", include_local_variables=False)

    def test_worker_replaces_the_client_of_rq(self, init):
        self.setup_sentry("", "https://key@worker.test/1")
        init.assert_called_once_with(dsn="https://key@worker.test/1", include_local_variables=False)

    def test_does_nothing_without_a_dsn(self, init):
        self.setup_sentry("", None)
        init.assert_not_called()
