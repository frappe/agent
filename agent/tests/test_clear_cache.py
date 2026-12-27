from __future__ import annotations

import unittest
from unittest.mock import Mock, patch

from agent.site import Site


class TestClearCacheSessions(unittest.TestCase):
    def setUp(self):
        self.site = Site.__new__(Site)
        self.site.name, self.site.database = "site.test", "_db1"
        self.site.bench = Mock(config={"redis_cache": "redis://localhost:13000"})
        self.site.bench.docker_execute.return_value = {"output": "1\n0\n0\n"}

    def clear_cache(self, *args) -> list[str]:
        """Run the step without its decorator, and return the commands that ran"""
        Site.clear_cache.__wrapped__(self.site, *args)
        return [call.args[0] for call in self.site.bench.docker_execute.call_args_list]

    def test_sessions_stay_unless_asked(self):
        self.assertEqual(self.clear_cache(), ["bench --site site.test clear-cache"])

    def test_sessions_are_deleted_after_the_cache_is_cleared(self):
        clear_cache, clear_sessions = self.clear_cache(True)

        self.assertEqual(clear_cache, "bench --site site.test clear-cache")
        self.assertTrue(clear_sessions.endswith("DEL '_db1|session'"), clear_sessions)

    def test_uses_the_password_of_the_cache(self):
        self.site.bench.config = {"redis_cache": "redis://:pass@localhost:13000"}

        self.assertIn(" -a pass ", self.clear_cache(True)[1])

    def test_fails_when_redis_refuses(self):
        # redis-cli exits with 0 here
        self.site.bench.docker_execute.return_value = {"output": "NOAUTH Authentication required.\n"}

        with self.assertRaisesRegex(Exception, "Could not clear the sessions"):
            self.clear_cache(True)


class TestClearCacheRoute(unittest.TestCase):
    def setUp(self):
        from agent.web import application

        self.client = application.test_client()
        # debug skips the access token check; it is a property, so patch.object cannot restore it
        debug = application.debug
        application.debug = True
        self.addCleanup(setattr, application, "debug", debug)
        server = patch("agent.web.Server").start()
        self.addCleanup(patch.stopall)
        self.site = server.return_value.benches.__getitem__.return_value.sites.__getitem__.return_value
        self.site.clear_cache_job.return_value = 7

    def test_clears_sessions_only_when_the_request_asks(self):
        for body, clear_sessions in (
            ({}, False),
            ({"json": {}}, False),
            ({"json": {"clear_sessions": True}}, True),
        ):
            with self.subTest(body=body):
                response = self.client.delete("/benches/bench-1/sites/site.test/cache", **body)

                self.assertEqual(response.get_json(), {"job": 7})
                self.site.clear_cache_job.assert_called_with(clear_sessions)


if __name__ == "__main__":
    unittest.main()
