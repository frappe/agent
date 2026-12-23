from __future__ import annotations

import io
import os
import pickle
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from agent.base import LOG_BLOCK_BYTES, PUBLISH_INTERVAL_SECONDS, Base, Throttle
from agent.exceptions import AgentException


class FinishedProcess:
    def __init__(self, output: bytes):
        self.stdout = io.BytesIO(output)

    def poll(self):
        return 0


@patch("agent.base.time.monotonic", return_value=1000.0)
class TestParseOutput(unittest.TestCase):
    def setUp(self):
        self.base = Base()
        self.base.update_redis = MagicMock()

    def test_lines_within_two_seconds_are_published_once_plus_the_final_output(self, _):
        output = b"".join(f"line {i}\n".encode() for i in range(1000))

        self.base.parse_output(FinishedProcess(output))

        self.assertEqual(self.base.update_redis.call_count, 2)
        self.assertEqual(self.base.data["output"], "\n".join(f"line {i}" for i in range(1000)))

    def test_progress_bar_updates_within_two_seconds_are_published_once_plus_the_final_output(self, _):
        output = b"".join(f"\r{percent}%".encode() for percent in range(101)) + b"\n"

        self.base.parse_output(FinishedProcess(output))

        self.assertEqual(self.base.update_redis.call_count, 2)
        self.assertEqual(self.base.data["output"], "100%")

    def test_output_is_published_again_after_two_seconds(self, monotonic):
        monotonic.side_effect = [1000.0, 1000.0, 1001.0, 1002.0, 1002.0]

        self.base.parse_output(FinishedProcess(b"a\nb\nc\n"))

        # a (first), b skipped at +1s, c at +2s, then the final output
        self.assertEqual(self.base.update_redis.call_count, 3)


class TestExecuteKeepsPasswordsOutOfJobData(unittest.TestCase):
    def setUp(self):
        self.base = Base()
        self.base.update_redis = MagicMock()

    def test_env_reaches_the_subprocess_but_not_the_recorded_command(self):
        command = ["sh", "-c", 'test "$AGENT_TEST_SECRET" = fake-secret && echo ok']

        with patch("builtins.print"):
            data = self.base.execute(command, directory="/tmp", env={"AGENT_TEST_SECRET": "fake-secret"})

        self.assertEqual(data["output"], "ok")
        self.assertEqual(data["command"], command)

    def test_failed_command_records_masked_command_and_traceback(self):
        with patch("builtins.print"), self.assertRaises(AgentException) as raised:
            self.base.execute("false --admin-password fake-admin", directory="/tmp")

        data = raised.exception.data
        self.assertEqual(data["command"], "false --admin-password ********")
        self.assertIn("--admin-password ********", data["traceback"])
        self.assertNotIn("fake-admin", data["traceback"])

    def test_logged_line_has_masked_command(self):
        with patch("builtins.print") as printed:
            self.base.execute("true --admin-password fake-admin", directory="/tmp")

        self.assertNotIn("fake-admin", "".join(str(call) for call in printed.call_args_list))


class TestExecuteExitCode(unittest.TestCase):
    def test_command_that_closes_its_output_before_it_fails_is_a_failure(self):
        base = Base()
        base.update_redis = MagicMock()

        with patch("builtins.print"), self.assertRaises(AgentException) as raised:
            base.execute(["sh", "-c", "echo bad; exec >&- 2>&-; sleep 0.2; exit 3"], directory="/tmp")

        self.assertEqual(raised.exception.data["returncode"], 3)
        self.assertEqual(raised.exception.data["output"], "bad")


class TestThrottle(unittest.TestCase):
    def test_object_holding_a_throttle_can_be_pickled_for_rq(self):
        base = Base()
        base.publish_output = Throttle(base.publish_data, PUBLISH_INTERVAL_SECONDS)

        restored = pickle.loads(pickle.dumps(base))

        self.assertEqual(restored.publish_output.seconds, PUBLISH_INTERVAL_SECONDS)


class TestRetrieveLog(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.base = Base()
        self.base.logs_directory = self.directory.name

    def tearDown(self):
        self.directory.cleanup()

    def write(self, name: str, text: str):
        with open(os.path.join(self.directory.name, name), "w") as log:
            log.write(text)

    def test_without_lines_or_search_the_whole_log_is_sent(self):
        self.write("web.error.log", "one\ntwo\nthree\n")

        self.assertEqual(self.base.retrieve_log("web.error.log"), "one\ntwo\nthree\n")

    def test_lines_sends_only_the_last_lines(self):
        self.write("web.error.log", "".join(f"line {i}\n" for i in range(100)))

        self.assertEqual(self.base.retrieve_log("web.error.log", lines=3), "line 97\nline 98\nline 99\n")

    def test_the_last_lines_of_a_log_larger_than_a_block_are_whole(self):
        line = "x" * 99 + "\n"
        self.write("worker.error.log", line * (3 * LOG_BLOCK_BYTES // len(line)) + "the end\n")

        tail = self.base.retrieve_log("worker.error.log", lines=2)

        self.assertEqual(tail, line + "the end\n")

    def test_lines_beyond_the_log_send_all_of_it(self):
        self.write("web.error.log", "one\ntwo")

        self.assertEqual(self.base.retrieve_log("web.error.log", lines=50), "one\ntwo")

    def test_search_sends_the_last_matching_lines_with_case_ignored(self):
        self.write("worker.error.log", "ok\nTimeoutError: a\nok\ntimeouterror: b\nTIMEOUTERROR: c\n")

        found = self.base.retrieve_log("worker.error.log", lines=2, search="TimeoutError")

        self.assertEqual(found, "timeouterror: b\nTIMEOUTERROR: c\n")

    def test_a_name_that_isnt_a_listed_log_is_not_read(self):
        self.write("web.error.log", "one\n")

        self.assertEqual(self.base.retrieve_log("../web.error.log", lines=5), "")
