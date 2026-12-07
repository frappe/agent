from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from agent.bench import Bench
from agent.code_reader import APPS_DIRECTORY, MAX_OUTPUT_CHARS, CodeReadError, build_command
from agent.server import Server

BENCH_NAME = "bench-0001-000001-f1"


class TestBuildCommand(unittest.TestCase):
    def test_reads_become_argument_lists_without_a_shell(self):
        cat, _ = build_command("cat", ["frappe/frappe/app.py"])
        self.assertEqual(cat, ["cat", "--", "frappe/frappe/app.py"])
        head, _ = build_command("head", ["-n", "40", "frappe/hooks.py"])
        self.assertEqual(head, ["head", "-n", "40", "--", "frappe/hooks.py"])
        self.assertEqual(build_command("ls", ["-la"]), (["ls", "-la", "--", "."], ["."]))

    def test_recursive_reads_skip_git_metadata_and_secrets(self):
        grep, _ = build_command("grep", ["-rn", "-e", "def get_site", "frappe"])
        self.assertIn("--exclude-dir=.git", grep)
        self.assertIn("--exclude=.env*", grep)
        find, _ = build_command("find", ["frappe", "-name", "*.json", "-type", "f"])
        self.assertEqual(find[-3:], ["-not", "-path", "*/.git/*"])

    def test_tools_and_options_that_can_write_or_run_are_refused(self):
        for tool, args in (
            ("sed", ["-i", "s/a/b/", "x"]),
            ("awk", ['{ system("rm x") }']),
            ("find", ["frappe", "-exec", "rm", "{}", ";"]),
            ("find", ["frappe", "-delete"]),
            ("find", ["frappe", "-fprint", "/tmp/x"]),
            ("tail", ["-f", "frappe/x.log"]),
            ("grep", ["-r", "pattern-without-e"]),
            ("grep", ["-e=x", "frappe"]),
            ("ls", ["--color=always"]),
        ):
            with self.subTest(tool=tool, args=args), self.assertRaises(CodeReadError):
                build_command(tool, args)

    def test_paths_stay_inside_apps_and_away_from_secrets(self):
        for path in (
            "/etc/passwd",
            "~/.ssh/id_rsa",
            "../sites/common_site_config.json",
            "frappe/../../sites",
            "frappe/.git/config",
            "myapp/.env",
            "myapp/certs/server.key",
        ):
            with self.subTest(path=path), self.assertRaises(CodeReadError):
                build_command("cat", [path])

    def test_arguments_are_limited(self):
        with self.assertRaises(CodeReadError):
            build_command("cat", ["x"] * 31)
        with self.assertRaises(CodeReadError):
            build_command("cat", ["x" * 501])


class TestReadCode(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.mkdtemp()
        bench_directory = os.path.join(self.directory, BENCH_NAME)
        os.makedirs(os.path.join(bench_directory, "sites"))
        with open(os.path.join(bench_directory, "sites", "common_site_config.json"), "w") as f:
            json.dump({}, f)
        with open(os.path.join(bench_directory, "config.json"), "w") as f:
            json.dump({"single_container": True}, f)
        with patch.object(Server, "__init__", new=lambda x: None):
            server = Server()
        server.benches_directory = self.directory
        self.bench = Bench(BENCH_NAME, server)

    def tearDown(self):
        shutil.rmtree(self.directory)

    def run_with(self, realpath: str, output: str = ""):
        results = [
            subprocess.CompletedProcess([], 0, stdout=realpath),
            subprocess.CompletedProcess([], 0, stdout=output),
        ]
        with patch("agent.bench.subprocess.run", side_effect=results) as run:
            result = self.bench.read_code("cat", ["frappe/frappe/app.py"])
        return result, [call.args[0] for call in run.call_args_list]

    def test_a_read_runs_in_the_container_after_its_paths_resolve_inside_apps(self):
        result, (resolve, read) = self.run_with(f"{APPS_DIRECTORY}/frappe/frappe/app.py\n", "import frappe\n")

        container = ["docker", "exec", "-w", APPS_DIRECTORY, BENCH_NAME]
        self.assertEqual(resolve, [*container, "realpath", "-e", "--", "frappe/frappe/app.py"])
        self.assertEqual(read, [*container, "timeout", "20", "cat", "--", "frappe/frappe/app.py"])
        self.assertEqual(result, {"output": "import frappe\n", "returncode": 0, "truncated": False})

    def test_a_symlink_out_of_apps_is_refused_before_reading(self):
        with self.assertRaisesRegex(CodeReadError, "inside the bench's apps directory"):
            self.run_with("/home/frappe/frappe-bench/sites/common_site_config.json\n")

    def test_long_output_is_cut(self):
        result, _ = self.run_with(f"{APPS_DIRECTORY}/frappe/frappe/app.py\n", "x" * (MAX_OUTPUT_CHARS + 5))
        self.assertTrue(result["truncated"])
        self.assertEqual(len(result["output"]), MAX_OUTPUT_CHARS)
