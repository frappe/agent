from __future__ import annotations

import json
import os
import subprocess
import time
import traceback
from collections import deque
from contextlib import suppress
from datetime import datetime
from functools import partial
from typing import TYPE_CHECKING

import redis
from rq.timeouts import JobTimeoutException

from agent.bench_files import BenchFileLock, backup_file, list_files, open_file, replace_file
from agent.exceptions import AgentException
from agent.job import connection, kill_container_processes
from agent.redact import redact_command, redact_text
from agent.utils import get_execution_result

if TYPE_CHECKING:
    from typing import Any, BinaryIO, Callable, TextIO

    from agent.job import Job, Step

PUBLISH_INTERVAL_SECONDS = 2
MAX_LOG_LINES = 10_000
MAX_LOG_SEARCH_CHARS = 200
LOG_BLOCK_BYTES = 64 * 1024


class Throttle:
    """Calls function at most once every `seconds`, dropping calls made in between.

    A class, not a closure, so RQ can pickle its owner.
    """

    def __init__(self, function: Callable, seconds: float):
        self.function = function
        self.seconds = seconds
        self.last_call = -seconds

    def __call__(self, *args):
        if time.monotonic() - self.last_call < self.seconds:
            return
        self.last_call = time.monotonic()
        self.function(*args)


class Base:
    if TYPE_CHECKING:
        job_record: Job | None
        step_record: Step | None

    def __init__(self):
        self.directory = None
        self.config_file = None
        self.name = None
        self.data: dict[str, str] = {}

        # internal
        self._config_file_lock: BenchFileLock | None = None

    def __repr__(self):
        return f"{self.__class__.__name__}({self.name})"

    def execute(
        self,
        command,
        directory=None,
        input=None,
        skip_output_log=False,
        executable=None,
        non_zero_throw=True,
        env=None,
    ):
        directory = directory or self.directory
        start = datetime.now()
        self.skip_output_log = skip_output_log
        # The command goes to the logs and to Press, so it must not carry a password
        self.data = get_execution_result(redact_command(command), directory, start)
        self.log()
        output = ""
        returncode = None
        try:
            output, returncode = self.run_subprocess(
                command,
                directory,
                input,
                executable,
                non_zero_throw,
                env,
            )
        except subprocess.CalledProcessError as e:
            output = str(e.output or "")
            returncode = e.returncode
            self.data.update(
                {
                    "status": "Failure",
                    "traceback": redact_text("".join(traceback.format_exc())),
                }
            )
            raise AgentException(self.data) from e
        except JobTimeoutException as e:
            # What the command printed before the timeout can show where it hung
            output = e.output = self.data["output"]
            raise
        else:
            self.data.update({"status": "Success"})
        finally:
            end = datetime.now()
            self.data.update(
                {
                    "returncode": returncode,
                    "duration": end - start,
                    "end": end,
                    "output": output,
                }
            )
            self.log()
        return self.data

    def run_subprocess(self, command, directory, input, executable, non_zero_throw=True, env=None):
        # Start a child process and start reading output immediately
        if isinstance(command, str):
            import warnings

            warnings.warn(
                "String commands are deprecated; use list form for safety",
                DeprecationWarning,
                stacklevel=2,
            )
            use_shell = True
        else:
            use_shell = False
            if executable is not None:
                raise TypeError(
                    "executable is not supported with list-form commands; "
                    "include the binary as the first element of the list"
                )

        with subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            stdin=subprocess.PIPE if input else None,
            cwd=directory,
            shell=use_shell,
            executable=executable,
            env={**os.environ, **env} if env else None,
        ) as process:
            if input:
                process._stdin_write(input.encode())

            try:
                output = self.parse_output(process)
                # The output can end before the process does, and poll() then has no exit code
                returncode = process.wait()
            except JobTimeoutException:
                # Leaving this block waits for the process, and RQ kills the job 60s later.
                # A command in a container outlives that kill, so end it here.
                if hasattr(self.job_record, "model"):
                    kill_container_processes(self.job_record.model.id)
                raise
            # This is equivalent of check=True
            # Raise an exception if the process returns a non-zero return code
            if non_zero_throw and returncode:
                raise subprocess.CalledProcessError(returncode, command, output=output)
        return output, returncode

    def parse_output(self, process) -> str:
        if not process.stdout:
            return ""

        lines = []
        try:
            self.read_lines(process, lines)
        except JobTimeoutException:
            # Only keep it here: the caller must first kill the command, and publishing can fail
            self.data["output"] = "\n".join(lines)
            raise
        self.publish_lines(lines)
        return "\n".join(lines)

    def read_lines(self, process, lines: list[str]):
        """Append to `lines`, so the caller has them when a timeout ends the read."""
        line = b""
        prev_char = None
        # Each publish rewrites the whole output in Redis and its AOF
        publish_lines = Throttle(self.publish_lines, PUBLISH_INTERVAL_SECONDS)
        # This is equivalent of remove_crs
        # Make sure output matches what'll be shown in the terminal
        # This won't work for top, htop etc, but good enough to handle progress bars
        try:
            for char in iter(partial(process.stdout.read, 1), b""):
                if char == b"" and process.poll() is not None:
                    break
                if char == b"\r":
                    prev_char = char
                    continue  # Ignore carriage return; handled in next iteration
                if char == b"\n":
                    lines.append(line.decode(errors="replace"))
                    line = b""
                    publish_lines(lines)
                elif prev_char == b"\r":
                    publish_lines([*lines, line.decode(errors="replace")])
                    line = b""
                    line += char
                else:
                    line += char
                prev_char = char
        finally:
            if line:
                lines.append(line.decode(errors="replace"))

    def publish_lines(self, lines: list[str]):
        output = "\n".join(lines)
        self.data.update({"output": output})
        self.update_redis()

    def publish_data(self, data: Any):
        if not isinstance(data, str):
            data = json.dumps(data, default=str)

        self.data.update({"output": data})
        self.update_redis()

    def update_redis(self):
        if not (redis_key := self.get_redis_key()):
            return

        value = json.dumps(self.data, default=str)
        self.push_redis_value(redis_key, value)
        self.redis.expire(redis_key, 60 * 60 * 6)

    def push_redis_value(self, key: str, value: str):
        if "output" not in self.data:
            self.redis.rpush(key, value)

        try:
            self.redis.lset(key, -1, value)
        except redis.exceptions.ResponseError as e:
            if "no such key" in str(e):
                self.redis.rpush(key, value)

    def get_redis_key(self):
        if not self.job_record:
            return None

        if not hasattr(self.job_record, "model"):
            return None

        key = f"agent:job:{self.job_record.model.id}"
        if self.step_record and hasattr(self.step_record, "model"):
            return f"{key}:step:{self.step_record.model.id}"

        return key

    @property
    def redis(self):
        return connection()

    @property
    def config(self) -> dict:
        """
        This should be used where we know that,
        the config file isn't going to be frequently updated.
        """
        return self.get_config()

    def get_config(self, for_update: bool = False) -> dict:
        """
        If we are fetching the config for updating some part of it.
        It's better to acquire the lock to avoid race conditions and dirty reads.
        """
        if for_update:
            if not self._config_file_lock:
                self._config_file_lock = BenchFileLock(self.config_file + ".lock")
                self._config_file_lock.root = self.shared_root(self.config_file)
            self._config_file_lock.acquire()

        with self.open_shared(self.config_file) as f:
            return json.load(f)

    def set_config(self, value: dict, indent=1, release_lock: bool = True):
        """
        Args:
            value (dict): Config to be set
            indent (int, optional): Indent for the config file. Defaults to 1.
            release_lock (bool, optional): Release the lock after setting the config. Defaults to True.
                                           If we have more writes to do, then we should not release the lock.

        The previous config stays as <config_file>.bak. The new one is moved into place,
        to prevent partial writes.
        """
        root = self.shared_root(self.config_file)
        backup_file(self.config_file, root)
        replace_file(self.config_file, json.dumps(value, indent=indent, sort_keys=True), root, mode=0o600)

        if release_lock and self._config_file_lock:
            self._config_file_lock.release()

    def write_file_with_backup(self, path: str, content: str):
        """Keep the previous version as <path>.bak and replace <path> atomically.

        A kill at any point leaves <path> either fully old or fully new, never truncated.
        """
        backup_file(path)
        replace_file(path, content)

    def shared_root(self, path: str) -> str:
        """The folder above the path that the container cannot replace. See agent.bench_files."""
        return os.path.dirname(path)

    def open_shared(self, path: str, mode: str = "r", **kwargs):
        return open_file(path, mode, self.shared_root(path), **kwargs)

    def log(self):
        data = self.data.copy()
        if self.skip_output_log:
            data.update({"output": ""})
        print(json.dumps(data, default=str))
        self.update_redis()

    @property
    def logs(self):
        try:
            root = self.shared_root(os.path.join(self.logs_directory, "file"))
            log_files = list_files(self.logs_directory, root)
        except FileNotFoundError:
            return []

        return [
            {
                "name": name,
                "size": stats.st_size / 1000,
                "created": str(datetime.fromtimestamp(stats.st_ctime)),
                "modified": str(datetime.fromtimestamp(stats.st_mtime)),
            }
            for name, stats in sorted(log_files, key=lambda file: file[1].st_ctime, reverse=True)
        ]

    def retrieve_log(self, name, lines: int | None = None, search: str | None = None):
        """The log's text. With `lines`, only its last lines; with `search`, its last lines that hold it."""
        if name not in {x["name"] for x in self.logs}:
            return ""
        log_file = os.path.join(self.logs_directory, name)
        if search:
            with self.open_shared(log_file, errors="replace") as file:
                return matching_lines(file, lines or MAX_LOG_LINES, search)
        if lines:
            with self.open_shared(log_file, "rb") as file:
                return last_lines(file, lines)
        with self.open_shared(log_file) as lf:
            return lf.read()

    def __del__(self):
        # Release lock at the end of the object's lifetime
        if hasattr(self, "_config_file_lock") and self._config_file_lock:
            with suppress(Exception):
                self._config_file_lock.release()


def last_lines(file: BinaryIO, count: int) -> str:
    """The file's last `count` lines, read from its end, so a large log isn't read whole."""
    end = file.seek(0, os.SEEK_END)
    data = b""
    # One newline more than asked for, so the first kept line is whole
    while end > 0 and data.count(b"\n") <= count:
        step = min(LOG_BLOCK_BYTES, end)
        end -= step
        file.seek(end)
        data = file.read(step) + data
    return b"".join(data.splitlines(keepends=True)[-count:]).decode(errors="replace")


def matching_lines(file: TextIO, count: int, search: str) -> str:
    """The last `count` lines of the file that hold `search`, case ignored."""
    needle = search.lower()
    kept: deque[str] = deque(maxlen=count)
    for line in file:
        if needle in line.lower():
            kept.append(line)
    return "".join(kept)
