"""Open, write, lock and list files in the folders that a bench shares with its container.

`root` is a folder that only the agent can replace, by default the parent folder of the file.
Links below it are not followed: opening a link, or a path through one, raises OSError.
"""

from __future__ import annotations

import contextlib
import fcntl
import os
import secrets
import stat

import filelock

DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY


@contextlib.contextmanager
def parent_directory(path: str, root: str | None = None, create: bool = False):
    """The open parent folder of the path, and the name of the path in it"""
    root = root or os.path.dirname(path) or "."
    *folders, name = os.path.relpath(path, root).split(os.sep)
    if os.pardir in (*folders, name):
        raise ValueError(f"{path} is not in {root}")

    directory = os.open(root, DIRECTORY_FLAGS)
    try:
        for folder in folders:
            if create:
                with contextlib.suppress(FileExistsError):
                    os.mkdir(folder, dir_fd=directory)
            child = os.open(folder, DIRECTORY_FLAGS | os.O_NOFOLLOW, dir_fd=directory)
            os.close(directory)
            directory = child
        yield directory, name
    except OSError as error:
        # The calls above only know the last part of the path
        if error.filename is not None:
            error.filename = path
        raise
    finally:
        os.close(directory)


def open_file(path: str, mode: str = "r", root: str | None = None, **kwargs):
    with parent_directory(path, root) as (directory, name):

        def opener(name, flags):
            return os.open(name, flags | os.O_NOFOLLOW, 0o666, dir_fd=directory)

        return open(name, mode, opener=opener, **kwargs)


def is_regular_file(path: str) -> bool:
    try:
        return stat.S_ISREG(os.lstat(path).st_mode)
    except OSError:
        return False


def make_directories(path: str, root: str):
    with parent_directory(os.path.join(path, "file"), root, create=True):
        pass


def replace_file(path: str, content: str, root: str | None = None, mode: int | None = None):
    """Write a new file and move it over the path, so the path is always fully old or fully new"""
    with parent_directory(path, root) as (directory, name):
        if mode is None:
            mode = _file_mode(directory, name)
        temp_name = f".{name}.{secrets.token_hex(8)}"
        try:
            _create_file(directory, temp_name, content.encode(), mode)
            os.replace(temp_name, name, src_dir_fd=directory, dst_dir_fd=directory)
        except BaseException:
            with contextlib.suppress(OSError):
                os.remove(temp_name, dir_fd=directory)
            raise


def backup_file(path: str, root: str | None = None):
    """Copy the file to <path>.bak"""
    with open_file(path, "rb", root) as file:
        content = file.read()
        mode = stat.S_IMODE(os.fstat(file.fileno()).st_mode)
    with parent_directory(path + ".bak", root) as (directory, name):
        with contextlib.suppress(FileNotFoundError):
            os.remove(name, dir_fd=directory)
        _create_file(directory, name, content, mode)


def remove_file(path: str, root: str | None = None):
    with parent_directory(path, root) as (directory, name):
        os.remove(name, dir_fd=directory)


def list_files(path: str, root: str | None = None) -> list[tuple[str, os.stat_result]]:
    """Name and stat of each regular file in the folder"""
    # An extra part makes the folder itself a parent. With no root, the folder is the root.
    with parent_directory(os.path.join(path, "file"), root) as (directory, _):
        files = []
        for name in os.listdir(directory):
            with contextlib.suppress(FileNotFoundError):
                info = os.stat(name, dir_fd=directory, follow_symlinks=False)
                if stat.S_ISREG(info.st_mode):
                    files.append((name, info))
        return files


class BenchFileLock(filelock.FileLock):
    root: str | None = None

    def _acquire(self) -> None:
        with parent_directory(self.lock_file, self.root) as (directory, name):
            fd = os.open(name, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, self._context.mode, dir_fd=directory)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
        else:
            self._context.lock_file_fd = fd


def _file_mode(directory: int, name: str) -> int:
    with contextlib.suppress(FileNotFoundError):
        info = os.stat(name, dir_fd=directory, follow_symlinks=False)
        if stat.S_ISREG(info.st_mode):
            return stat.S_IMODE(info.st_mode)
    return 0o644


def _create_file(directory: int, name: str, content: bytes, mode: int):
    fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory)
    with os.fdopen(fd, "wb") as file:
        file.write(content)
        file.flush()
        os.fchmod(file.fileno(), mode)
        os.fsync(file.fileno())
