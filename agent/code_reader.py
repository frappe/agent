"""Read-only commands on a bench's app code, for support tools that read code but must not change it.

A command is one allow-listed tool with allow-listed options, run without a shell inside the bench's
container. Paths are relative to the bench's apps directory, and stay out of git metadata and secrets.
"""

from __future__ import annotations

APPS_DIRECTORY = "/home/frappe/frappe-bench/apps"
TIMEOUT_SECONDS = 20
MAX_OUTPUT_CHARS = 100_000
MAX_ARGS = 30
MAX_ARG_CHARS = 500

# Options that stand alone, and options that take the next argument as their value
TOOLS: dict[str, dict[str, set[str]]] = {
    "cat": {"flags": {"-n"}, "valued": set()},
    "head": {"flags": set(), "valued": {"-n", "-c"}},
    "tail": {"flags": set(), "valued": {"-n", "-c"}},
    "ls": {"flags": {"-l", "-a", "-la", "-al", "-1", "-h", "-lh"}, "valued": set()},
    "wc": {"flags": {"-l", "-w", "-c"}, "valued": set()},
    "stat": {"flags": set(), "valued": set()},
    "grep": {
        "flags": {"-r", "-n", "-i", "-l", "-L", "-w", "-F", "-E", "-c", "-I", "-o", "-s", "-H", "-h"}
        | {"-rn", "-rl", "-ri", "-rni", "-rin", "-rnw", "-rniw"},
        "valued": {"-e", "-m", "-A", "-B", "-C", "--include", "--exclude", "--exclude-dir"},
    },
}
# find takes paths first, then an expression; only these tests may appear in it
FIND_TESTS = {"-name", "-iname", "-path", "-ipath", "-type", "-maxdepth", "-mindepth", "-size"}
FIND_OPERATORS = {"!", "-not", "-a", "-and", "-o", "-or"}
FIND_TYPES = {"f", "d", "l"}
# Never read: credentials in git remotes, environment files and keys
SECRET_SEGMENTS = (".git",)
SECRET_PREFIXES = (".env",)
SECRET_SUFFIXES = (".pem", ".key")
# Recursive reads skip the same folders and files
GREP_GUARDS = ["--exclude-dir=.git", "--exclude=.env*", "--exclude=*.pem", "--exclude=*.key"]
FIND_GUARDS = ["-not", "-path", "*/.git/*"]


class CodeReadError(ValueError):
    pass


def build_command(tool: str, args: list[str]) -> tuple[list[str], list[str]]:
    """The command to run, and the paths in it, which the caller must resolve inside the container."""
    if tool not in TOOLS and tool != "find":
        raise CodeReadError(f"{tool} isn't allowed. Use one of: {', '.join(sorted([*TOOLS, 'find']))}")
    if not isinstance(args, list) or len(args) > MAX_ARGS:
        raise CodeReadError(f"Send at most {MAX_ARGS} arguments as a list")
    for arg in args:
        if not isinstance(arg, str) or not arg or len(arg) > MAX_ARG_CHARS or "\0" in arg:
            raise CodeReadError("Each argument must be a non-empty string of at most 500 characters")
    if tool == "find":
        paths, expression = split_find(args)
        return ["find", "-P", *paths, *expression, *FIND_GUARDS], paths
    options, paths = split_options(tool, args)
    if tool == "grep":
        options = [*options, *GREP_GUARDS]
    if not paths and tool not in ("ls", "grep"):
        raise CodeReadError(f"{tool} needs a path")
    return [tool, *options, "--", *(paths or ["."])], paths or ["."]


def split_options(tool: str, args: list[str]) -> tuple[list[str], list[str]]:
    options, paths = [], []
    index = 0
    while index < len(args):
        if args[index] == "--":
            paths.extend(args[index + 1 :])
            break
        if args[index].startswith("-"):
            taken = take_option(tool, args, index)
            options.extend(taken)
            index += len(taken)
        else:
            paths.append(args[index])
            index += 1
    if tool == "grep" and "-e" not in options:
        raise CodeReadError("Give grep its pattern with -e")
    for path in paths:
        check_path(path)
    return options, paths


def take_option(tool: str, args: list[str], index: int) -> list[str]:
    """The option at index, with its value when it takes one. Only long options take `=value`."""
    spec = TOOLS[tool]
    arg = args[index]
    if arg.startswith("--") and "=" in arg and arg.split("=", 1)[0] in spec["valued"]:
        return [arg]
    if arg in spec["valued"]:
        if index + 1 >= len(args):
            raise CodeReadError(f"{arg} needs a value")
        return [arg, args[index + 1]]
    if arg in spec["flags"]:
        return [arg]
    raise CodeReadError(f"{tool} doesn't allow {arg}")


def split_find(args: list[str]) -> tuple[list[str], list[str]]:
    paths = []
    index = 0
    while index < len(args) and not args[index].startswith("-") and args[index] not in FIND_OPERATORS:
        check_path(args[index])
        paths.append(args[index])
        index += 1
    expression = []
    while index < len(args):
        arg = args[index]
        if arg in FIND_OPERATORS:
            expression.append(arg)
        elif arg in FIND_TESTS:
            if index + 1 >= len(args):
                raise CodeReadError(f"{arg} needs a value")
            value = args[index + 1]
            if arg == "-type" and value not in FIND_TYPES:
                raise CodeReadError("-type takes f, d or l")
            if arg in ("-maxdepth", "-mindepth") and not value.isdigit():
                raise CodeReadError(f"{arg} takes a number")
            expression.extend([arg, value])
            index += 1
        else:
            raise CodeReadError(f"find doesn't allow {arg}")
        index += 1
    return paths or ["."], expression


def check_path(path: str):
    """A path relative to the apps directory, that doesn't climb out or reach secrets."""
    if path.startswith(("/", "~")):
        raise CodeReadError("Give paths relative to the bench's apps directory, such as frappe/frappe/app.py")
    for segment in path.split("/"):
        if segment == "..":
            raise CodeReadError("Paths can't go above the apps directory")
        if (
            segment in SECRET_SEGMENTS
            or segment.startswith(SECRET_PREFIXES)
            or segment.endswith(SECRET_SUFFIXES)
        ):
            raise CodeReadError(f"{path} can't be read")


def is_inside_apps(resolved: str) -> bool:
    """Whether a path, resolved inside the container with symlinks followed, stays in the apps directory."""
    return resolved == APPS_DIRECTORY or resolved.startswith(APPS_DIRECTORY + "/")
