"""The ``laminardb-process`` command."""

from __future__ import annotations

import argparse
from hashlib import sha256
from pathlib import Path

from . import worker
from .handler_file import load_handler_module, process_function_of
from .manifest import build_manifest


def _build(handler_file: Path) -> bytes:
    source = handler_file.read_bytes()
    function = process_function_of(load_handler_module(handler_file, source))
    return build_manifest(function, sha256(source).digest())


def main() -> None:
    parser = argparse.ArgumentParser(prog="laminardb-process", description="LaminarDB process functions in Python")
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("build", help="write the manifest of a handler file")
    build.add_argument("handler_file", type=Path)
    build.add_argument("--output", type=Path, help="default for handler.py: handler.manifest.json beside it")
    run = commands.add_parser("run", help="serve a handler to an engine on this machine")
    worker.add_arguments(run)
    args = parser.parse_args()
    if args.command == "run":
        worker.run(run, args)
        return
    output = args.output or args.handler_file.with_suffix(".manifest.json")
    try:
        output.write_bytes(_build(args.handler_file) + b"\n")
    except (OSError, ValueError) as exc:
        build.error(str(exc))
    print(output)


if __name__ == "__main__":
    main()
