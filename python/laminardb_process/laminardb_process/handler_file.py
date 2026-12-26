"""Loads a handler file and finds its process function."""

from __future__ import annotations

import importlib.util
import inspect
import sys
from pathlib import Path
from types import ModuleType

from .function import ProcessFunction


def load_handler_module(handler_file: Path, source: bytes) -> ModuleType:
    """Execute the source of a handler file. It can import the modules beside it."""
    module_name = handler_file.stem
    if handler_file.suffix != ".py":
        raise ValueError("handler file is not a .py file")
    if module_name in sys.modules:
        raise ValueError(f"handler file has the name of the loaded module '{module_name}'")
    spec = importlib.util.spec_from_file_location(module_name, handler_file)
    if spec is None or spec.loader is None:
        raise ValueError("handler file is not a Python source module")
    module = importlib.util.module_from_spec(spec)
    directory = str(handler_file.resolve().parent)
    if directory not in sys.path:
        sys.path.insert(0, directory)
    sys.modules[module_name] = module
    try:
        # Execute the bytes that the caller hashed; importlib could reuse stale .pyc code instead.
        exec(compile(source, str(handler_file), "exec"), module.__dict__)
    except BaseException:
        if sys.modules.get(module_name) is module:
            del sys.modules[module_name]
        raise
    return module


def process_function_of(module: ModuleType) -> type[ProcessFunction]:
    """The one process function that a module defines. An abstract base class does not count."""
    functions = [
        member for name, member in inspect.getmembers(module, inspect.isclass)
        if issubclass(member, ProcessFunction) and not inspect.isabstract(member)
        and (member.__module__, member.__name__) == (module.__name__, name)
    ]
    if len(functions) != 1:
        names = ", ".join(function.__name__ for function in functions) or "none"
        raise ValueError(f"a handler file must define one ProcessFunction, and this one defines {names}")
    return functions[0]
