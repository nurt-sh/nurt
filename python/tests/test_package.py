"""The installed package and its native extension."""

import importlib.metadata
import importlib.resources
import subprocess
import sys

import pytest

import nurt


def test_the_package_and_its_extension_agree_on_the_version() -> None:
    assert nurt.__version__ == importlib.metadata.version("nurt")


def test_the_package_is_typed() -> None:
    assert importlib.resources.files("nurt").joinpath("py.typed").is_file()


@pytest.mark.parametrize("module", ["nurt", "nurt.connector", "nurt.testing"])
def test_importing_the_package_does_not_load_pyarrow(module: str) -> None:
    script = f"import sys, {module}; sys.exit(1 if 'pyarrow' in sys.modules else 0)"
    done = subprocess.run([sys.executable, "-c", script], check=False, timeout=60)
    assert done.returncode == 0
