import pathlib

import pytest


@pytest.fixture(autouse=True)
def restore_test_sources():
    """write_model_hints() rewrites the test modules, put them back after each test"""
    sources = {
        path: path.read_bytes() for path in pathlib.Path(__file__).parent.glob("*.py")
    }
    yield
    for path, content in sources.items():
        if path.read_bytes() != content:
            path.write_bytes(content)
