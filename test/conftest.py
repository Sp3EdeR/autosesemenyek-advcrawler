import os
import shutil
from pathlib import Path
from tempfile import mkdtemp

import pytest
from camoucore.camoucat import async_api as camoucat_async_api

from test.fakes.http_server import FakeWebServer

pytest_plugins = ("test.framework.bdd",)


@pytest.fixture(autouse=True)
def configure_camoucat_headless():
    apply_defaults = camoucat_async_api.with_defaults

    def with_defaults(options, names=None):
        options = dict(options)
        if options.get("headless") is None:
            options["headless"] = True
        return apply_defaults(options, names)

    camoucat_async_api.with_defaults = with_defaults
    yield
    camoucat_async_api.with_defaults = apply_defaults


@pytest.fixture(autouse=True)
def isolate_working_directory():
    original = Path.cwd()
    temporary = Path(mkdtemp(prefix="autosesemenyek-test-"))
    os.chdir(temporary)
    try:
        yield temporary
    finally:
        os.chdir(original)
        if os.environ.get("KEEP_TEST_TEMP") != "1":
            shutil.rmtree(temporary)


@pytest.fixture
def fake_web_server():
    with FakeWebServer() as server:
        yield server
