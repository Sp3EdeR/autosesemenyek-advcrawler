from os import pathsep
from pathlib import Path
from shutil import rmtree
from urllib.request import urlopen
from xml.etree import ElementTree

import pytest

pytest_plugins = ("pytester",)


def test_relative_writes_stay_outside_the_workspace(isolate_working_directory):
    output = Path("generated.txt")
    output.write_text("test data", encoding="utf-8")

    assert Path.cwd() == isolate_working_directory
    assert output.read_text(encoding="utf-8") == "test data"


@pytest.fixture
def suite(pytester, monkeypatch):
    test_dir = Path(__file__).resolve().parent
    monkeypatch.setenv("PYTHONPATH", str(test_dir.parent), prepend=pathsep)
    pytester.makeconftest((test_dir / "conftest.py").read_text(encoding="utf-8"))
    pytester.makeini("[pytest]\nmarkers = FEATURE(name): inline BDD feature\n")
    return pytester


def test_scenario_metadata_and_filtering(suite):
    suite.makepyfile(
        test_metadata=r'''
            """Module docstring fallback."""

            import pytest

            def test_fallback(BDD):
                pass

            @pytest.mark.FEATURE("Class feature")
            class TestMarked:
                def test_inherited(self, BDD):
                    pass

                @pytest.mark.FEATURE("Function feature")
                @pytest.mark.parametrize("value", [1, 2], ids=["selected::a/b[nested]", "other"])

                def test_detail(self, BDD, value):
                    r"""Searchable :: A/B\C [title]
                    on a second line.

                    This paragraph is not part of the title.
                    """
        ''',
        test_module_mark='''
            """Do not use this docstring."""

            import pytest

            pytestmark = pytest.mark.FEATURE("Module feature")

            def test_mark(BDD):
                pass
        ''',
        test_module_name="""
            def test_name(BDD):
                pass
        """,
    )
    result = suite.runpytest_subprocess("-q")
    result.assert_outcomes(passed=6)
    result.stdout.fnmatch_lines(
        [
            "Feature: Module docstring fallback.",
            "Scenario: test_fallback",
            "Feature: Class feature",
            "Scenario: test_inherited",
            "Feature: Module feature",
            "Scenario: test_mark",
            "Feature: test_module_name",
            "Scenario: test_name",
        ]
    )

    result = suite.runpytest_subprocess(
        "-v", "-k", "searchable and selected", "--junitxml=report.xml"
    )
    result.assert_outcomes(passed=1, deselected=5)
    output = result.stdout.str()
    assert "Feature: Function feature" in output
    title = r"Searchable :: A/B\C [title] on a second line."
    assert f"Scenario: {title}[selected::a/b[nested]]" in output
    assert (
        "test_metadata.py::TestMarked::Searchable - A-B-C (title) "
        "on a second line.[selected::a/b[nested]]" in output
    )
    [case] = ElementTree.parse(suite.path / "report.xml").findall(".//testcase")
    assert (
        case.attrib["name"] == "Searchable - A-B-C (title) on a second line.[selected::a/b[nested]]"
    )


def test_feature_marker_applies_to_the_following_scenario_section(suite):
    suite.makepyfile(
        test_sections="""
            import pytest

            @pytest.mark.FEATURE("First feature")

            def test_first(BDD):
                pass

            def test_second(BDD):
                pass

            @pytest.mark.FEATURE("Second feature")

            def test_third(BDD):
                pass

            def test_fourth(BDD):
                pass
        """
    )

    result = suite.runpytest_subprocess("-q")
    result.assert_outcomes(passed=4)
    output = result.stdout.str()
    assert output.count("Feature: First feature") == 2
    assert output.count("Feature: Second feature") == 2
    assert output.index("Scenario: test_first") < output.index("Scenario: test_second")
    assert output.index("Scenario: test_second") < output.index("Scenario: test_third")


def test_vscode_pytest_preserves_runnable_node_ids(suite):
    suite.makepyfile(
        vscode_pytest="",
        test_vscode="""
            def test_original_name(BDD):
                \"""A readable scenario title.\"""
        """,
    )

    collection = suite.runpytest_subprocess(
        "-p", "vscode_pytest", "--collect-only", "-q", "test_vscode.py"
    )
    collection.stdout.fnmatch_lines(["*test_vscode.py::test_original_name*"])

    result = suite.runpytest_subprocess(
        "-p", "vscode_pytest", "-q", "test_vscode.py::test_original_name"
    )
    result.assert_outcomes(passed=1)


def test_step_order_and_fixture_composition(suite):
    suite.makepyfile("""
        import pytest

        order = []

        @pytest.fixture(scope="module")
        def outer():
            yield
            assert order == ["body", "inner teardown"]

        @pytest.fixture
        def inner(outer, BDD):
            BDD.GIVEN("a fixture's setup")
            yield "fixture value"
            order.append("inner teardown")

        def test_steps(inner, BDD, capsys):
            assert inner == "fixture value"
            with pytest.raises(AssertionError, match="THEN cannot follow GIVEN"):
                BDD.THEN("rejected early")
            BDD.GIVEN("another precondition")
            BDD.WHEN("an action")
            with pytest.raises(AssertionError, match="GIVEN cannot follow WHEN"):
                BDD.GIVEN("rejected backward")
            BDD.WHEN("another action")
            BDD.THEN("a result")
            with pytest.raises(AssertionError, match="WHEN cannot follow THEN"):
                BDD.WHEN("rejected after THEN")
            BDD.THEN("another result")
            print("user capture")
            assert capsys.readouterr().out == "user capture\\n"
            order.append("body")

        def test_new_scenario(BDD):
            with pytest.raises(AssertionError, match="THEN cannot follow INIT"):
                BDD.THEN("rejected from INIT")
            BDD.GIVEN("a fresh scenario")
        """)
    result = suite.runpytest_subprocess("-q")
    result.assert_outcomes(passed=2)
    result.stdout.fnmatch_lines(
        [
            "Scenario: test_steps",
            "  GIVEN a fixture's setup",
            "  AND another precondition",
            "  WHEN an action",
            "  AND another action",
            "  THEN a result",
            "  AND another result",
            "Scenario: test_new_scenario",
            "  GIVEN a fresh scenario",
        ]
    )
    assert "rejected" not in result.stdout.str()


def test_isolated_working_directory_is_removed_after_scenario(suite):
    suite.makepyfile("""
        import pathlib

        import pytest

        working_directories = []

        def teardown_module():
            assert all(not path.exists() for path in working_directories)

        def test_creates_output(isolate_working_directory):
            working_directories.append(isolate_working_directory)
            pathlib.Path("generated.txt").write_text("data", encoding="utf-8")

        def test_failed_scenario(isolate_working_directory):
            working_directories.append(isolate_working_directory)
            pathlib.Path("failed.txt").write_text("data", encoding="utf-8")
            pytest.fail("expected failure")
        """)
    result = suite.runpytest_subprocess("-q")
    result.assert_outcomes(passed=1, failed=1)


def test_isolated_working_directory_can_be_preserved(suite, monkeypatch):
    monkeypatch.setenv("KEEP_TEST_TEMP", "1")
    suite.makepyfile("""
        from pathlib import Path

        def test_creates_output(isolate_working_directory):
            path_file = Path(__file__).parent / "kept-temp.txt"
            path_file.write_text(str(isolate_working_directory), encoding="utf-8")
            Path("generated.txt").write_text("data", encoding="utf-8")
        """)
    result = suite.runpytest_subprocess("-q")
    result.assert_outcomes(passed=1)

    kept_temp = Path((suite.path / "kept-temp.txt").read_text(encoding="utf-8"))
    try:
        assert kept_temp.exists()
        assert (kept_temp / "generated.txt").read_text(encoding="utf-8") == "data"
    finally:
        rmtree(kept_temp)


def test_fake_web_server_fixture_tears_down_without_bdd(suite):
    suite.makepyfile("""
        from urllib.request import urlopen

        import pytest

        @pytest.fixture(scope="module")
        def resources():
            resources = []
            yield resources
            [(socket, thread)] = resources
            assert socket.fileno() == -1
            assert not thread.is_alive()

        def test_local_content(resources, fake_web_server):
            resources.append((fake_web_server._server.socket, fake_web_server._thread))
            fake_web_server.add("/events", "<h1>Local event</h1>")
            with urlopen(fake_web_server.url("/events"), timeout=2) as response:
                assert response.read() == b"<h1>Local event</h1>"
            assert fake_web_server.requests == ["/events"]
            pytest.fail("force fixture teardown after a failure")
        """)
    result = suite.runpytest_subprocess("-q", "--tb=short", timeout=30)
    result.assert_outcomes(failed=1)
    output = result.stdout.str()
    assert "Failed: force fixture teardown after a failure" in output
    assert "Scenario:" not in output


@pytest.mark.FEATURE("Local HTTP fakes")

def test_fake_web_server_provides_named_scenario(fake_web_server, BDD):
    """A configured local response is served."""

    BDD.GIVEN("a deterministic loopback response")
    fake_web_server.add("/events", "<h1>Local event</h1>")

    BDD.WHEN("the test fetches the response")
    with urlopen(fake_web_server.url("/events"), timeout=2) as response:
        body = response.read()

    BDD.THEN("the scenario reports its configured behavior")
    assert body == b"<h1>Local event</h1>"


@pytest.mark.parametrize("capture", ["fd", "sys", "no", "tee-sys"])
def test_scenario_capture_with_custom_fixture_teardown(suite, capture):
    suite.makepyfile("""
        import os
        import sys

        import pytest

        @pytest.fixture
        def outer():
            print("before the scenario")
            yield
            print("outer fixture teardown")

        @pytest.fixture
        def inner(outer):
            yield
            print("inner fixture teardown")

        @pytest.fixture
        def passing():
            print("hidden fixture setup")
            yield
            print("hidden fixture teardown")

        @pytest.fixture
        def broken():
            yield
            print("broken fixture teardown")
            raise RuntimeError("fixture teardown failed")

        def test_fails(inner, BDD):
            BDD.GIVEN("a failing scenario")
            os.write(1, b"native failure stdout\\n")
            print("failure stdout")
            print("failure stderr", file=sys.stderr)
            pytest.fail("scenario failed")

        def test_passes(passing, BDD, pytestconfig):
            BDD.GIVEN("a successful scenario")
            print("hidden stdout")
            print("hidden stderr", file=sys.stderr)
            if pytestconfig.getoption("capture") != "sys":
                os.write(1, b"hidden native stdout\\n")

        def test_teardown_fails(broken, BDD):
            print("before teardown failed")
        """)
    result = suite.runpytest_subprocess("-v", "-rP", "--tb=short", f"--capture={capture}")
    result.assert_outcomes(passed=2, failed=1, errors=1)
    output = result.stdout.str()
    live, reports = output.split("ERRORS", 1)
    assert ("native failure stdout" in live) == (capture == "sys")
    assert ("native failure stdout" in reports) == (capture != "sys")
    for text in (
        "failure stdout",
        "failure stderr",
        "before the scenario",
        "inner fixture teardown",
        "outer fixture teardown",
        "before teardown failed",
        "broken fixture teardown",
        "RuntimeError: fixture teardown failed",
    ):
        assert text in reports
    assert reports.index("inner fixture teardown") < reports.index("outer fixture teardown")
    assert output.count("GIVEN a failing scenario") == 1
    assert output.count("GIVEN a successful scenario") == 1
    assert "hidden " not in output + result.stderr.str()
