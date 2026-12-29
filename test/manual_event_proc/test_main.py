import json
import sys
from http.client import HTTPConnection
from io import StringIO
from pathlib import Path

import pytest

from manual_event_proc import main as manual_event_main
from test.fakes.http_server import FakeHttpResponse


@pytest.mark.FEATURE("Manual event processor CLI")

def test_extracts_unique_events_and_reports_unresolved_shares(
    fake_web_server, monkeypatch, capsys, BDD
):
    """The CLI writes complete unique events and reports unresolved share links."""

    BDD.GIVEN("standard input has direct duplicate shared and malformed Facebook links")
    direct_id = "12345678901"
    shared_id = "98765432109"
    shared_link = "https://www.facebook.com/share/resolvable/"
    broken_link = "https://www.facebook.com/share/broken/"
    fake_web_server.add(
        "/share/resolvable/",
        FakeHttpResponse(
            status=302,
            headers={"Location": f"https://www.facebook.com/events/{shared_id}/"},
        ),
    )
    fake_web_server.add(
        "/share/broken/",
        FakeHttpResponse(
            status=302,
            headers={"Location": "https://www.facebook.com/events/not-a-number/"},
        ),
    )
    source = "\n".join(
        (
            f"Direct: https://www.facebook.com/events/{direct_id}/",
            f"Duplicate: https://facebook.com/events/{direct_id}",
            f"Shared: {shared_link}",
            f"Duplicate shared: {shared_link}",
            "Malformed direct: https://www.facebook.com/events/not-a-number/",
            "Malformed share: https://www.facebook.com/share/",
            f"Broken redirect: {broken_link}",
            "",
        )
    )
    output = Path("manual-events.json")
    requested_hosts = []

    def loopback_connection(host, timeout):
        network_timeout = min(timeout, 0.1)
        requested_hosts.append((host, network_timeout))
        return HTTPConnection("127.0.0.1", fake_web_server.port, timeout=network_timeout)

    monkeypatch.setattr(manual_event_main, "HTTPSConnection", loopback_connection)
    monkeypatch.setattr(sys, "stdin", StringIO(source))
    monkeypatch.setattr(
        sys,
        "argv",
        ["manual-event-proc", "--output", str(output)],
    )

    BDD.WHEN("the manual event CLI processes standard input")
    manual_event_main.main()

    BDD.THEN("the JSON contains each complete manual event exactly once")
    assert json.loads(output.read_text(encoding="utf-8")) == [
        {
            "manual_evt": {
                "summary": f"Facebook event {direct_id}",
                "url": f"https://www.facebook.com/events/{direct_id}/",
            }
        },
        {
            "manual_evt": {
                "summary": f"Facebook event {shared_id}",
                "url": f"https://www.facebook.com/events/{shared_id}/",
            }
        },
    ]

    BDD.THEN("duplicate and malformed links stay out of the share redirect boundary")
    assert fake_web_server.requests == ["/share/resolvable/", "/share/broken/"]
    assert requested_hosts == [
        ("www.facebook.com", 0.1),
        ("www.facebook.com", 0.1),
    ]

    BDD.THEN("the CLI reports the unresolved link and exact totals")
    assert capsys.readouterr().out.splitlines() == [
        f"Skipped share link without a one-hop Facebook event target: {broken_link}",
        "Extracted 2 events; skipped 1 unresolved share links.",
    ]
