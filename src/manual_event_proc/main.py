"""Extract Facebook events from standard input and resolve one-hop share links."""

import argparse
import json
import re
import sys
from contextlib import closing
from http.client import HTTPException, HTTPSConnection
from pathlib import Path
from urllib.parse import urljoin, urlsplit

URL = re.compile(
    r"https?://(?:[a-z0-9-]+\.)*facebook\.com/(?:"
    r"events/(?:[^/\s?#]+/)*(?P<event_id>\d{5,})(?=[/?#]|\W*(?:\s|$))/?"
    r"|share/(?P<share_id>\w+)/?)",
    re.IGNORECASE | re.ASCII,
)
REDIRECT_CODES = {301, 302, 303, 307, 308}
BROWSER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:161.0) Gecko/20100101 Firefox/161.0",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.5",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "Sec-Fetch-User": "?1",
    "Upgrade-Insecure-Requests": "1",
}


def share_target(url: str) -> str | None:
    share = urlsplit(url)
    with closing(HTTPSConnection(share.netloc, timeout=10)) as connection:
        connection.request("GET", share.path, headers=BROWSER_HEADERS)
        with connection.getresponse() as response:
            location = response.getheader("Location") if response.status in REDIRECT_CODES else None
    if location and (target := URL.match(urljoin(url, location))):
        return target["event_id"]
    return None


def extract_events(text: str) -> tuple[list[dict[str, dict[str, str]]], list[str]]:
    events: dict[str, dict[str, str]] = {}
    share_ids: set[str] = set()
    unresolved: list[str] = []
    for candidate in URL.finditer(text):
        event_id = candidate["event_id"]
        if share_id := candidate["share_id"]:
            if share_id in share_ids:
                continue
            share_ids.add(share_id)
            try:
                event_id = share_target(candidate[0])
            except (OSError, HTTPException, ValueError):
                event_id = None
            if event_id is None:
                unresolved.append(candidate[0])
        if event_id is not None:
            events[event_id] = {
                "summary": f"Facebook event {event_id}",
                "url": f"https://www.facebook.com/events/{event_id}/",
            }
    return [{"manual_evt": event} for event in events.values()], unresolved


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-o", "--output", type=Path, required=True)
    args = parser.parse_args()
    events, unresolved = extract_events(sys.stdin.read())
    args.output.write_text(json.dumps(events), encoding="utf-8")
    for link in unresolved:
        print(f"Skipped share link without a one-hop Facebook event target: {link}")
    print(f"Extracted {len(events)} events; skipped {len(unresolved)} unresolved share links.")


if __name__ == "__main__":
    main()
