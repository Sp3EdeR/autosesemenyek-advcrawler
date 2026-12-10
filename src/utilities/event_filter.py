import re
from collections.abc import Iterable, Mapping


def event_passes_filters(
    event: Mapping[str, str], filters: Iterable[tuple[str, str]], *, whitelist: bool = True
) -> bool:
    """Require all whitelist rules to match, or reject any blacklist match."""
    matches = (
        re.search(pattern, event.get(field, ""), re.IGNORECASE) for field, pattern in filters
    )
    return all(matches) if whitelist else not any(matches)
