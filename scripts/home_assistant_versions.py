"""Name the Home Assistant versions upstream-watch.yaml should test.

`pytest-homeassistant` is published with each Home Assistant release, betas
included, under the same number. This prints a JSON list of the newest stable
version and, while one is ahead of it, the newest beta.
"""

import json
import re
import sys
import time
import urllib.request

PYPI = "https://pypi.org/pypi/pytest-homeassistant/json"


def _key(version: str) -> tuple[int, ...] | None:
    """Sort key of a Home Assistant version, or None for anything else.

    The package had an unrelated life before Home Assistant took its name over:
    its old 0.x versions are not Home Assistant's.
    """
    match = re.fullmatch(r"(20\d\d)\.(\d+)\.(\d+)(?:b(\d+))?", version)
    if match is None:
        return None
    year, month, patch, beta = match.groups()
    # A beta comes before the release it prepares.
    return (int(year), int(month), int(patch), int(beta) if beta else 10_000)


def versions_to_test(releases: dict[str, list[dict]]) -> list[str]:
    """The newest stable version, then the newest beta if it is ahead."""
    known = sorted(
        (key, version)
        for version, files in releases.items()
        if (key := _key(version))
        and files
        and not all(file.get("yanked") for file in files)
    )
    if not known:
        return []
    stable = [version for _, version in known if "b" not in version]
    newest = known[-1][1]
    return list(dict.fromkeys([*stable[-1:], newest]))


if __name__ == "__main__":
    for wait in (10, 30, None):
        try:
            with urllib.request.urlopen(PYPI, timeout=30) as response:
                found = versions_to_test(json.load(response)["releases"])
            break
        except OSError:
            # PyPI being away for a moment is not worth an email.
            if wait is None:
                raise
            time.sleep(wait)
    if not found:
        sys.exit("No Home Assistant version found on PyPI: has the package moved?")
    print(json.dumps(found))
