"""Which Home Assistant versions upstream-watch.yaml tests."""

import pytest

from scripts.home_assistant_versions import versions_to_test

FILE = [{"yanked": False}]


@pytest.mark.parametrize(
    ("published", "expected"),
    [
        # Between two betas, the stable version is the newest one.
        (["2026.12.0b7", "2026.12.0", "2026.12.4"], ["2026.12.4"]),
        # A beta ahead of the stable version is tested beside it.
        (
            ["2026.12.4", "2027.1.0b0", "2027.1.0b10", "2027.1.0b2"],
            ["2026.12.4", "2027.1.0b10"],
        ),
        # 2026.9 comes before 2026.10, whatever the alphabet says.
        (["2026.9.4", "2026.10.1"], ["2026.10.1"]),
        # The package's life before Home Assistant took the name over.
        (["0.1.0", "0.13.2"], []),
    ],
)
def test_the_newest_versions_are_named(published, expected):
    assert versions_to_test(dict.fromkeys(published, FILE)) == expected


def test_a_withdrawn_version_is_not_tested():
    releases = {"2026.12.3": FILE, "2026.12.4": [{"yanked": True}], "2026.12.5": []}

    assert versions_to_test(releases) == ["2026.12.3"]
