"""Home Assistant's test helpers, from whichever package provides them.

Home Assistant publishes them as `pytest-homeassistant` since 2026.11. The job
that tests the oldest supported Home Assistant needs a version from before
that, which only the package it replaced covers. Drop the fallback once the
minimum in hacs.json is 2026.11 or later.
"""

try:
    from pytest_homeassistant.common import MockConfigEntry
except ImportError:
    from pytest_homeassistant_custom_component.common import MockConfigEntry

__all__ = ["MockConfigEntry"]
