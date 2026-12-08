"""Compatibility alias for the job event stream module."""

import sys

from .api import sse

# Preserve module identity, including the shared streaming settings.
sys.modules[__name__] = sse
