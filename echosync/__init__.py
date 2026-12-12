"""EchoSync: offline-first CRDT sync protocol (stdlib only)."""

from .clock import LamportClock
from .crdt import join_states
from .replica import Replica

__version__ = "0.1.0"

__all__ = ["Replica", "LamportClock", "join_states", "__version__"]
