"""Version-sensitive support for copying task-bound Celery signal connections.

Celery has no public connection-cloning API. Keep its receiver-table layout and
sender-key helper here, and use the public connect() method for all registration.
"""

from __future__ import annotations

from collections.abc import Callable, Hashable, Iterable, Mapping
from dataclasses import dataclass
from typing import TypeAlias
from weakref import ReferenceType

import celery.signals
import celery.utils.dispatch.signal as dispatch_signal
from celery.utils.dispatch import Signal

_Receiver: TypeAlias = Callable[..., object]
_ReceiverEntry: TypeAlias = tuple[
    tuple[Hashable, Hashable], _Receiver | ReferenceType[_Receiver]
]


def _sender_key(sender: object) -> int | str | bytes:
    # Retain Celery's identity rules without leaking the untyped helper's result.
    key: object = vars(dispatch_signal)["_make_id"](sender)
    if not isinstance(key, (int, str, bytes)):
        raise TypeError("Unsupported Celery signal sender-key type")
    return key


@dataclass(frozen=True)
class TaskSignalConnections:
    """An opaque batch snapshot, retaining weak references rather than their targets."""

    _connections: Mapping[Signal, tuple[_ReceiverEntry, ...]]

    @classmethod
    def capture(cls, signals: Iterable[Signal] | None = None) -> TaskSignalConnections:
        if signals is None:
            signals = (
                value
                for value in vars(celery.signals).values()
                if type(value) is Signal
            )
        none_key = _sender_key(None)
        connections: dict[Signal, tuple[_ReceiverEntry, ...]] = {}
        for signal in dict.fromkeys(signals):
            # Copy entries under the lock, leaving weak references unresolved.
            with signal.lock:
                connections[signal] = tuple(
                    entry for entry in signal.receivers if entry[0][1] != none_key
                )
        return cls(connections)

    def copy_to(self, original: object, replacement: object) -> None:
        original_key = _sender_key(original)
        for signal, entries in self._connections.items():
            for (receiver_key, sender_key), stored in entries:
                if sender_key != original_key:
                    continue
                weak = isinstance(stored, ReferenceType)
                receiver: _Receiver | None = stored() if weak else stored
                if receiver is None:
                    continue
                if not callable(receiver):
                    raise TypeError("Unsupported Celery signal receiver")
                # Preserve lookup identity and any existing retry wrapper;
                # Celery handles weak refs, locking, deduplication, and caches.
                signal.connect(
                    receiver,
                    sender=replacement,
                    weak=weak,
                    dispatch_uid=receiver_key,
                )
