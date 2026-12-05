"""Signal the process a Linux descriptor names, even if its numeric PID is later reused."""

from __future__ import annotations

import ctypes
import errno
import os
import signal

_LIBC = ctypes.CDLL(None, use_errno=True)


def _checked(value: int) -> int:
    if value < 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code))
    return value


def open_pidfd(pid: int) -> int:
    if hasattr(os, "pidfd_open"):
        return os.pidfd_open(pid)
    # Firestorm's packaged Python can lack the wrappers even when host libc supports them.
    function = getattr(_LIBC, "pidfd_open", None)
    if function is None:
        raise OSError(errno.ENOSYS, "pidfd_open is unavailable")
    function.argtypes = (ctypes.c_int, ctypes.c_uint)
    return _checked(function(pid, 0))


def signal_pidfd(descriptor: int, signum: signal.Signals) -> None:
    if hasattr(signal, "pidfd_send_signal"):
        signal.pidfd_send_signal(descriptor, signum)
        return
    function = getattr(_LIBC, "pidfd_send_signal", None)
    if function is None:
        raise OSError(errno.ENOSYS, "pidfd_send_signal is unavailable")
    function.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_void_p, ctypes.c_uint)
    _checked(function(descriptor, signum, None, 0))
