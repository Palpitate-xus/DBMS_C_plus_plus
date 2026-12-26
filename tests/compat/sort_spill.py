"""Observe a complete sort spill in an isolated Linux test cluster."""
from contextlib import contextmanager
import ctypes
import os
import re
import struct


# Linux <sys/inotify.h>. An O_TMPFILE has a synthetic #inode name. The
# mkstemp fallback must unlink its .dbms-sort-* name before writing.
_ACCESS, _MODIFY, _CLOSE_WRITE, _OPEN = 0x01, 0x02, 0x08, 0x20
_CREATE, _DELETE, _Q_OVERFLOW = 0x100, 0x200, 0x4000
_HEADER = struct.Struct("=iIII")


def _events(fd):
    while True:
        try:
            data = os.read(fd, 65536)
        except BlockingIOError:
            return
        offset = 0
        while offset < len(data):
            _, mask, _, length = _HEADER.unpack_from(data, offset)
            offset += _HEADER.size
            name = data[offset:offset + length].rstrip(b"\x00")
            offset += length
            assert not mask & _Q_OVERFLOW, "lost events while watching sort files"
            yield name, mask


@contextmanager
def expect_sort_spill(root):
    """Record events before the query, even if it finishes in one time slice."""
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.inotify_init1(os.O_CLOEXEC | os.O_NONBLOCK)
    if fd < 0:
        raise OSError(ctypes.get_errno(), "inotify_init1")
    try:
        watch = _OPEN | _CREATE | _DELETE | _MODIFY | _ACCESS | _CLOSE_WRITE
        if libc.inotify_add_watch(fd, os.fsencode(root), watch) < 0:
            raise OSError(ctypes.get_errno(), "inotify_add_watch", root)
        yield
        files = {}
        for name, mask in _events(fd):
            if re.fullmatch(rb"#[0-9]+|\.dbms-sort-[0-9A-Za-z]{6}", name):
                files.setdefault(name, []).append(mask)
        assert files, "query opened no sort files under the configured budget"
        for name, events in files.items():
            # Require an actual write and read of an unlinked file. Merely
            # opening or reserving a scratch file is insufficient.
            assert _OPEN in events and _MODIFY in events and _ACCESS in events, (name, events)
            assert events.index(_OPEN) < events.index(_MODIFY) < events.index(_ACCESS), (name, events)
            assert events[-1] == _CLOSE_WRITE, (name, events)
            if name.startswith(b"#"):
                assert _CREATE not in events, (name, events)
            else:
                assert _DELETE in events and events.index(_DELETE) < events.index(_MODIFY), (name, events)
    finally:
        os.close(fd)
