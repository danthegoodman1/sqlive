"""Evict only the benchmark catalog and verify residency before timing on Linux."""

import ctypes
import mmap
import os
import sys

libc = ctypes.CDLL(None, use_errno=True)
with open(sys.argv[1], "rb") as db:
    os.fsync(db.fileno())
    # Mapping the file without touching its contents lets mincore inspect
    # page residency without faulting the pages back into memory.
    with mmap.mmap(db.fileno(), 0, access=mmap.ACCESS_COPY) as view:
        address = ctypes.addressof(ctypes.c_char.from_buffer(view))
        n = (len(view) + mmap.PAGESIZE - 1) // mmap.PAGESIZE
        flags = (ctypes.c_ubyte * n)()
        for _ in sys.stdin:
            os.posix_fadvise(db.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            if libc.mincore(ctypes.c_void_p(address), ctypes.c_size_t(len(view)), flags) != 0:
                raise OSError(ctypes.get_errno(), "mincore failed")
            if any(flags):
                cached = sum(flag & 1 for flag in flags)
                if cached:
                    sys.exit(f"{cached} of {n} catalog pages still resident. Choose a disk-backed SQLIVE_BENCH_DIR.")
            print("cold", flush=True)
