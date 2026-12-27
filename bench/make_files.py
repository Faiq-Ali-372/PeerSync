"""Generate reproducible random test files (plan §12).

The content depends only on the size, so every computer makes exactly the same files. Then
they have the same file ID, and several computers can be sources of one download. Random
bytes can't be compressed, so nothing on the way can make the transfer look faster.

    py -m bench.make_files              all sizes of the benchmark, in bench/files
"""

import os
import random
from pathlib import Path

MB = 1_000_000                              # as in the measured MB/s
SIZES = tuple(n * MB for n in (10, 50, 100, 250, 500))
FOLDER = Path(__file__).resolve().parent / "files"
_BLOCK = 4 * 1024 * 1024                    # written at once, so memory use stays small


def make_file(folder: Path, size: int) -> Path:
    """Create the test file of this size, unless it is already there. Returns its path."""
    path = folder / f"random_{size / MB:g}MB.bin"
    if path.exists() and path.stat().st_size == size:
        return path
    folder.mkdir(parents=True, exist_ok=True)
    rng = random.Random(size)               # the seed
    unfinished = path.with_suffix(".tmp")
    with open(unfinished, "wb") as f:
        for start in range(0, size, _BLOCK):
            f.write(rng.randbytes(min(_BLOCK, size - start)))
    os.replace(unfinished, path)            # so a file with the right name is always complete
    return path


if __name__ == "__main__":
    for size in SIZES:
        print(make_file(FOLDER, size))
