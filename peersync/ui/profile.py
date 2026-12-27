"""The profile of the person at this computer (plan §8). No Tkinter in here.

It isn't an account. There is no server and no password: the file only remembers what was typed in
last time, and stays on this computer.
"""

import dataclasses
import errno
import itertools
import json
import math
import os
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

from peersync.config import DEFAULT_PORT
from peersync.protocol import MAX_NAME_CHARS
from peersync.ui.theme import THEMES

if os.name == "nt":
    import msvcrt
else:
    import fcntl

FILE_NAME = "profile.json"
MAX_FILE_BYTES = 100_000                    # far more than a profile needs


class ProfileError(ValueError):
    """The profile can't be used. The message is meant for the user."""


def check_name(text: str) -> str:
    """The name without spaces around it. Raises ValueError if nobody could read it."""
    if not text.strip() or not text.isprintable():
        raise ValueError("the name must have at least one visible character and no control characters")
    if len(text.strip()) > MAX_NAME_CHARS:
        raise ValueError(f"the name may have at most {MAX_NAME_CHARS} characters")
    return text.strip()


def check_port(text: str) -> int:
    if not text.isascii() or not text.isdecimal() or len(text) > 5 or int(text) > 65535:
        raise ValueError(f"{text!r:.30} is not a port number from 0 to 65535")
    return int(text)


def check_address(text: str) -> tuple[str, int]:
    """HOST:PORT as (host, port)."""
    host, colon, port = text.rpartition(":")
    if not colon or not host.strip() or not host.isprintable() or check_port(port) == 0:
        raise ValueError(f"{text!r:.60} is not an address like 192.168.1.5:{DEFAULT_PORT}")
    return host, int(port)


@dataclass(frozen=True)
class Profile:
    name: str
    folder: str                             # the node's own folder, as --dir
    port: int = DEFAULT_PORT
    upload_limit: float | None = None       # bytes per second
    last_address: str | None = None         # HOST:PORT of the last computer that was typed in
    colours: str = "light"

    def __post_init__(self) -> None:
        """Raises ProfileError for any value that the program couldn't use."""
        for field, kinds in (("name", str), ("folder", str), ("port", int), ("colours", str),
                             ("upload_limit", (int, float, type(None))), ("last_address", (str, type(None)))):
            value = getattr(self, field)
            if not isinstance(value, kinds) or isinstance(value, bool):
                raise ProfileError(f"{field!r} has a value of the wrong type")
        try:
            object.__setattr__(self, "name", check_name(self.name))
            if self.last_address is not None:
                check_address(self.last_address)
        except ValueError as e:
            raise ProfileError(str(e)) from None
        if not self.folder.strip() or "\0" in self.folder:
            raise ProfileError("the folder is missing")
        if not 0 <= self.port <= 65535:
            raise ProfileError(f"{self.port} is not a port number from 0 to 65535")
        if self.upload_limit is not None and not (math.isfinite(self.upload_limit) and self.upload_limit > 0):
            raise ProfileError("the upload limit must be above 0")
        if self.colours not in THEMES:
            raise ProfileError(f"the colours must be one of: {', '.join(THEMES)}")


def default_folder() -> Path:
    return Path.home() / "PeerSync"


class FolderInUse(OSError):
    """Another PeerSync on this computer works in this folder."""


def lock_folder(folder: Path, name: str) -> BinaryIO:
    """Reserve the folder for this program, until the returned file is closed. Raises FolderInUse, or another OSError.

    The operating system holds the lock, not the file itself. So it is gone as soon as the program ends,
    also after a crash, and a file that was left behind doesn't block anyone.
    """
    folder.mkdir(parents=True, exist_ok=True)
    file = open(folder / name, "ab")
    try:
        if os.name == "nt":
            msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as e:
        file.close()
        raise FolderInUse(errno.EBUSY, "another PeerSync on this computer is using it", str(folder)) from e
    return file


def own_home(first: Path) -> tuple[Path, int, BinaryIO | None]:
    """The profile folder for this window: (folder, how many windows were open before it, lock).

    Two windows with the same folder would be the same person twice, and write into the same log. So the
    second window takes the folder with -2, and so on.
    """
    for before in itertools.count():
        home = first.with_name(f"{first.name}-{before + 1}") if before else first
        try:
            return home, before, lock_folder(home, "window.lock")
        except FolderInUse:
            continue
        except OSError:                     # the start page says what is wrong when it saves the profile
            return home, before, None


def load(folder: Path) -> Profile | None:
    """The saved profile, or None if there is none yet. Raises ProfileError if the file is broken."""
    path = folder / FILE_NAME
    try:
        with open(path, "rb") as file:
            data = file.read(MAX_FILE_BYTES + 1)
    except FileNotFoundError:
        return None
    except OSError as e:
        raise ProfileError(f"can't read {path}: {e.strerror}") from e
    try:
        if len(data) > MAX_FILE_BYTES:
            raise ProfileError("the file is too long")
        values = json.loads(data.decode("utf-8-sig"))           # -sig: some editors add a mark at the start
        if not isinstance(values, dict):
            raise ProfileError("it isn't a list of values")
        # Fields of a newer version are ignored, so an older one can still read the file.
        known = {f.name for f in dataclasses.fields(Profile)}
        return Profile(**{key: value for key, value in values.items() if key in known})
    except (ValueError, TypeError, RecursionError, OverflowError) as e:     # ProfileError and bad JSON are ValueErrors
        reason = str(e) if isinstance(e, ProfileError) else "the file is damaged"
        raise ProfileError(f"your profile can't be used: {reason}") from e


def save(profile: Profile, folder: Path) -> None:
    """Raises OSError if it can't be written. Then the old file is still complete.

    The new text goes into a second file, which then takes the place of the old one in a single
    step. Writing into the old file could leave half a profile if the computer is switched off.
    """
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / FILE_NAME
    temporary = path.with_suffix(".tmp")
    try:
        with open(temporary, "w", encoding="utf-8") as file:
            json.dump(dataclasses.asdict(profile), file, indent=2)
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
