"""Share a local station credential with the JetLinks process running under the same user."""
import os
import re
import secrets
import stat
import tempfile
from pathlib import Path


def local_token():
    """Publish a complete private file atomically. Never replace an existing operator credential."""
    path = Path(os.getenv("AIS_JETLINKS_TOKEN_FILE") or
                "~/.local/share/jetlinks-analytics/station.token").expanduser()
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    parent = path.parent.stat(follow_symlinks=False)
    if not stat.S_ISDIR(parent.st_mode) or parent.st_uid != os.getuid() or parent.st_mode & 0o022:
        raise PermissionError("Unsafe station token directory")
    if not os.path.lexists(path):
        with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", encoding="ascii") as temp:
            temp.write(secrets.token_hex(32) + "\n")
            temp.flush()
            os.fsync(temp.fileno())
            try:
                os.link(temp.name, path)
            except FileExistsError:
                pass
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        attrs = os.fstat(fd)
        if (not stat.S_ISREG(attrs.st_mode) or attrs.st_uid != os.getuid()
                or attrs.st_mode & 0o077 or attrs.st_size > 258):
            raise PermissionError("Station token must be a private regular file owned by this user")
        value = stream.read(259).decode("ascii").strip()
        if not re.fullmatch(r"[!-~]{32,256}", value):
            raise ValueError("Invalid station token file")
        return value
