"""Last-20-versions history for small saved files (channels.json, config.ini).

``snapshot(path)`` is called right before the file is overwritten, so the state you had
a moment ago can always be brought back (the Restore previous... dialog). Versions live
beside the file in ``msr_history/<file name>/<stamp>.bak`` (git-ignored). A history
failure never blocks a save: it is logged and the save goes on.

config.ini can hold the Fishtank email and password, so version *summaries* never print
the value of a sensitive key (password, email, token, cookie, secret, key, auth): they
only say it changed. Passwords and other secrets are not written into the history copies
of a ``.ini`` file at all (``KEPT_OUT`` stands in); a restore keeps the current value.
On POSIX the copies are readable by the owner only.
"""

from __future__ import annotations

import configparser
import json
import logging
import os
import re
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

KEEP = 20
HISTORY_DIRNAME = "msr_history"
_STAMP = "%Y%m%d-%H%M%S-%f"
_SENSITIVE = re.compile(r"pass|secret|token|cookie|e-?mail|auth|key|session|login|hash|topic_url", re.IGNORECASE)
MASK = "\u2022\u2022\u2022\u2022"
# Values never copied into history: a restore takes them from the current file.
KEPT_OUT = "<not kept in history>"
_SECRET_KEY = re.compile(r"pass|secret|token|cookie|hash|topic_url", re.IGNORECASE)
_INI_SECTION = re.compile(r"^\s*\[([^\]]+)\]\s*$")
_INI_VALUE = re.compile(r"^(\s*([^=:#;\s][^=:]*?)\s*[=:][ \t]*)(.*)$")


def _ini_lines(text):
    """Yield (line, section, key, prefix, value) for each line; key is None for non-values."""
    section = ""
    for line in text.splitlines(keepends=True):
        m = _INI_SECTION.match(line)
        if m:
            section = m.group(1).strip().lower()
            yield line, section, None, None, None
            continue
        body = line.rstrip("\r\n")
        m = _INI_VALUE.match(body)
        if m:
            yield line, section, m.group(2).strip().lower(), m.group(1), m.group(3)
        else:
            yield line, section, None, None, None


def strip_secrets(data: bytes) -> bytes:
    """An ``.ini`` copy with every password/secret/token value replaced by ``KEPT_OUT``.

    Also strips indented multiline continuation lines belonging to a secret option.
    """
    text = data.decode("utf-8-sig", errors="replace")
    out = []
    in_secret_continuation = False
    for line, _section, key, prefix, value in _ini_lines(text):
        if key is not None:
            is_secret = bool(_SECRET_KEY.search(key))
            in_secret_continuation = is_secret
            if is_secret and value.strip():
                ending = line[len(line.rstrip("\r\n")):]
                line = f"{prefix}{KEPT_OUT}{ending}"
            out.append(line)
            continue
        if in_secret_continuation:
            stripped = line.lstrip(" \t")
            is_indented = len(stripped) < len(line) and stripped.strip() and not stripped.startswith(("#", ";", "["))
            if is_indented:
                # Replace continuation value lines of a multiline secret option
                if out and KEPT_OUT not in out[-1]:
                    ending = out[-1][len(out[-1].rstrip("\r\n")):]
                    out[-1] = out[-1].rstrip("\r\n") + KEPT_OUT + ending
                continue
            if stripped.strip() or line.lstrip().startswith("["):
                in_secret_continuation = False
        out.append(line)
    return "".join(out).encode("utf-8")


def fill_secrets(data: bytes, current: bytes | None) -> bytes:
    """Put the current file's values back where a history copy has ``KEPT_OUT`` (else blank).

    A snapshot taken before a secret moved into ``*_dpapi`` / ``*_box`` does not
    have that line. The current encrypted copy is written back with the secret,
    so restoring that snapshot does not drop a password that now lives there.
    """
    if KEPT_OUT.encode() not in data:
        return data
    known = {}
    if current:
        for _line, section, key, _prefix, value in _ini_lines(current.decode("utf-8-sig", errors="replace")):
            if key:
                known[(section, key)] = value
    out = []
    seen = set()
    filled = []
    for line, section, key, prefix, value in _ini_lines(data.decode("utf-8", errors="replace")):
        if key:
            seen.add((section, key))
        if key and value.strip() == KEPT_OUT:
            ending = line[len(line.rstrip("\r\n")):]
            line = f"{prefix}{known.get((section, key), '')}{ending}"
            filled.append((section, key, ending or "\n"))
        out.append((section, line))
    extra = {}
    for section, key, ending in filled:
        base = key
        for suffix in ("_dpapi", "_box"):
            if base.endswith(suffix):
                base = base[:-len(suffix)]
                break
        for suffix in ("_dpapi", "_box"):
            sibling = base + suffix
            if (section, sibling) in seen:
                continue
            value = known.get((section, sibling), "")
            if not str(value).strip():
                continue
            seen.add((section, sibling))
            extra.setdefault(section, []).append(f"{sibling} = {value}{ending}")
    if not extra:
        return "".join(line for _section, line in out).encode("utf-8")
    rendered = []
    pending = dict(extra)
    for index, (section, line) in enumerate(out):
        rendered.append(line)
        nxt = out[index + 1][0] if index + 1 < len(out) else None
        if section in pending and nxt != section:
            rendered.extend(pending.pop(section))
    for lines in pending.values():
        rendered.extend(lines)
    return "".join(rendered).encode("utf-8")


def _history_bytes(path: Path, data: bytes) -> bytes:
    return strip_secrets(data) if path.suffix.lower() == ".ini" else data


@dataclass(frozen=True)
class Version:
    path: Path
    stamp: datetime
    size: int

    def read(self) -> bytes:
        return self.path.read_bytes()


def history_folder(path) -> Path:
    path = Path(path)
    return path.parent / HISTORY_DIRNAME / path.name


def list_versions(path) -> list[Version]:
    """Saved versions of `path`, newest first."""
    folder = history_folder(path)
    found = []
    try:
        entries = list(folder.iterdir())
    except OSError:
        return []
    for entry in entries:
        if entry.suffix != ".bak":
            continue
        try:
            stamp = datetime.strptime(entry.stem, _STAMP)
            found.append(Version(entry, stamp, entry.stat().st_size))
        except (ValueError, OSError):
            continue
    return sorted(found, key=lambda v: v.stamp, reverse=True)


def snapshot(path, *, keep: int = KEEP, min_interval: float = 0, now: datetime | None = None) -> Path | None:
    """Copy the current `path` into its history before it is overwritten.

    Skipped when the file is missing or empty, when it is identical to the newest saved
    version, or when the newest version is younger than `min_interval` seconds (a burst of
    quick saves keeps the state from before the burst). Returns the new copy or None.
    Never raises.
    """
    try:
        path = Path(path)
        if not path.is_file():
            return None
        data = path.read_bytes()
        if not data:
            return None
        data = _history_bytes(path, data)
        now = now or datetime.now()
        versions = list_versions(path)
        if versions:
            newest = versions[0]
            if newest.read() == data:
                return None
            if min_interval and 0 <= (now - newest.stamp).total_seconds() < min_interval:
                return None
        folder = history_folder(path)
        if os.name != "nt":
            folder.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
            folder.mkdir(parents=True, mode=0o700, exist_ok=True)
        else:
            folder.mkdir(parents=True, exist_ok=True)
        target = folder / f"{now.strftime(_STAMP)}.bak"
        while target.exists():  # two saves in the same microsecond
            now = now.replace(microsecond=(now.microsecond + 1) % 1_000_000)
            target = folder / f"{now.strftime(_STAMP)}.bak"
        if os.name != "nt":
            fd = os.open(str(target), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as fh:
                fh.write(data)
        else:
            target.write_bytes(data)
        for old in list_versions(path)[keep:]:
            try:
                old.path.unlink()
            except OSError:
                pass
        return target
    except Exception as exc:  # history must never stop a save
        logging.warning("Could not keep a history copy of %s: %s", path, exc)
        return None


def _replace(tmp, path, tries: int = 20) -> None:
    """os.replace, retried briefly: on Windows it fails while another program (a script reading
    channels.json, an antivirus scan) has the old file open."""
    for attempt in range(tries):
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            if attempt == tries - 1:
                raise
            time.sleep(0.05)


def atomic_write(path, data: bytes) -> None:
    """Write via a temp file in the same folder and os.replace, so a crash can't leave half a file."""
    path = Path(path)
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=path.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
        _replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def restore(path, version: Version, *, keep: int = KEEP) -> None:
    """Put `version` back as `path`. The file as it is now is kept in the history first."""
    try:
        current = Path(path).read_bytes()
    except OSError:
        current = None
    data = fill_secrets(version.read(), current)
    snapshot(path, keep=keep + 1)  # the pre-restore state, so a restore can itself be undone
    atomic_write(path, data)
    # the restored copy stays in the list too; trim to the limit
    for old in list_versions(path)[keep:]:
        try:
            old.path.unlink()
        except OSError:
            pass


# ---------------------------------------------------------------- summaries (no secrets)
def is_sensitive(key: str) -> bool:
    return bool(_SENSITIVE.search(key or ""))


def _shorten(text: str, limit: int = 40) -> str:
    text = text.replace("\n", " ")
    return text if len(text) <= limit else text[: limit - 1] + "\u2026"


def _list(names: list[str], limit: int = 3) -> str:
    shown = ", ".join(names[:limit])
    return shown + (f" +{len(names) - limit} more" if len(names) > limit else "")


def _ini(data: bytes) -> dict[str, str] | None:
    parser = configparser.ConfigParser(interpolation=None, strict=False)
    try:
        parser.read_string(data.decode("utf-8-sig", errors="replace"))
    except configparser.Error:
        return None
    return {f"{s}.{k}": v for s in parser.sections() for k, v in parser.items(s)}


def _channels(data: bytes) -> dict[str, bool] | None:
    try:
        loaded = json.loads(data.decode("utf-8-sig"))
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(loaded, list):
        return None
    out: dict[str, bool] = {}
    for item in loaded:
        if isinstance(item, str):
            out[item] = True
        elif isinstance(item, dict) and isinstance(item.get("name"), str):
            out[item["name"]] = bool(item.get("enabled", True))
    return out


def summarize(name: str, version: bytes, current: bytes | None) -> str:
    """One line on how `version` differs from `current`. Sensitive config values are masked."""
    if current is not None and version == current:
        return "Same as the current file"
    suffix = Path(name).suffix.lower()
    if suffix == ".ini":
        old, new = _ini(version), _ini(current or b"")
        if old is None:
            return "Settings file (unreadable)"
        if new is None or current is None:
            return f"{len(old)} settings"
        keys = sorted(set(old) | set(new))
        parts = []
        for key in keys:
            if old.get(key) == new.get(key) or old.get(key) == KEPT_OUT:
                continue
            if is_sensitive(key.split(".", 1)[-1]):
                parts.append(f"{key} {MASK} (differs)")
            else:
                before, after = old.get(key), new.get(key)
                parts.append(f"{key}: {_shorten(after) if after is not None else '(none)'} \u2192 "
                             f"{_shorten(before) if before is not None else '(none)'}")
        shown = "; ".join(parts[:4]) + (f"; +{len(parts) - 4} more" if len(parts) > 4 else "")
        return f"Restoring changes: {shown}" if parts else "Same settings (formatting differs)"
    if suffix == ".json":
        old, new = _channels(version), _channels(current or b"")
        if old is None:
            return "Saved data"
        if new is None or current is None:
            return f"{len(old)} channels"
        from msr.status import display_name as _safe_channel
        added = [_safe_channel(n) for n in old if n not in new]
        removed = [_safe_channel(n) for n in new if n not in old]
        flipped = [_safe_channel(n) for n in old if n in new and old[n] != new[n]]
        parts = []
        if added:
            parts.append(f"brings back {len(added)} ({_list(added)})")
        if removed:
            parts.append(f"drops {len(removed)} ({_list(removed)})")
        if flipped:
            parts.append(f"{len(flipped)} enabled/disabled differ ({_list(flipped)})")
        if not parts:
            parts.append("same channels, different order")
        return f"{len(old)} channels; restoring " + "; ".join(parts)
    return f"{len(version)} bytes"