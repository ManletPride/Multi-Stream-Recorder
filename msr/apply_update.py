#!/usr/bin/env python3
"""Standalone helper: wait for MSR to exit, copy a staged update, relaunch.

Copied to a temp file before MSR quits so this process does not run from the
``msr/`` tree it is about to replace. Stdlib only — do not import ``msr``.
"""
import argparse
import os
import shutil
import subprocess
import sys
import time

ERROR_FILE = "msr_update_error.txt"


def pid_alive(pid):
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        k32 = ctypes.windll.kernel32
        k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        k32.OpenProcess.restype = wintypes.HANDLE
        k32.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
        k32.WaitForSingleObject.restype = wintypes.DWORD
        k32.CloseHandle.argtypes = [wintypes.HANDLE]
        k32.CloseHandle.restype = wintypes.BOOL
        SYNCHRONIZE = 0x00100000
        WAIT_TIMEOUT = 0x00000102
        handle = k32.OpenProcess(SYNCHRONIZE, False, int(pid))
        if not handle:
            return False
        try:
            return k32.WaitForSingleObject(handle, 0) == WAIT_TIMEOUT
        finally:
            k32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    if sys.platform.startswith("linux"):
        try:
            with open(f"/proc/{int(pid)}/stat", "r", encoding="ascii", errors="replace") as fh:
                stat_text = fh.read()
            rparen = stat_text.rfind(")")
            if rparen != -1:
                state = stat_text[rparen + 2:rparen + 3]
                if state == "Z":
                    return False
        except OSError:
            pass
    return True


def wait_for_pid(pid, timeout=120):
    deadline = time.monotonic() + timeout
    while pid_alive(pid) and time.monotonic() < deadline:
        time.sleep(0.4)
    return not pid_alive(pid)


BACKUP_DIR = "msr_update_backup"     # the previous program files, kept until the next update
NOTICE_FILE = "msr_update_notice.txt"
# Same lists as msr/update.py (this helper may not import msr; a test keeps them in step).
ROOT_FILES = ("Multi-Stream-Recorder.py", "requirements.txt", "channels_fishtank.json",
              "run_msr.pyw", "run_msr.bat", "msr_ctl.py", "create_shortcut.py")
PROGRAM_DIRS = ("msr", "assets", "docs")
PRIVATE_NAMES = frozenset({
    "config.ini", "channels.json", "cookies.txt", "window_state.json", "kick_channel_ids.json",
    "msr_control.json", "msr_status.json", "library_cache.json", "library_moves.json",
    "library_actions.log", ".env", "run_msr.local.bat",
})
PRIVATE_DIRS = frozenset({".venv", "venv", "msr_history", "msr_update_backup", "__pycache__", "themes"})


def _private(rel):
    parts = rel.replace("\\", "/").split("/")
    name = parts[-1].lower()
    if any(p.lower() in PRIVATE_DIRS for p in parts[:-1]):
        return True
    return (name in PRIVATE_NAMES or name.endswith((".pyc", ".pyo", ".har", ".log"))
            or (name.startswith("cookies") and name.endswith(".txt")) or name.startswith("config.ini."))


def _program_files(root):
    """Relative paths of the program files under *root* (root files, ``msr/``, ``assets/``, ``docs/``)."""
    out = [name for name in ROOT_FILES if os.path.isfile(os.path.join(root, name))]
    for top in PROGRAM_DIRS:
        for dirpath, dirnames, filenames in os.walk(os.path.join(root, top)):
            dirnames[:] = [d for d in dirnames if d.lower() not in PRIVATE_DIRS]
            for name in filenames:
                rel = os.path.relpath(os.path.join(dirpath, name), root)
                if not _private(rel):
                    out.append(rel)
    return out


def _same_bytes(a, b):
    try:
        if os.path.getsize(a) != os.path.getsize(b):
            return False
        with open(a, "rb") as fa, open(b, "rb") as fb:
            return fa.read() == fb.read()
    except OSError:
        return False


def _requirement_lines(path):
    """The requirements in a file, ignoring line endings, blank lines and comments."""
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            return sorted({line.split("#", 1)[0].strip() for line in fh} - {""})
    except OSError:
        return None


def check_staging(staging):
    """Refuse a staged tree that is incomplete or has a broken Python file."""
    if not os.path.isfile(os.path.join(staging, "Multi-Stream-Recorder.py")) or \
            not os.path.isfile(os.path.join(staging, "msr", "__init__.py")):
        raise RuntimeError("staging folder is missing Multi-Stream-Recorder.py or msr/")
    for rel in _program_files(staging):
        if rel.endswith((".py", ".pyw")):
            path = os.path.join(staging, rel)
            try:
                with open(path, "rb") as fh:
                    compile(fh.read(), path, "exec")
            except (SyntaxError, ValueError) as exc:
                raise RuntimeError(f"the downloaded update is damaged ({rel}: {exc})")


def _copy_files(src_root, dst_root, rels):
    for rel in rels:
        dest = os.path.join(dst_root, rel)
        os.makedirs(os.path.dirname(dest) or dst_root, exist_ok=True)
        shutil.copy2(os.path.join(src_root, rel), dest)


def apply_staged_update(staging, target):
    """Copy the staged program files over *target*, all or nothing.

    The current program files are copied to ``msr_update_backup/`` first. Every copied file
    is compared byte for byte afterwards; on any error the backup is put back and files the
    update added are removed, so a failed update never leaves a half-updated install.
    User files (config, channels, cookies, recordings) are never touched.
    """
    check_staging(staging)
    new_files = _program_files(staging)
    old_files = _program_files(target)
    backup = os.path.join(target, BACKUP_DIR)
    shutil.rmtree(backup, ignore_errors=True)
    _copy_files(target, backup, old_files)
    for rel in old_files:
        if not _same_bytes(os.path.join(target, rel), os.path.join(backup, rel)):
            raise RuntimeError(f"could not back up {rel}; nothing was changed")
    old_requirements = os.path.join(backup, "requirements.txt")
    try:
        shutil.rmtree(os.path.join(target, "msr", "__pycache__"), ignore_errors=True)
        _copy_files(staging, target, new_files)
        bad = [rel for rel in new_files
               if not _same_bytes(os.path.join(staging, rel), os.path.join(target, rel))]
        if bad:
            raise RuntimeError(f"copied files differ from the update: {', '.join(bad[:3])}")
        retired = set(old_files) - set(new_files)
        for rel in retired:
            path = os.path.join(target, rel)
            try:
                if os.path.isfile(path) or os.path.islink(path):
                    os.remove(path)
            except OSError:
                pass
        _prune_empty_program_dirs(target)
    except Exception as exc:
        rollback(target, backup, old_files, new_files)
        raise RuntimeError(f"the update could not be applied and was rolled back ({exc})") from exc
    new_requirements = os.path.join(target, "requirements.txt")
    if os.path.isfile(new_requirements) and \
            _requirement_lines(old_requirements) != _requirement_lines(new_requirements):
        _write_text(os.path.join(target, NOTICE_FILE),
                    "This update changed requirements.txt. The next launch through run_msr.pyw installs "
                    "the new packages into MSR's own environment (.venv) by itself.\n"
                    "If you run MSR on your own Python (MSR_NO_VENV), run there:\n"
                    "  python -m pip install -r requirements.txt\n"
                    f"in {target}")


def _prune_empty_program_dirs(target):
    """Remove directories left empty under PROGRAM_DIRS after retiring old files."""
    for top in PROGRAM_DIRS:
        base = os.path.join(target, top)
        if not os.path.isdir(base):
            continue
        for dirpath, dirnames, filenames in os.walk(base, topdown=False):
            if os.path.abspath(dirpath) == os.path.abspath(base):
                continue
            rel = os.path.relpath(dirpath, target)
            parts = rel.replace("\\", "/").split("/")
            if any(p.lower() in PRIVATE_DIRS for p in parts):
                continue
            try:
                if not os.listdir(dirpath):
                    os.rmdir(dirpath)
            except OSError:
                pass


def _cleanup_staging(staging):
    """Remove the temporary staging folder (and its msr-update-* parent if present)."""
    try:
        shutil.rmtree(staging, ignore_errors=True)
        parent = os.path.dirname(os.path.abspath(staging))
        if os.path.basename(parent).startswith("msr-update-"):
            shutil.rmtree(parent, ignore_errors=True)
    except OSError:
        pass


def rollback(target, backup, old_files, new_files):
    """Put the backed-up program files back and remove files only the update brought."""
    for rel in set(new_files) - set(old_files):
        try:
            os.remove(os.path.join(target, rel))
        except OSError:
            pass
    shutil.rmtree(os.path.join(target, "msr", "__pycache__"), ignore_errors=True)
    _copy_files(backup, target, old_files)


def _write_text(path, text):
    try:
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(text)
    except OSError:
        pass


def relaunch(python_exe, launcher, cwd, args=()):
    kwargs = {"cwd": cwd, "close_fds": True}
    if os.name == "nt":
        flags = 0
        flags |= getattr(subprocess, "DETACHED_PROCESS", 0)
        flags |= getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        flags |= getattr(subprocess, "CREATE_NO_WINDOW", 0)
        kwargs["creationflags"] = flags
    else:
        kwargs["start_new_session"] = True
    subprocess.Popen([python_exe, launcher, *args], **kwargs)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Apply a staged MSR update")
    parser.add_argument("--pid", type=int, required=True)
    parser.add_argument("--staging", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--python", required=True)
    parser.add_argument("--launcher", required=True)
    parser.add_argument("--arg", action="append", default=[], help="passed to the relaunched MSR")
    args = parser.parse_args(argv)
    err_path = os.path.join(args.target, ERROR_FILE)
    try:
        if os.path.isfile(err_path):
            os.remove(err_path)
        if not wait_for_pid(args.pid):
            raise RuntimeError(f"MSR PID {args.pid} is still running")
        time.sleep(0.5)
        apply_staged_update(args.staging, args.target)
        relaunch(args.python, args.launcher, args.target, args.arg)
        _cleanup_staging(args.staging)
    except Exception as exc:
        _write_text(err_path, str(exc))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
