"""Durable global ownership switch for Codex Code.

Only one writable Codex Code surface may exist at a time.  The switch is
machine-wide because the managed app-server daemon is shared by every resident
Code session; Claude and Codex Work use independent runtimes and are outside
this state machine.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import stat
import threading
from typing import Literal
from uuid import uuid4


CodexControlSurface = Literal["remote", "desktop"]
CodexControlSurfacePhase = Literal[
    "remote", "releasing", "desktop", "acquiring", "blocked",
]

_FILENAME = "codex-control-surface.json"
_MAX_FILE_BYTES = 16 * 1024
_MAX_REASON_CHARS = 4096


class CodexControlSurfaceStoreError(RuntimeError):
    """The ownership switch could not be persisted safely."""


@dataclass(frozen=True)
class CodexControlSurfaceSnapshot:
    active: CodexControlSurface
    state: CodexControlSurfacePhase
    target: CodexControlSurface | None
    revision: int
    reason: str | None = None

    @property
    def remote_enabled(self) -> bool:
        return self.active == "remote" and self.state == "remote"


def _validate_snapshot(value: object) -> CodexControlSurfaceSnapshot:
    if not isinstance(value, dict) or set(value) != {
        "active", "state", "target", "revision", "reason",
    }:
        raise ValueError("Codex control-surface state has an invalid shape")
    active = value.get("active")
    state = value.get("state")
    target = value.get("target")
    revision = value.get("revision")
    reason = value.get("reason")
    if active not in {"remote", "desktop"}:
        raise ValueError("Codex control-surface active owner is invalid")
    if state not in {"remote", "releasing", "desktop", "acquiring", "blocked"}:
        raise ValueError("Codex control-surface phase is invalid")
    if target not in {None, "remote", "desktop"}:
        raise ValueError("Codex control-surface target is invalid")
    if isinstance(revision, bool) or not isinstance(revision, int) or revision < 0:
        raise ValueError("Codex control-surface revision is invalid")
    if reason is not None and (
        not isinstance(reason, str) or len(reason) > _MAX_REASON_CHARS
    ):
        raise ValueError("Codex control-surface reason is invalid")
    if state == "remote" and (active != "remote" or target is not None):
        raise ValueError("remote state has inconsistent ownership")
    if state == "desktop" and (active != "desktop" or target is not None):
        raise ValueError("desktop state has inconsistent ownership")
    if state in {"releasing", "acquiring"} and target is None:
        raise ValueError("transition state requires a target")
    return CodexControlSurfaceSnapshot(
        active=active,
        state=state,
        target=target,
        revision=revision,
        reason=reason,
    )


class CodexControlSurfaceStore:
    """Atomic, fail-closed ownership state shared by wrapper and auth hooks."""

    def __init__(self, state_dir: str | Path):
        self.path = Path(state_dir).expanduser() / _FILENAME
        self._lock = threading.RLock()
        self._snapshot = self._load()

    def snapshot(self) -> CodexControlSurfaceSnapshot:
        with self._lock:
            return self._snapshot

    def begin(self, target: CodexControlSurface) -> CodexControlSurfaceSnapshot:
        if target not in {"remote", "desktop"}:
            raise CodexControlSurfaceStoreError("invalid Codex control target")
        with self._lock:
            current = self._snapshot
            snapshot = CodexControlSurfaceSnapshot(
                # Every transition is fail-closed for Remote.  In particular,
                # a crash after persisting release intent must not let a new
                # wrapper reconnect the shared daemon before Desktop starts.
                active="desktop",
                state="releasing" if target == "desktop" else "acquiring",
                target=target,
                revision=current.revision + 1,
            )
            self._persist(snapshot)
            self._snapshot = snapshot
            return snapshot

    def ready(self, target: CodexControlSurface) -> CodexControlSurfaceSnapshot:
        if target not in {"remote", "desktop"}:
            raise CodexControlSurfaceStoreError("invalid Codex control target")
        with self._lock:
            snapshot = CodexControlSurfaceSnapshot(
                active=target,
                state=target,
                target=None,
                revision=self._snapshot.revision + 1,
            )
            self._persist(snapshot)
            self._snapshot = snapshot
            return snapshot

    def block(
        self,
        reason: str,
        *,
        target: CodexControlSurface | None = None,
    ) -> CodexControlSurfaceSnapshot:
        clean_reason = str(reason)[:_MAX_REASON_CHARS]
        with self._lock:
            snapshot = CodexControlSurfaceSnapshot(
                active="desktop",
                state="blocked",
                target=target,
                revision=self._snapshot.revision + 1,
                reason=clean_reason,
            )
            self._persist(snapshot)
            self._snapshot = snapshot
            return snapshot

    def _load(self) -> CodexControlSurfaceSnapshot:
        try:
            info = self.path.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_size > _MAX_FILE_BYTES:
                raise ValueError("Codex control-surface state is not bounded")
            payload = self.path.read_bytes()
            if len(payload) > _MAX_FILE_BYTES:
                raise ValueError("Codex control-surface state exceeds its limit")
            return _validate_snapshot(json.loads(payload.decode("utf-8")))
        except FileNotFoundError:
            # Backward compatibility: existing installations remain under
            # Remote control until the user explicitly hands them to Desktop.
            return CodexControlSurfaceSnapshot(
                active="remote", state="remote", target=None, revision=0)
        except Exception:
            # A damaged ownership record is not permission to start a second
            # writer.  Keep the problem in memory so the UI can repair it by an
            # explicit transition after Desktop has been closed.
            return CodexControlSurfaceSnapshot(
                active="desktop",
                state="blocked",
                target=None,
                revision=0,
                reason="Codex 控制权状态损坏；请先退出 Desktop，再切回网页控制。",
            )

    def _persist(self, snapshot: CodexControlSurfaceSnapshot) -> None:
        tmp = self.path.with_suffix(
            f".{os.getpid()}.{uuid4().hex}.tmp")
        try:
            self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            os.chmod(self.path.parent, 0o700)
            payload = json.dumps({
                "active": snapshot.active,
                "state": snapshot.state,
                "target": snapshot.target,
                "revision": snapshot.revision,
                "reason": snapshot.reason,
            }, separators=(",", ":")).encode("utf-8")
            if len(payload) > _MAX_FILE_BYTES:
                raise ValueError("Codex control-surface state exceeds its limit")
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(payload)
                    stream.flush()
                    os.fsync(stream.fileno())
            except Exception:
                try:
                    os.close(fd)
                except OSError:
                    pass
                raise
            os.replace(tmp, self.path)
            directory_fd = os.open(self.path.parent, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except Exception as exc:
            try:
                tmp.unlink()
            except OSError:
                pass
            raise CodexControlSurfaceStoreError(
                "Codex control-surface state could not be persisted") from exc


def codex_remote_control_enabled(state_dir: str | Path | None) -> bool:
    """Return whether an out-of-process helper may restart Remote's daemon."""
    root = (
        Path(state_dir)
        if state_dir is not None
        else Path(os.environ.get(
            "CC_REMOTE_STATE_DIR", str(Path.home() / ".cc-remote")))
    )
    return CodexControlSurfaceStore(root).snapshot().remote_enabled
