"""Zero-token tests for the global Codex Code ownership switch."""
from __future__ import annotations

import asyncio
import os
from types import SimpleNamespace

import pytest

from cc_remote.protocol import (
    CommandAck,
    CodexControlSurfaceState,
    EngineCapabilities,
    Error,
    History,
    Models,
    Query,
    SessionList,
    SetCodexControlSurface,
    SwitchSession,
    deserialize,
    is_downstream,
    is_reliable_command,
    serialize,
)
from cc_remote.wrapper import machine as machine_module
from cc_remote.wrapper.codex_control_surface import CodexControlSurfaceStore
from cc_remote.wrapper.codex_external import CodexDesktopScan
from cc_remote.wrapper.process_scan import ProcessIdentity
from tests.test_multisession import _mk_ctx, _mk_machine


class _Sdk:
    def __init__(self):
        self.turn_active = False
        self.turn_start_pending = False
        self.disconnected = False

    async def disconnect(self):
        self.disconnected = True


class _RetryDisconnectSdk(_Sdk):
    def __init__(self):
        super().__init__()
        self.attempts = 0

    async def disconnect(self):
        self.attempts += 1
        if self.attempts == 1:
            raise RuntimeError("disconnect uncertain")
        await super().disconnect()


def _command(target: str):
    return SetCodexControlSurface(
        target=target,
        cmd_id=f"switch-{target}",
        client_id="client-1",
    )


def test_store_defaults_remote_and_persists_fail_closed_transitions(tmp_path):
    store = CodexControlSurfaceStore(tmp_path)
    assert store.snapshot().remote_enabled is True

    releasing = store.begin("desktop")
    assert releasing.active == "desktop"
    assert releasing.state == "releasing"
    assert releasing.target == "desktop"
    assert CodexControlSurfaceStore(tmp_path).snapshot() == releasing

    desktop = store.ready("desktop")
    assert desktop.state == desktop.active == "desktop"
    assert desktop.target is None
    assert os.stat(store.path).st_mode & 0o777 == 0o600

    acquiring = store.begin("remote")
    assert acquiring.active == "desktop"
    assert acquiring.state == "acquiring"
    assert store.ready("remote").remote_enabled is True


def test_corrupt_store_disables_remote_until_explicit_repair(tmp_path):
    path = tmp_path / "codex-control-surface.json"
    path.write_text("not json")

    store = CodexControlSurfaceStore(tmp_path)
    assert store.snapshot().active == "desktop"
    assert store.snapshot().state == "blocked"
    assert store.snapshot().remote_enabled is False

    store.begin("remote")
    assert store.ready("remote").remote_enabled is True
    assert CodexControlSurfaceStore(tmp_path).snapshot().remote_enabled is True


def test_control_surface_protocol_is_reliable_and_unsequenced():
    command = _command("desktop")
    restored = deserialize(serialize(command))
    assert isinstance(restored, SetCodexControlSurface)
    assert restored.target == "desktop"
    assert is_reliable_command(restored) is True

    event = CodexControlSurfaceState(
        state="desktop", active="desktop", revision=4)
    restored_event = deserialize(serialize(event))
    assert isinstance(restored_event, CodexControlSurfaceState)
    assert is_downstream(restored_event) is False


def test_desktop_handoff_releases_only_codex_code(monkeypatch):
    async def run():
        machine, transport = _mk_machine()
        code = _mk_ctx("code-1", "code-1")
        code.engine = "codex"
        code.space = "code"
        code.sdk = _Sdk()
        work = _mk_ctx("work-1", "work-1")
        work.engine = "codex"
        work.space = "work"
        work.sdk = _Sdk()
        claude = _mk_ctx("claude-1", "claude-1")
        claude.engine = "claude"
        claude.space = "code"
        claude.sdk = _Sdk()
        machine.sessions = {
            code.key: code,
            work.key: work,
            claude.key: claude,
        }
        machine.focused_sid = code.key

        async def stopped():
            return True, None

        monkeypatch.setattr(machine, "_stop_codex_code_daemons", stopped)
        result = await machine._handle_set_codex_control_surface(
            _command("desktop"))

        assert isinstance(result, CodexControlSurfaceState)
        assert result.state == "desktop"
        assert machine._codex_control_snapshot().state == "desktop"
        assert code.key not in machine.sessions
        assert work.key in machine.sessions
        assert claude.key in machine.sessions
        assert code.sdk.disconnected is True
        assert work.sdk.disconnected is False
        assert claude.sdk.disconnected is False
        assert machine.focused_sid is None
        phases = [
            event.state for event in transport.sent
            if isinstance(event, CodexControlSurfaceState)
        ]
        assert phases[-2:] == ["releasing", "desktop"]

    asyncio.run(run())


def test_daemon_stop_is_serialized_with_auth_restart_worker(monkeypatch):
    async def run():
        machine, _transport = _mk_machine()
        profile = machine._codex_profiles.default
        events: list[str] = []

        async def inline(func, *args, **kwargs):
            return func(*args, **kwargs)

        def acquire(path):
            events.append(f"acquire:{path.name}")
            return 17

        def release(fd):
            events.append(f"release:{fd}")

        async def stop(_bin, _env):
            events.append("stop")
            return True

        monkeypatch.setattr(machine_module.asyncio, "to_thread", inline)
        monkeypatch.setattr(machine_module, "resolve_codex_bin", lambda: "/codex")
        monkeypatch.setattr(machine_module, "codex_env", lambda *_args: {})
        monkeypatch.setattr(
            machine_module, "acquire_daemon_restart_guard", acquire)
        monkeypatch.setattr(
            machine_module, "release_daemon_restart_guard", release)
        monkeypatch.setattr(
            machine._codex_daemon_for_profile(profile), "stop", stop)

        stopped, reason = await machine._stop_codex_code_daemons()

        assert stopped is True and reason is None
        assert events == [
            "acquire:codex-daemon-restart.json",
            "stop",
            "release:17",
        ]

    asyncio.run(run())


def test_running_codex_turn_blocks_desktop_without_changing_owner(monkeypatch):
    async def run():
        machine, _transport = _mk_machine()
        code = _mk_ctx("code-running", "code-running")
        code.engine = "codex"
        code.space = "code"
        code.state = "running"
        code.sdk = _Sdk()
        machine.sessions[code.key] = code

        async def unexpected():
            raise AssertionError("busy handoff must not stop the daemon")

        monkeypatch.setattr(
            machine, "_stop_codex_code_daemons", unexpected)
        result = await machine._handle_set_codex_control_surface(
            _command("desktop"))

        assert isinstance(result, tuple)
        assert isinstance(result[0], Error)
        assert result[0].code == "busy"
        assert isinstance(result[1], CodexControlSurfaceState)
        assert result[1].state == "remote"
        assert result[1].active == "remote"
        assert machine._codex_control_snapshot().remote_enabled is True
        assert code.key in machine.sessions
        assert code.sdk.disconnected is False

    asyncio.run(run())


def test_failed_context_release_is_retained_for_safe_retry(monkeypatch):
    async def run():
        machine, _transport = _mk_machine()
        code = _mk_ctx("code-retry", "code-retry")
        code.engine = "codex"
        code.space = "code"
        code.sdk = _RetryDisconnectSdk()
        machine.sessions[code.key] = code
        machine.focused_sid = code.key

        async def stopped():
            return True, None

        monkeypatch.setattr(machine, "_stop_codex_code_daemons", stopped)
        first = await machine._handle_set_codex_control_surface(
            _command("desktop"))

        assert isinstance(first, tuple)
        assert isinstance(first[0], Error)
        assert machine._codex_control_snapshot().state == "blocked"
        assert machine.sessions[code.key] is code
        assert machine.focused_sid == code.key

        second = await machine._handle_set_codex_control_surface(
            SetCodexControlSurface(
                target="desktop",
                cmd_id="switch-desktop-retry",
                client_id="client-1",
            ))

        assert isinstance(second, CodexControlSurfaceState)
        assert second.state == "desktop"
        assert code.key not in machine.sessions
        assert machine.focused_sid is None
        assert code.sdk.attempts == 2
        assert code.sdk.disconnected is True

    asyncio.run(run())


def test_interrupted_remote_acquire_recovers_to_retryable_block(monkeypatch):
    async def run():
        machine, _transport = _mk_machine()
        machine._codex_control_surface.begin("desktop")
        machine._codex_control_surface.ready("desktop")
        machine._codex_control_surface.begin("remote")

        async def stopped():
            return True, None

        monkeypatch.setattr(machine, "_stop_codex_code_daemons", stopped)
        await machine._reconcile_codex_control_surface()

        recovered = machine._codex_control_snapshot()
        assert recovered.active == "desktop"
        assert recovered.state == "blocked"
        assert recovered.target == "remote"

    asyncio.run(run())


def test_remote_handoff_requires_desktop_to_exit(monkeypatch):
    async def run():
        machine, _transport = _mk_machine()
        machine._codex_control_surface.begin("desktop")
        machine._codex_control_surface.ready("desktop")

        async def inline(func, *args, **kwargs):
            return func(*args, **kwargs)

        monkeypatch.setattr(machine_module.asyncio, "to_thread", inline)

        desktop = CodexDesktopScan(
            frozenset({ProcessIdentity(123, 456)}), True)
        monkeypatch.setattr(
            machine_module, "codex_desktop_processes",
            lambda _own: desktop,
        )
        blocked = await machine._handle_set_codex_control_surface(
            _command("remote"))
        assert isinstance(blocked, tuple)
        assert isinstance(blocked[0], Error)
        assert machine._codex_control_snapshot().state == "blocked"
        assert machine._codex_control_snapshot().active == "desktop"

        monkeypatch.setattr(
            machine_module, "codex_desktop_processes",
            lambda _own: CodexDesktopScan(frozenset(), True),
        )
        acquired = await machine._handle_set_codex_control_surface(
            SetCodexControlSurface(
                target="remote",
                cmd_id="switch-remote-2",
                client_id="client-1",
            ))
        assert isinstance(acquired, CodexControlSurfaceState)
        assert acquired.state == "remote"
        assert machine._codex_control_snapshot().remote_enabled is True

    asyncio.run(run())


def test_desktop_mode_switch_session_is_history_only(monkeypatch):
    async def run():
        machine, transport = _mk_machine()
        machine._codex_control_surface.begin("desktop")
        machine._codex_control_surface.ready("desktop")

        async def inline(func, *args, **kwargs):
            return func(*args, **kwargs)

        monkeypatch.setattr(machine_module.asyncio, "to_thread", inline)
        monkeypatch.setattr(
            machine, "_codex_cwd_for_wire", lambda _sid: "/tmp")
        monkeypatch.setattr(
            machine._work.for_engine("codex"),
            "get_by_session", lambda *_args, **_kwargs: None,
        )

        async def forbidden_spawn(**_kwargs):
            raise AssertionError("Desktop browse must not start app-server")

        monkeypatch.setattr(machine, "_spawn", forbidden_spawn)
        result = await machine._handle_switch_session(SimpleNamespace(
            session_id="thread-1",
            engine="codex",
            space="code",
            cmd_id="focus-1",
            client_id="client-1",
        ))

        assert isinstance(result, tuple)
        assert [event.type for event in result] == ["snapshot", "session_focus"]
        assert result[0].sid == result[1].sid == "thread-1"
        assert transport.sent[-2:] == list(result)

    asyncio.run(run())


def test_web_handoff_refocus_restores_metadata_before_ack_and_query(monkeypatch):
    async def run():
        machine, transport = _mk_machine()
        machine._codex_control_surface.begin("desktop")
        machine._codex_control_surface.ready("desktop")
        sid = "thread-restored"
        ctx = _mk_ctx(sid, sid)
        ctx.engine = "codex"
        ctx.space = "code"
        ctx.sdk = _Sdk()
        ctx.sdk.model = "test-model"
        ctx.sdk.effort = "high"
        ctx.sdk.service_tier = "default"
        ctx.sdk.approval = "never"
        ctx.sdk.permission_profile = ":workspace-write"
        ctx.sdk.web_search = "cached"
        spawned = []
        sent = []

        async def no_op(*_args):
            pass

        async def spawn(**kwargs):
            spawned.append(kwargs)
            machine.sessions[ctx.key] = ctx
            return ctx

        async def query(target, command):
            assert target is ctx
            assert machine._codex_remote_enabled()
            sent.append(command.prompt)

        ctx.sdk.activate_runtime_events = no_op
        monkeypatch.setattr(
            machine_module, "codex_desktop_processes",
            lambda _own: CodexDesktopScan(frozenset(), True),
        )
        monkeypatch.setattr(
            machine._work.for_engine("codex"),
            "get_by_session", lambda *_args, **_kwargs: None,
        )
        monkeypatch.setattr(machine, "_spawn", spawn)
        monkeypatch.setattr(machine, "_resolve_codex_session_effort", no_op)
        monkeypatch.setattr(machine, "_handle_immediate_query_unlocked", query)

        await machine._process_command(_command("remote"))
        # Ownership is machine-wide; only the browser knows which thread to
        # restore. It must issue a new focus rather than just enabling input.
        assert machine._codex_remote_enabled()
        assert sid not in machine.sessions
        transport.sent.clear()
        command = SwitchSession(
            session_id=sid, engine="codex", space="code",
            cmd_id="restore-focus", client_id="client-1",
        )
        await machine._process_command(command)

        assert len(spawned) == 1
        assert spawned[0]["resume_id"] == sid
        assert spawned[0]["engine"] == "codex"
        assert spawned[0]["space"] == "code"
        assert machine.focused_sid == sid
        assert isinstance(transport.sent[-1], CommandAck)
        assert transport.sent[-1].cmd_id == command.cmd_id
        assert [event.type for event in transport.sent[:3]] == [
            "replay_start", "replay_end", "snapshot",
        ]
        assert transport.sent[0].rebuild is True
        assert transport.sent[0].generation == machine.instance_id
        assert transport.sent[1].to_seq == 0
        metadata = {event.type: event for event in transport.sent[:-1]}
        assert "snapshot" in metadata and "session_focus" in metadata
        assert metadata["model"].model == "test-model"
        assert metadata["effort"].effort == "high"
        assert metadata["perm"].mode == "never"
        assert metadata["permission_profile"].profile == ":workspace-write"
        assert metadata["fast"].on is False
        assert metadata["state"].state == "idle"
        assert "error" not in metadata

        await machine._handle_query(Query(
            sid=sid, prompt="continue restored thread", msg_id="restored-query",
        ))
        assert sent == ["continue restored thread"]

        # A reliable retry must not rewind an already-progressed live stream.
        transport.sent.clear()
        await machine._process_command(command)
        assert not any(event.type == "replay_start" for event in transport.sent)
        assert isinstance(transport.sent[-1], CommandAck)
        assert len(spawned) == 1

    asyncio.run(run())


@pytest.mark.parametrize("wrong_space", [False, True])
def test_failed_refocus_returns_correlated_error_before_ack(
    monkeypatch, wrong_space,
):
    async def run():
        machine, transport = _mk_machine()
        command = SwitchSession(
            session_id="failed-restore", engine="codex", space="code",
            cmd_id="failed-focus", client_id="client-1",
        )
        monkeypatch.setattr(
            machine._work.for_engine("codex"), "get_by_session",
            lambda *_args, **_kwargs: (
                SimpleNamespace(work_id="work-1") if wrong_space else None),
        )

        async def failed_spawn(**_kwargs):
            assert not wrong_space
            return None

        monkeypatch.setattr(machine, "_spawn", failed_spawn)
        await machine._process_command(command)

        assert [event.type for event in transport.sent] == [
            "error", "command_ack",
        ]
        error = transport.sent[0]
        assert error.code == ("auth" if wrong_space else "cc_crash")
        assert error.sid == command.session_id
        assert error.request_id == command.cmd_id
        assert error.to == command.client_id
        assert command.session_id not in machine.sessions

    asyncio.run(run())


def test_desktop_mode_automatic_reads_never_start_app_server(monkeypatch):
    async def run():
        machine, _transport = _mk_machine()
        machine._codex_control_surface.begin("desktop")
        machine._codex_control_surface.ready("desktop")

        async def inline(func, *args, **kwargs):
            return func(*args, **kwargs)

        async def forbidden_rpc(*_args, **_kwargs):
            raise AssertionError("Desktop read must not start app-server")

        monkeypatch.setattr(machine_module.asyncio, "to_thread", inline)
        monkeypatch.setattr(
            machine_module, "list_codex_sessions", forbidden_rpc)
        monkeypatch.setattr(
            machine_module,
            "list_codex_sessions_local",
            lambda *_args, **_kwargs: [{
                "session_id": "thread-local",
                "summary": "Local thread",
                "first_prompt": "hello",
                "cwd": "/tmp",
                "last_modified": "1",
                "git_branch": None,
                "forked_from_id": None,
                "status": None,
                "tag": None,
            }],
        )
        monkeypatch.setattr(machine_module, "codex_catalog", forbidden_rpc)
        monkeypatch.setattr(
            machine_module, "cached_codex_catalog", lambda **_kwargs: [])
        monkeypatch.setattr(
            machine_module, "engine_capabilities", forbidden_rpc)

        listing = await machine._handle_list_sessions(SimpleNamespace(
            engine="codex",
            space="code",
            cmd_id="list-local",
            client_id="client-1",
        ))
        models = await machine._handle_get_models(SimpleNamespace(
            engine="codex",
            codex_profile_id=None,
            cmd_id="models-local",
            client_id="client-1",
        ))
        capabilities = await machine._handle_get_engine_capabilities(
            SimpleNamespace(
                engine="codex",
                space="code",
                cwd="/tmp",
                skills_only=False,
                codex_profile_id=None,
                cmd_id="capabilities-local",
                client_id="client-1",
            )
        )

        assert isinstance(listing, SessionList)
        assert [item.session_id for item in listing.sessions] == [
            "thread-local"]
        assert isinstance(models, Models)
        assert models.models == []
        assert isinstance(capabilities, EngineCapabilities)
        assert capabilities.items == []
        assert capabilities.notes

    asyncio.run(run())


def test_desktop_code_ownership_does_not_disable_codex_work(monkeypatch):
    async def run():
        machine, _transport = _mk_machine()
        machine._codex_control_surface.begin("desktop")
        machine._codex_control_surface.ready("desktop")
        model_probe_calls = 0
        capability_calls = 0

        async def catalog(**_kwargs):
            nonlocal model_probe_calls
            model_probe_calls += 1
            return [{
                "id": "work-model",
                "display_name": "Work model",
                "description": "",
                "efforts": ["medium"],
                "default_effort": "medium",
                "is_default": True,
            }]

        async def capabilities(*_args, **_kwargs):
            nonlocal capability_calls
            capability_calls += 1
            return [], [], []

        monkeypatch.setattr(machine_module, "codex_catalog", catalog)
        monkeypatch.setattr(machine_module, "engine_capabilities", capabilities)

        models = await machine._handle_get_models(SimpleNamespace(
            engine="codex",
            space="work",
            codex_profile_id=None,
            cmd_id="models-work",
            client_id="client-1",
        ))
        capabilities_result = await machine._handle_get_engine_capabilities(
            SimpleNamespace(
                engine="codex",
                space="work",
                cwd="/tmp",
                skills_only=False,
                codex_profile_id=None,
                cmd_id="capabilities-work",
                client_id="client-1",
            )
        )

        assert isinstance(models, Models)
        assert [item["id"] for item in models.models] == ["work-model"]
        assert isinstance(capabilities_result, EngineCapabilities)
        assert model_probe_calls == 1
        assert capability_calls == 1

    asyncio.run(run())


def test_desktop_local_catalog_never_falls_back_to_exact_rpc(monkeypatch):
    async def run():
        machine, _transport = _mk_machine()
        machine._codex_control_surface.begin("desktop")
        machine._codex_control_surface.ready("desktop")
        profile = machine._codex_profiles.default

        async def inline(func, *args, **kwargs):
            return func(*args, **kwargs)

        async def forbidden(*_args, **_kwargs):
            raise AssertionError("Desktop exact repair must not start app-server")

        monkeypatch.setattr(machine_module.asyncio, "to_thread", inline)
        monkeypatch.setattr(
            machine_module, "list_codex_sessions_local",
            lambda *_args, **_kwargs: [],
        )
        monkeypatch.setattr(
            machine_module, "codex_exact_catalog_rows",
            lambda *_args, **_kwargs: None,
        )
        monkeypatch.setattr(
            machine, "_codex_exact_catalog_rpc_rows", forbidden)
        monkeypatch.setattr(
            machine,
            "_codex_exact_catalog_candidates",
            lambda: {profile.id: {
                "missing-thread": {
                    "priority": 1,
                    "created_at": 1.0,
                    "hint_fresh": False,
                    "forked_from_id": None,
                },
            }},
        )

        rows, errors = await machine._read_codex_profile_catalog(
            local_only=True)

        assert rows == []
        assert errors == ()

    asyncio.run(run())


def test_desktop_mode_history_uses_rollout_without_official_rpc(monkeypatch):
    async def run():
        machine, _transport = _mk_machine()
        machine._codex_control_surface.begin("desktop")
        machine._codex_control_surface.ready("desktop")

        def watch(sid, **_kwargs):
            machine._watch[sid] = {"engine": "codex"}

        async def forbidden(*_args, **_kwargs):
            raise AssertionError("Desktop history must not use app-server")

        async def rollout(sid, **kwargs):
            return History(
                session_id=sid,
                revision=machine._history_revision(sid),
                generation=machine.instance_id,
                events=[],
                turns=[],
                detail=kwargs.get("detail", "summary"),
                has_more=False,
            )

        monkeypatch.setattr(machine, "_watch_session", watch)
        monkeypatch.setattr(
            machine, "_build_official_codex_history", forbidden)
        monkeypatch.setattr(machine, "_build_history", rollout)
        monkeypatch.setattr(
            machine, "_codex_terminal_snapshot", forbidden)

        history = await machine._build_requested_history(
            "thread-local",
            before="older",
            limit=4,
            cwd=None,
            detail="summary",
        )

        assert isinstance(history, History)
        assert history.session_id == "thread-local"
        assert machine._codex_rollout_history_active("thread-local")

    asyncio.run(run())


def test_desktop_mode_rejects_late_codex_query():
    async def run():
        machine, _transport = _mk_machine()
        code = _mk_ctx("code-late", "code-late")
        code.engine = "codex"
        code.space = "code"
        code.sdk = _Sdk()
        machine.sessions[code.key] = code
        machine._codex_control_surface.begin("desktop")
        machine._codex_control_surface.ready("desktop")

        result = await machine._handle_immediate_query(code, Query(
            sid=code.key,
            prompt="must not run",
            msg_id="late-query",
        ))

        assert isinstance(result, Error)
        assert result.code == "busy"
        assert code.state == "idle"

    asyncio.run(run())


def test_desktop_mode_rejects_deferred_query_and_takeover():
    async def run():
        machine, _transport = _mk_machine()
        code = _mk_ctx("code-late-control", "code-late-control")
        code.engine = "codex"
        code.space = "code"
        code.sdk = _Sdk()
        machine.sessions[code.key] = code
        machine._codex_control_surface.begin("desktop")
        machine._codex_control_surface.ready("desktop")

        queued = await machine._handle_query(Query(
            sid=code.key,
            prompt="must not queue",
            msg_id="late-queued-query",
            delivery="queue",
            cmd_id="late-queued-command",
            client_id="client-1",
        ))
        takeover = await machine._handle_takeover(SimpleNamespace(
            sid=code.key,
            cmd_id="late-takeover",
            client_id="client-1",
        ))

        assert isinstance(queued, Error) and queued.code == "busy"
        assert code.queued_queries == []
        assert isinstance(takeover, Error) and takeover.code == "busy"

    asyncio.run(run())


def test_desktop_mode_rejects_codex_code_sidebar_mutations(monkeypatch):
    async def run():
        machine, _transport = _mk_machine()
        machine._codex_control_surface.begin("desktop")
        machine._codex_control_surface.ready("desktop")
        profile = machine._codex_profiles.default

        async def inline(func, *args, **kwargs):
            return func(*args, **kwargs)

        async def is_codex(_sid):
            return True

        async def forbidden(*_args, **_kwargs):
            raise AssertionError("Desktop mutation must not start app-server")

        monkeypatch.setattr(machine_module.asyncio, "to_thread", inline)
        monkeypatch.setattr(machine, "_is_codex_session", is_codex)
        monkeypatch.setattr(
            machine, "_codex_target", lambda sid: (profile, sid))
        monkeypatch.setattr(
            machine._work.for_engine("codex"),
            "get_by_session", lambda *_args, **_kwargs: None,
        )
        monkeypatch.setattr(machine, "_codex_rpc_for_wire", forbidden)

        renamed = await machine._handle_rename_session(SimpleNamespace(
            session_id="thread-sidebar",
            title="new title",
            engine="codex",
            space="code",
            cmd_id="rename-desktop",
            client_id="client-1",
        ))
        deleted = await machine._handle_delete_session(SimpleNamespace(
            session_id="thread-sidebar",
            engine="codex",
            space="code",
            cmd_id="delete-desktop",
            client_id="client-1",
        ))
        pinned = await machine._handle_pin_session(SimpleNamespace(
            session_id="thread-sidebar",
            pinned=True,
            engine="codex",
            space="code",
            cmd_id="pin-desktop",
            client_id="client-1",
        ))

        assert isinstance(renamed, Error) and renamed.code == "busy"
        assert isinstance(deleted, Error) and deleted.code == "busy"
        assert isinstance(pinned, Error) and pinned.code == "busy"

    asyncio.run(run())
