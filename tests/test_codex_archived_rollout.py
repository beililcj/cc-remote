from __future__ import annotations

import json
import sqlite3

from cc_remote.wrapper import codex_sessions


def test_archived_rollout_still_supports_engine_and_cwd_lookup(tmp_path, monkeypatch):
    active = tmp_path / "sessions"
    archived = tmp_path / "archived_sessions"
    active.mkdir()
    archived.mkdir()
    session_id = "019f555d-archive-test"
    rollout = archived / f"rollout-2026-07-12-{session_id}.jsonl"
    rollout.write_text(json.dumps({
        "type": "session_meta",
        "payload": {"id": session_id, "cwd": "/repo/archived"},
    }) + "\n")
    monkeypatch.setattr(codex_sessions, "_ROOT", str(active))
    monkeypatch.setattr(codex_sessions, "_ARCHIVE_ROOT", str(archived))

    assert codex_sessions.codex_rollout_path(session_id) == str(rollout)
    assert codex_sessions.codex_session_cwd(session_id) == "/repo/archived"


def test_active_rollout_wins_if_both_stores_contain_same_id(tmp_path, monkeypatch):
    active = tmp_path / "sessions"
    archived = tmp_path / "archived_sessions"
    active.mkdir()
    archived.mkdir()
    session_id = "019f555d-duplicate-test"
    active_rollout = active / f"rollout-active-{session_id}.jsonl"
    archived_rollout = archived / f"rollout-archived-{session_id}.jsonl"
    for path, cwd in ((active_rollout, "/repo/active"),
                      (archived_rollout, "/repo/archived")):
        path.write_text(json.dumps({
            "type": "session_meta",
            "payload": {"id": session_id, "cwd": cwd},
        }) + "\n")
    monkeypatch.setattr(codex_sessions, "_ROOT", str(active))
    monkeypatch.setattr(codex_sessions, "_ARCHIVE_ROOT", str(archived))

    assert codex_sessions.codex_rollout_path(session_id) == str(active_rollout)
    assert codex_sessions.codex_session_cwd(session_id) == "/repo/active"


def test_codex_session_presence_uses_exact_state_db_and_preserves_uncertainty(
    tmp_path,
):
    home = tmp_path / ".codex"
    home.mkdir()
    db = home / "state_5.sqlite"
    with sqlite3.connect(db) as connection:
        connection.execute("CREATE TABLE threads (id TEXT PRIMARY KEY)")
        connection.execute("INSERT INTO threads(id) VALUES (?)", ("native-id",))

    assert codex_sessions.codex_session_presence(
        "native-id", codex_home=home) is True
    assert codex_sessions.codex_session_presence(
        "missing-id", codex_home=home) is False

    db.write_bytes(b"not sqlite")
    assert codex_sessions.codex_session_presence(
        "native-id", codex_home=home) is None


def test_exact_catalog_rows_restore_empty_preview_without_crossing_provider(
    tmp_path,
):
    home = tmp_path / ".codex"
    home.mkdir()
    (home / "config.toml").write_text(
        'model_provider = "openai"\n', encoding="utf-8")
    db = home / "state_5.sqlite"
    with sqlite3.connect(db) as connection:
        connection.execute(
            """CREATE TABLE threads (
                id TEXT PRIMARY KEY,
                cwd TEXT,
                name TEXT,
                preview TEXT,
                first_user_message TEXT,
                title TEXT,
                recency_at INTEGER,
                updated_at INTEGER,
                created_at INTEGER,
                git_branch TEXT,
                archived INTEGER,
                model_provider TEXT
            )"""
        )
        connection.executemany(
            """INSERT INTO threads VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )""",
            [
                (
                    "empty-preview-child", "/repo/stack", None, "", "", "",
                    20, 21, 19, "fork-fix", 0, "openai",
                ),
                (
                    "other-provider", "/repo/other", None, "secret", "secret",
                    "secret", 30, 30, 30, None, 0, "different-provider",
                ),
            ],
        )
    (home / "session_index.jsonl").write_text(
        json.dumps({
            "id": "empty-preview-child",
            "thread_name": "Renamed child",
            "updated_at": "2026-08-31T02:05:18Z",
        }) + "\n",
        encoding="utf-8",
    )

    rows = codex_sessions.codex_exact_catalog_rows(
        ["empty-preview-child", "other-provider"], codex_home=home)

    assert rows == [{
        "session_id": "empty-preview-child",
        "summary": "Renamed child",
        "first_prompt": None,
        "cwd": "/repo/stack",
        "last_modified": "21",
        "git_branch": "fork-fix",
        "forked_from_id": None,
        "status": None,
        "tag": None,
    }]


def test_exact_catalog_rows_bound_optional_text_on_minimal_schema(tmp_path):
    home = tmp_path / ".codex"
    home.mkdir()
    db = home / "state_5.sqlite"
    with sqlite3.connect(db) as connection:
        connection.execute(
            "CREATE TABLE threads (id TEXT PRIMARY KEY, preview TEXT)"
        )
        connection.execute(
            "INSERT INTO threads(id, preview) VALUES (?, ?)",
            ("bounded-preview", "x" * 10_000),
        )

    rows = codex_sessions.codex_exact_catalog_rows(
        ["bounded-preview"], codex_home=home)

    assert rows is not None and len(rows) == 1
    assert rows[0]["session_id"] == "bounded-preview"
    assert rows[0]["first_prompt"] == "x" * 2000
    assert rows[0]["cwd"] is None


def test_exact_catalog_old_schema_with_provider_preserves_uncertainty(tmp_path):
    home = tmp_path / ".codex"
    home.mkdir()
    (home / "config.toml").write_text(
        'model_provider = "openai"\n', encoding="utf-8")
    db = home / "state_5.sqlite"
    with sqlite3.connect(db) as connection:
        connection.execute(
            "CREATE TABLE threads (id TEXT PRIMARY KEY, preview TEXT)"
        )
        connection.execute(
            "INSERT INTO threads(id, preview) VALUES (?, ?)",
            ("old-schema-child", "hidden fork"),
        )

    assert codex_sessions.codex_exact_catalog_rows(
        ["old-schema-child"], codex_home=home) is None


def test_local_catalog_lists_active_and_archived_without_rpc(tmp_path):
    home = tmp_path / ".codex"
    home.mkdir()
    (home / "config.toml").write_text(
        'model_provider = "openai"\n', encoding="utf-8")
    with sqlite3.connect(home / "state_5.sqlite") as db:
        db.execute(
            """CREATE TABLE threads (
                id TEXT PRIMARY KEY,
                cwd TEXT,
                name TEXT,
                preview TEXT,
                updated_at INTEGER,
                archived INTEGER,
                model_provider TEXT,
                source TEXT
            )"""
        )
        db.executemany(
            "INSERT INTO threads VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    "active", "/repo/a", "Active", "hello", 20, 0,
                    "openai", "vscode",
                ),
                (
                    "archived", "/repo/b", None, "old", 10, 1,
                    "openai", "cli",
                ),
                (
                    "foreign", "/repo/x", "Secret", "no", 30, 0,
                    "other", "vscode",
                ),
            ],
        )

    rows = codex_sessions.list_codex_sessions_local(10, codex_home=home)

    assert rows is not None
    assert [row["session_id"] for row in rows] == ["active", "archived"]
    assert rows[0]["summary"] == "Active"
    assert rows[1]["tag"] == "archived"


def test_local_catalog_uses_latest_session_index_title(tmp_path):
    home = tmp_path / ".codex"
    home.mkdir()
    with sqlite3.connect(home / "state_5.sqlite") as db:
        db.execute(
            """CREATE TABLE threads (
                id TEXT PRIMARY KEY,
                cwd TEXT,
                name TEXT,
                first_user_message TEXT,
                title TEXT,
                updated_at INTEGER,
                archived INTEGER,
                source TEXT
            )"""
        )
        db.execute(
            "INSERT INTO threads VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "microduck", "/repo/lunzu", None,
                "搜一下microduck开源项目", "搜一下microduck开源项目",
                20, 0, "vscode",
            ),
        )
    entries = [
        {
            "id": "microduck",
            "thread_name": "最初的自动标题",
            "updated_at": "2026-08-31T02:05:13Z",
        },
        "not-json",
        {
            "id": [],
            "thread_name": "invalid id",
            "updated_at": "2026-08-31T02:05:17Z",
        },
        {
            "id": "microduck",
            "thread_name": "  microduck开源项目  ",
            "updated_at": "2026-08-31T02:05:18Z",
        },
    ]
    (home / "session_index.jsonl").write_text(
        "\n".join(
            value if isinstance(value, str) else json.dumps(value)
            for value in entries
        ),
        encoding="utf-8",
    )

    rows = codex_sessions.list_codex_sessions_local(10, codex_home=home)

    assert rows is not None and len(rows) == 1
    assert rows[0]["summary"] == "microduck开源项目"
    assert rows[0]["first_prompt"] == "搜一下microduck开源项目"


def test_local_catalog_scopes_session_index_to_selected_codex_home(tmp_path):
    homes = [tmp_path / "one", tmp_path / "two"]
    for home, title in zip(homes, ("First profile", "Second profile")):
        home.mkdir()
        with sqlite3.connect(home / "state_5.sqlite") as db:
            db.execute(
                """CREATE TABLE threads (
                    id TEXT PRIMARY KEY,
                    preview TEXT,
                    updated_at INTEGER,
                    archived INTEGER,
                    source TEXT
                )"""
            )
            db.execute(
                "INSERT INTO threads VALUES (?, ?, ?, ?, ?)",
                ("same-native-id", "prompt", 1, 0, "cli"),
            )
        (home / "session_index.jsonl").write_text(
            json.dumps({
                "id": "same-native-id",
                "thread_name": title,
                "updated_at": "2026-08-31T02:05:18Z",
            }) + "\n",
            encoding="utf-8",
        )

    first = codex_sessions.list_codex_sessions_local(
        10, codex_home=homes[0])
    second = codex_sessions.list_codex_sessions_local(
        10, codex_home=homes[1])

    assert first is not None and first[0]["summary"] == "First profile"
    assert second is not None and second[0]["summary"] == "Second profile"


def test_local_catalog_orders_by_newest_available_timestamp(tmp_path):
    home = tmp_path / ".codex"
    home.mkdir()
    with sqlite3.connect(home / "state_5.sqlite") as db:
        db.execute(
            """CREATE TABLE threads (
                id TEXT PRIMARY KEY,
                recency_at INTEGER,
                updated_at INTEGER,
                archived INTEGER,
                source TEXT
            )"""
        )
        db.executemany(
            "INSERT INTO threads VALUES (?, ?, ?, ?, ?)",
            [
                ("newest-update", 1, 100, 0, "vscode"),
                ("newest-recency", 50, 50, 0, "cli"),
            ],
        )

    rows = codex_sessions.list_codex_sessions_local(10, codex_home=home)

    assert rows is not None
    assert [row["session_id"] for row in rows] == [
        "newest-update", "newest-recency",
    ]


def test_local_catalog_filters_noninteractive_threads_before_limit(tmp_path):
    home = tmp_path / ".codex"
    home.mkdir()
    with sqlite3.connect(home / "state_5.sqlite") as db:
        db.execute(
            """CREATE TABLE threads (
                id TEXT PRIMARY KEY,
                cwd TEXT,
                preview TEXT,
                updated_at INTEGER,
                archived INTEGER,
                source TEXT
            )"""
        )
        db.executemany(
            "INSERT INTO threads VALUES (?, ?, ?, ?, ?, ?)",
            [
                (
                    f"guardian-{index}", "/repo/internal", "hidden",
                    100 + index, 0, '{"subagent":{"other":"guardian"}}',
                )
                for index in range(5)
            ] + [
                ("interactive", "/repo/user", "visible", 1, 0, "vscode"),
                ("exec", "/repo/exec", "hidden", 200, 0, "exec"),
            ],
        )

    rows = codex_sessions.list_codex_sessions_local(1, codex_home=home)

    assert rows is not None
    assert [row["session_id"] for row in rows] == ["interactive"]
    assert {row["cwd"] for row in rows} == {"/repo/user"}


def test_local_catalog_fails_closed_without_source_column(tmp_path):
    home = tmp_path / ".codex"
    home.mkdir()
    with sqlite3.connect(home / "state_5.sqlite") as db:
        db.execute(
            "CREATE TABLE threads (id TEXT PRIMARY KEY, archived INTEGER)"
        )
        db.execute("INSERT INTO threads VALUES (?, ?)", ("unknown", 0))

    assert codex_sessions.list_codex_sessions_local(
        10, codex_home=home) is None
