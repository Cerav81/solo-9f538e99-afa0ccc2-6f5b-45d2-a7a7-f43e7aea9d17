"""SQLite 连接与建表。

主库文件与副本文件完全独立：
- 主库 main_state 保存当前生效的检修状态，change_log 保存每个提交的逐设备变更，
  commit_seq 保存单调递增的提交号。
- 副本 read_index 是按提交顺序回放出来的读索引（状态/撤销标记），
  replica_progress 保存最近一次完整落盘的提交号，重启后从它之后接续。
"""
from __future__ import annotations

import sqlite3
from typing import Iterator

from .config import get_paths


def connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, check_same_thread=False, timeout=30.0)
    conn.row_factory = sqlite3.Row
    # WAL：查询/回放可以与写入并发；busy_timeout 兜底写锁等待。
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


_PRIMARY_DDL = """
CREATE TABLE IF NOT EXISTS main_state (
    device_id     INTEGER PRIMARY KEY,
    status        TEXT NOT NULL,
    updated_seq   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS change_log (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    seq           INTEGER NOT NULL,
    device_id     INTEGER NOT NULL,
    op            TEXT NOT NULL CHECK (op IN ('register', 'correct', 'revoke')),
    old_status    TEXT,
    new_status    TEXT
);
CREATE INDEX IF NOT EXISTS idx_change_log_seq ON change_log(seq, id);
CREATE INDEX IF NOT EXISTS idx_change_log_device_seq
    ON change_log(device_id, seq, id);

CREATE TABLE IF NOT EXISTS commit_seq (
    id      INTEGER PRIMARY KEY CHECK (id = 1),
    next_seq INTEGER NOT NULL
);
INSERT OR IGNORE INTO commit_seq (id, next_seq) VALUES (1, 1);
"""

_REPLICA_DDL = """
CREATE TABLE IF NOT EXISTS read_index (
    device_id     INTEGER PRIMARY KEY,
    status        TEXT,            -- 撤销标记为 NULL（is_revoked=1）
    is_revoked    INTEGER NOT NULL DEFAULT 0,
    updated_seq   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS replica_progress (
    id            INTEGER PRIMARY KEY CHECK (id = 1),
    last_seq      INTEGER NOT NULL
);
INSERT OR IGNORE INTO replica_progress (id, last_seq) VALUES (1, 0);

CREATE TABLE IF NOT EXISTS replica_fault (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    fault_seq  INTEGER NOT NULL
);

-- 编号驱动的幂等推进轮次（回执主记录）。HTTP 与 CLI 共用本文件，
-- 因此换入口、旧卷重启后仍可凭编号查到/续跑同一轮。
CREATE TABLE IF NOT EXISTS replay_run (
    run_key        TEXT PRIMARY KEY,   -- 归一化编号
    id_raw         TEXT,               -- 首次入参编号的 JSON 原值（回执原样回显）
    max_commits    INTEGER NOT NULL,   -- 首次上限（同号沿用）
    start_seq      INTEGER NOT NULL,   -- 建轮时最近完整提交号
    primary_head   INTEGER NOT NULL,   -- 首次调用时的主库末号（同号沿用）
    fault_cursor   INTEGER NOT NULL DEFAULT 0, -- 建轮时故障事件游标
    status         TEXT NOT NULL,      -- running | finished | blocked
    finished       INTEGER NOT NULL DEFAULT 0, -- 是否已结束（回执冻结）
    blocked_seq    INTEGER,            -- 已确定的拦截号
    crash_at       INTEGER,
    receipt_json   TEXT,               -- 结束时冻结的原回执
    created_at     TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at     TEXT NOT NULL DEFAULT (datetime('now'))
);

-- 每轮各笔提交的实读/暂存条数与结果（与落盘同事务写入，崩溃不丢）。
CREATE TABLE IF NOT EXISTS replay_run_commit (
    run_key      TEXT NOT NULL,
    seq          INTEGER NOT NULL,
    pos          INTEGER NOT NULL DEFAULT 0,
    read_rows    INTEGER NOT NULL DEFAULT 0,  -- 自主库 change_log 实读条数
    staged_rows  INTEGER NOT NULL DEFAULT 0,  -- 写入暂存的条数
    total_rows   INTEGER NOT NULL DEFAULT 0,
    outcome      TEXT NOT NULL,               -- persisted | blocked | skipped
    PRIMARY KEY (run_key, seq)
);

-- 限长暂存：每个 stage_key 同一时刻只暂存一笔当笔正文。
CREATE TABLE IF NOT EXISTS replay_stage (
    stage_key  TEXT NOT NULL,
    seq        INTEGER NOT NULL,
    pos        INTEGER NOT NULL,
    device_id  INTEGER NOT NULL,
    op         TEXT NOT NULL,
    old_status TEXT,
    new_status TEXT,
    PRIMARY KEY (stage_key, seq, pos)
);

-- 暂存正文是否已完整读完（完整后重试直接用暂存，不再读主库）。
CREATE TABLE IF NOT EXISTS replay_stage_meta (
    stage_key  TEXT PRIMARY KEY,
    seq        INTEGER NOT NULL,
    total_rows INTEGER NOT NULL DEFAULT 0,
    complete   INTEGER NOT NULL DEFAULT 0
);

-- 故障“设入/清除”事件流水：即使在停读窗口内设入后又清除，
-- 本轮仍可据此确定拦截号。
CREATE TABLE IF NOT EXISTS replica_fault_event (
    event_id   INTEGER PRIMARY KEY AUTOINCREMENT,
    fault_seq  INTEGER NOT NULL DEFAULT 0,
    kind       TEXT NOT NULL,                  -- arm | clear
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);
"""


def init_primary(db_path: str | None = None) -> sqlite3.Connection:
    db_path = db_path or get_paths().primary
    conn = connect(db_path)
    conn.executescript(_PRIMARY_DDL)
    conn.commit()
    return conn


def init_replica(db_path: str | None = None) -> sqlite3.Connection:
    db_path = db_path or get_paths().replica
    conn = connect(db_path)
    conn.executescript(_REPLICA_DDL)
    conn.commit()
    return conn


def get_connections() -> Iterator[tuple[sqlite3.Connection, sqlite3.Connection]]:
    """FastAPI 依赖：每个请求拿到各自的连接（进程内共享，配合 busy_timeout）。"""
    from .state import state

    yield state.primary, state.replica
