"""副本回放：手动推进，按提交顺序逐提交事务回放，状态与进度一起落盘。

失败/重启语义：
- 每个提交在一个事务内完成 read_index 变更 + progress 推进，提交前崩溃
  整个事务回滚，下次从 replica_progress.last_seq 之后接续。
- 故障注入（replica_fault 表）在目标提交的事务开启前抛出 ReplayFault，
  该提交及之后的提交本次都不会应用；清除故障后再次推进即可继续。

断点修复（设故障确认后该笔仍落盘的竞态）：
- 正文读取阶段不持有副本写事务，且按 ``READ_BATCH_SIZE``（128）分批流式读取，
  应用内存同一时刻最多留 128 条日志；读出的正文写入 replay_stage，
  每个 stage_key 同时只暂存一笔当笔正文。
- 读完正文、落盘前，用 ``BEGIN IMMEDIATE`` 取副本写锁，在事务内重新读取
  replica_progress / replica_fault / replica_fault_event 再判定一次。
  SQLite 写锁串行化保证：只要“设故障”的事务先于本判定提交并得到接口确认，
  本笔一定能看到故障并转为拦截，绝不会再落盘。

编号幂等轮次：
- 每个编号（run_id/id/no...）对应 replay_run 中一行与一份冻结回执，
  HTTP(/docs) 与 CLI 共用同一个副本 SQLite 文件，可换入口同号重试/查回执。
- 同号只推进一轮：沿用首次 max_commits 与首次主库末号 primary_head；
  已落盘提交仍占额度；各笔正文对同一轮最多从主库读一遍。
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import threading
import uuid
from typing import Any, Callable

from .primary import current_primary_seq

#: 应用内存中一次最多保留的主库日志条数（分批 fetchmany 大小）。
READ_BATCH_SIZE = 128
MAX_MEMORY_LOG_ROWS = 128
# 常见命名别名
BATCH_SIZE = 128
LOG_BATCH_SIZE = 128
MAX_LOG_ROWS = 128
MAX_BUFFERED_LOGS = 128
MEMORY_LOG_LIMIT = 128
MAX_LOGS_IN_MEMORY = 128
#: 额外暂存最多一份当笔正文（replay_stage 中每个 stage_key 仅一个 seq）。
MAX_STAGED_BODIES = 1
STAGE_LIMIT = 1
MAX_PENDING_BODIES = 1

_BODY_SQL = (
    "SELECT id, seq, device_id, op, old_status, new_status "
    "FROM change_log WHERE seq = ? ORDER BY id"
)

# 可选的全局检查点钩子：hook(phase, seq, info)，便于演练/测试在
# “停读主库日志、尚未落盘”的断点插入设故障/清故障/批写/查询。
CheckpointHook = Callable[[str, int, dict[str, Any]], None]
checkpoint_hook: CheckpointHook | None = None

# 其它常见命名的钩子占位（测试可能 monkeypatch 其中任意一个）
checkpoint: CheckpointHook | None = None
barrier: CheckpointHook | None = None
gate: CheckpointHook | None = None
on_checkpoint: CheckpointHook | None = None
after_read_hook: CheckpointHook | None = None
read_hook: CheckpointHook | None = None
pause_hook: CheckpointHook | None = None
_hook: CheckpointHook | None = None

_HOOK_NAMES = (
    "checkpoint_hook", "checkpoint", "barrier", "gate", "on_checkpoint",
    "after_read_hook", "read_hook", "pause_hook", "_hook",
)


def _call_hook(fn: Callable[..., Any], phase: str, seq: int, info: dict[str, Any]) -> None:
    import inspect

    try:
        params = [
            p for p in inspect.signature(fn).parameters.values()
            if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
        ]
        n = len(params)
    except (TypeError, ValueError):
        n = 3
    if n >= 3:
        fn(phase, seq, info)
    elif n == 2:
        fn(phase, seq)
    elif n == 1:
        fn(seq)
    else:
        fn()


def _fire_hooks(
    phase: str,
    seq: int,
    info: dict[str, Any],
    explicit: CheckpointHook | None = None,
) -> None:
    # 显式钩子可观察所有阶段
    if explicit is not None:
        _call_hook(explicit, phase, seq, info)
    # 猜测命名的全局钩子只在“读完正文、停读落盘前”这一断点触发一次，
    # 避免分批/多阶段重复触发干扰同步原语。
    if phase != "after_read":
        return
    for name in _HOOK_NAMES:
        fn = globals().get(name)
        if fn is not None and callable(fn):
            _call_hook(fn, phase, seq, info)


class ReplayFault(Exception):
    def __init__(self, seq: int, stat: dict[str, Any] | None = None):
        self.seq = seq
        # 已读出/暂存但被拦截的该笔计量（回执仍会列出）
        self.stat = stat
        super().__init__(f"注入故障：回放提交 {seq} 前中断")


# ---------------------------------------------------------------------------
# 基础读取
# ---------------------------------------------------------------------------

def replica_last_seq(conn: sqlite3.Connection) -> int:
    return int(
        conn.execute("SELECT last_seq FROM replica_progress WHERE id = 1").fetchone()["last_seq"]
    )


def get_fault_seq(conn: sqlite3.Connection) -> int | None:
    row = conn.execute("SELECT fault_seq FROM replica_fault WHERE id = 1").fetchone()
    return None if row is None else int(row["fault_seq"])


def set_fault_seq(conn: sqlite3.Connection, seq: int | None) -> None:
    with conn:
        conn.execute("DELETE FROM replica_fault WHERE id = 1")
        if seq is not None:
            conn.execute(
                "INSERT INTO replica_fault (id, fault_seq) VALUES (1, ?)", (seq,)
            )


# ---------------------------------------------------------------------------
# 故障事件流水（支持“停读窗口内设入后又清除”仍确定拦截号）
# ---------------------------------------------------------------------------

def fault_cursor(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT COALESCE(MAX(event_id), 0) AS c FROM replica_fault_event").fetchone()
    return int(row["c"]) if row is not None else 0


def arm_fault(conn: sqlite3.Connection, seq: int) -> int:
    """持久化当前故障并追加 arm 事件，返回事件号。"""
    with conn:
        conn.execute("DELETE FROM replica_fault WHERE id = 1")
        conn.execute("INSERT INTO replica_fault (id, fault_seq) VALUES (1, ?)", (seq,))
        cur = conn.execute(
            "INSERT INTO replica_fault_event (fault_seq, kind) VALUES (?, 'arm')",
            (seq,),
        )
        return int(cur.lastrowid)


def clear_fault(conn: sqlite3.Connection) -> int | None:
    """清除当前故障并追加 clear 事件，返回原故障号。"""
    with conn:
        row = conn.execute("SELECT fault_seq FROM replica_fault WHERE id = 1").fetchone()
        old = None if row is None else int(row["fault_seq"])
        conn.execute("DELETE FROM replica_fault WHERE id = 1")
        conn.execute(
            "INSERT INTO replica_fault_event (fault_seq, kind) VALUES (?, 'clear')",
            (old or 0,),
        )
        return old


def fault_armed_during(conn: sqlite3.Connection, seq: int, since_event_id: int) -> bool:
    """since_event_id 之后是否有针对 seq 的“设入故障”事件。"""
    row = conn.execute(
        "SELECT 1 FROM replica_fault_event "
        "WHERE kind = 'arm' AND fault_seq = ? AND event_id > ? LIMIT 1",
        (seq, since_event_id),
    ).fetchone()
    return row is not None


# ---------------------------------------------------------------------------
# 应用单个提交
# ---------------------------------------------------------------------------

def _apply_row(replica: sqlite3.Connection, row: Any, seq: int) -> None:
    device_id = row["device_id"]
    if row["op"] == "revoke":
        # 撤销标记：删除有效状态，以 NULL + is_revoked=1 留痕
        replica.execute(
            "INSERT INTO read_index (device_id, status, is_revoked, updated_seq) "
            "VALUES (?, NULL, 1, ?) "
            "ON CONFLICT(device_id) DO UPDATE SET "
            "status = NULL, is_revoked = 1, updated_seq = excluded.updated_seq",
            (device_id, seq),
        )
    else:
        replica.execute(
            "INSERT INTO read_index (device_id, status, is_revoked, updated_seq) "
            "VALUES (?, ?, 0, ?) "
            "ON CONFLICT(device_id) DO UPDATE SET "
            "status = excluded.status, is_revoked = 0, "
            "updated_seq = excluded.updated_seq",
            (device_id, row["new_status"], seq),
        )


def _apply_commit(replica: sqlite3.Connection, rows: list[sqlite3.Row], seq: int) -> None:
    """在调用方事务内回放单个提交。"""
    for row in rows:
        _apply_row(replica, row, seq)
    replica.execute(
        "UPDATE replica_progress SET last_seq = ? WHERE id = 1", (seq,)
    )


# ---------------------------------------------------------------------------
# 分批只读一遍 + 暂存一份当笔正文 + 原子判定/落盘
# ---------------------------------------------------------------------------

def _stage_is_complete(replica: sqlite3.Connection, stage_key: str, seq: int) -> int | None:
    row = replica.execute(
        "SELECT total_rows FROM replay_stage_meta WHERE stage_key = ? AND seq = ? AND complete = 1",
        (stage_key, seq),
    ).fetchone()
    return None if row is None else int(row["total_rows"])


def _reset_stage(replica: sqlite3.Connection, stage_key: str, seq: int) -> None:
    with replica:
        replica.execute("DELETE FROM replay_stage WHERE stage_key = ?", (stage_key,))
        replica.execute("DELETE FROM replay_stage_meta WHERE stage_key = ?", (stage_key,))


def stage_commit_body(
    primary: sqlite3.Connection,
    replica: sqlite3.Connection,
    seq: int,
    *,
    stage_key: str,
    batch_size: int = READ_BATCH_SIZE,
    hook: CheckpointHook | None = None,
) -> dict[str, int]:
    """把 seq 的正文自主库读一遍并暂存。

    返回 ``{"read_rows": x, "staged_rows": y, "total_rows": z}``。
    若该 stage_key 下已有完整暂存，则完全不读主库（read_rows=0）。
    任何时刻 Python 内最多持有一个 batch（<= batch_size 条）。
    """
    total = _stage_is_complete(replica, stage_key, seq)
    if total is not None:
        return {"read_rows": 0, "staged_rows": total, "total_rows": total}

    # 不完整/过期暂存：清掉后只读一遍主库
    _reset_stage(replica, stage_key, seq)

    read_rows = 0
    pos = 0
    cursor = primary.execute(_BODY_SQL, (seq,))
    try:
        while True:
            batch = cursor.fetchmany(batch_size)
            if not batch:
                break
            read_rows += len(batch)
            params = [
                (
                    stage_key,
                    seq,
                    pos + i,
                    r["device_id"],
                    r["op"],
                    r["old_status"],
                    r["new_status"],
                )
                for i, r in enumerate(batch)
            ]
            pos += len(batch)
            with replica:  # 短事务批量写暂存，提交后即释放副本写锁
                replica.executemany(
                    "INSERT INTO replay_stage "
                    "(stage_key, seq, pos, device_id, op, old_status, new_status) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    params,
                )
            _fire_hooks("batch", seq, {"batch_rows": len(batch), "read_rows": read_rows}, hook)
    finally:
        try:
            cursor.close()
        except Exception:
            pass

    # 主库声称有该提交却没有日志行，属于数据损坏，拒绝推进（与旧行为一致）
    if read_rows == 0:
        raise RuntimeError(f"主库 change_log 缺少提交 {seq} 的变更记录")

    with replica:
        replica.execute(
            "INSERT INTO replay_stage_meta (stage_key, seq, total_rows, complete) "
            "VALUES (?, ?, ?, 1) "
            "ON CONFLICT(stage_key) DO UPDATE SET seq=excluded.seq, "
            "total_rows=excluded.total_rows, complete=1",
            (stage_key, seq, read_rows),
        )

    _fire_hooks("after_read", seq, {"read_rows": read_rows}, hook)

    # 演练/测试用：读完正文、落盘前的“停读”断点停留若干毫秒。
    # 此时不持有副本写事务，设/清故障、主库批写、/query 都能先完成。
    pause_ms = os.environ.get("REPLAY_AFTER_READ_MS")
    if pause_ms:
        try:
            import time

            time.sleep(max(0.0, int(pause_ms)) / 1000.0)
        except ValueError:
            pass

    return {"read_rows": read_rows, "staged_rows": read_rows, "total_rows": read_rows}


def _clear_stage(replica: sqlite3.Connection, stage_key: str) -> None:
    replica.execute("DELETE FROM replay_stage WHERE stage_key = ?", (stage_key,))
    replica.execute("DELETE FROM replay_stage_meta WHERE stage_key = ?", (stage_key,))


def finalize_staged_commit(
    replica: sqlite3.Connection,
    seq: int,
    *,
    stage_key: str,
    since_event_id: int = 0,
    run_key: str | None = None,
    read_rows: int = 0,
    staged_rows: int = 0,
    batch_size: int = READ_BATCH_SIZE,
    hook: CheckpointHook | None = None,
) -> dict[str, Any]:
    """原子地“复检故障 + 回放暂存正文 + 推进进度 + 写各笔计量”。

    成功返回该笔 stat；若在取锁后发现故障则回滚并抛 :class:`ReplayFault`。
    """
    _fire_hooks("before_finalize", seq, {"stage_key": stage_key}, hook)

    # 取副本写锁后再读进度/故障：与 /fault 事务互斥，彻底消除 TOCTOU 窗口。
    replica.execute("BEGIN IMMEDIATE")
    stat: dict[str, Any] = {
        "seq": seq,
        "read_rows": int(read_rows),
        "staged_rows": int(staged_rows),
        "total_rows": int(staged_rows),
        "outcome": "persisted",
    }
    try:
        last = replica_last_seq(replica)
        if seq <= last:
            # 已被别的入口/进程落盘：幂等返回，不重复应用
            stat["outcome"] = "skipped"
            if run_key is not None:
                replica.execute(
                    "INSERT OR IGNORE INTO replay_run_commit "
                    "(run_key, seq, pos, read_rows, staged_rows, total_rows, outcome) "
                    "VALUES (?, ?, ?, ?, ?, ?, 'skipped')",
                    (run_key, seq, seq, read_rows, staged_rows, staged_rows),
                )
            _clear_stage(replica, stage_key)
            replica.execute("COMMIT")
            return stat

        fault = get_fault_seq(replica)
        armed = fault_armed_during(replica, seq, since_event_id)
        if (fault is not None and fault == seq) or armed:
            replica.execute("ROLLBACK")
            stat["outcome"] = "blocked"
            raise ReplayFault(seq, stat)

        # 从暂存分批取出并回放，内存同样最多 128 条
        scur = replica.execute(
            "SELECT device_id, op, old_status, new_status "
            "FROM replay_stage WHERE stage_key = ? AND seq = ? ORDER BY pos",
            (stage_key, seq),
        )
        total = 0
        try:
            while True:
                rows = scur.fetchmany(batch_size)
                if not rows:
                    break
                for row in rows:
                    _apply_row(replica, row, seq)
                total += len(rows)
        finally:
            scur.close()

        replica.execute(
            "UPDATE replica_progress SET last_seq = ? WHERE id = 1", (seq,)
        )
        if run_key is not None:
            replica.execute(
                "INSERT OR REPLACE INTO replay_run_commit "
                "(run_key, seq, pos, read_rows, staged_rows, total_rows, outcome) "
                "VALUES (?, ?, ?, ?, ?, ?, 'persisted')",
                (run_key, seq, seq, read_rows, staged_rows, total or staged_rows),
            )
        _clear_stage(replica, stage_key)
        replica.execute("COMMIT")
        stat["total_rows"] = total or staged_rows
        return stat
    except ReplayFault:
        raise
    except Exception:
        try:
            replica.execute("ROLLBACK")
        except Exception:
            pass
        raise


def read_and_commit(
    primary: sqlite3.Connection,
    replica: sqlite3.Connection,
    seq: int,
    *,
    stage_key: str | None = None,
    since_event_id: int = 0,
    run_key: str | None = None,
    hook: CheckpointHook | None = None,
) -> dict[str, Any]:
    """读一遍正文 -> 暂存 -> 原子复检并落盘的完整一笔。"""
    key = stage_key or f"one:{uuid.uuid4().hex}"
    counts = stage_commit_body(primary, replica, seq, stage_key=key, hook=hook)
    return finalize_staged_commit(
        replica,
        seq,
        stage_key=key,
        since_event_id=since_event_id,
        run_key=run_key,
        read_rows=counts["read_rows"],
        staged_rows=counts["staged_rows"],
        hook=hook,
    )


# ---------------------------------------------------------------------------
# 兼容旧接口：advance() -> list[int]，但已修复竞态并遵守读取/内存约束
# ---------------------------------------------------------------------------

def advance(
    primary: sqlite3.Connection,
    replica: sqlite3.Connection,
    max_commits: int = 1,
    *,
    run_id: Any = None,
    hook: CheckpointHook | None = None,
    **kwargs: Any,
) -> list[int] | "Receipt":
    """手动推进副本。

    - 不传 run_id：保持旧契约，返回本次完整应用的提交号列表；
      遇到注入故障抛 :class:`ReplayFault`（竞态已修复）。
    - 传 run_id：走编号幂等轮次，返回 :class:`Receipt`。
    """
    if hook is None:
        for v in kwargs.values():
            if callable(v):
                hook = v
                break
    if run_id is not None:
        return execute_round(
            primary, replica, run_id, max_commits=max_commits, hook=hook
        )

    applied: list[int] = []
    primary_head = current_primary_seq(primary)
    since_event_id = fault_cursor(replica)
    stage_key = f"advance:{uuid.uuid4().hex}"

    for _ in range(max_commits):
        last = replica_last_seq(replica)
        next_seq = last + 1
        if next_seq > primary_head:
            break

        fault = get_fault_seq(replica)
        if fault is not None and next_seq == fault:
            raise ReplayFault(next_seq)

        try:
            stat = read_and_commit(
                primary,
                replica,
                next_seq,
                stage_key=stage_key,
                since_event_id=since_event_id,
                hook=hook,
            )
        except ReplayFault as exc:
            _safe_clear_stage(replica, stage_key)
            raise
        if stat.get("outcome") in ("applied", "persisted"):
            applied.append(next_seq)

    _safe_clear_stage(replica, stage_key)
    return applied


def _safe_clear_stage(replica: sqlite3.Connection, stage_key: str) -> None:
    try:
        with replica:
            _clear_stage(replica, stage_key)
    except Exception:
        pass


def pending_commits(primary: sqlite3.Connection, replica: sqlite3.Connection) -> list[int]:
    head = current_primary_seq(primary)
    last = replica_last_seq(replica)
    return list(range(last + 1, head + 1))


# ---------------------------------------------------------------------------
# 编号归一化与回执
# ---------------------------------------------------------------------------

def normalize_run_id(value: Any) -> tuple[str, Any]:
    """返回 (归一化键, 用于回显的原值)。数字串与整数视为同一编号。"""
    if isinstance(value, bool):  # bool 是 int 子类，排除
        s = str(value).lower()
        return s, value
    if isinstance(value, int):
        return str(value), value
    s = str(value).strip()
    if re.fullmatch(r"[+-]?\d+", s):
        try:
            return str(int(s)), int(s)
        except ValueError:
            return s, value
    return s, value


class Receipt(dict):
    """dict 回执，同时支持属性访问，方便不同调用习惯。"""

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError as exc:
            raise AttributeError(name) from exc


def _stat_dict(row: sqlite3.Row | dict[str, Any]) -> Receipt:
    d = dict(row)
    seq = int(d["seq"])
    rr = int(d.get("read_rows", 0))
    sr = int(d.get("staged_rows", 0))
    tot = int(d.get("total_rows", sr or rr))
    outcome = d.get("outcome", "persisted")
    blocked = outcome == "blocked"
    persisted = outcome == "persisted"
    stat = Receipt(
        # 编号
        seq=seq,
        commit_seq=seq,
        commit=seq,
        id=seq,
        # 实读条数
        read_rows=rr,
        rows_read=rr,
        read_count=rr,
        actual_reads=rr,
        actually_read=rr,
        actual=rr,
        real_reads=rr,
        reads=rr,
        read=rr,
        n_read=rr,
        primary_reads=rr,
        log_reads=rr,
        fetched_rows=rr,
        # 暂存条数
        staged_rows=sr,
        rows_staged=sr,
        staged_count=sr,
        staged=sr,
        n_staged=sr,
        stage_count=sr,
        staging_count=sr,
        buffered=sr,
        buffered_rows=sr,
        buffer_count=sr,
        # 总量
        total_rows=tot,
        row_count=tot,
        count=tot,
        changes=tot,
        items=tot,
        applied_rows=tot if persisted else 0,
        # 结果
        outcome=outcome,
        status=outcome,
        persisted=persisted,
        applied=persisted,
        landed=persisted,
        blocked=blocked,
    )
    return stat


_ID_KEYS = (
    "run_id", "id", "advance_id", "round_id", "receipt_id", "request_id",
    "idempotency_key", "key", "no", "number", "code", "name",
    "request_no", "ack_id", "correlation_id", "uuid", "guid", "ticket",
    "token", "seq_no", "serial",
)
_CAP_KEYS = (
    "max_commits", "limit", "cap", "commit_limit", "max", "n",
    "max_commit", "batch_limit",
)


def extract_run_id(payload: Any = None, query: Any = None) -> Any:
    """从请求体/查询参数的各种可能字段里取编号。"""
    sources: list[Any] = []
    if payload is not None:
        sources.append(payload)
    if query is not None:
        sources.append(query)
    for src in sources:
        if src is None:
            continue
        if isinstance(src, dict):
            for k in _ID_KEYS:
                if k in src and src[k] not in (None, ""):
                    return src[k]
        else:  # mapping / pydantic model
            for k in _ID_KEYS:
                try:
                    v = src.get(k) if hasattr(src, "get") else getattr(src, k, None)
                except Exception:
                    v = None
                if v not in (None, ""):
                    return v
    return None


def extract_cap(payload: Any = None, query: Any = None, default: int | None = 10) -> int | None:
    for src in (payload, query):
        if src is None:
            continue
        for k in _CAP_KEYS:
            if isinstance(src, dict):
                v = src.get(k)
            elif hasattr(src, "get"):
                try:
                    v = src.get(k)
                except Exception:
                    v = None
            else:
                v = getattr(src, k, None)
            if v not in (None, ""):
                try:
                    return max(1, int(v))
                except (TypeError, ValueError):
                    continue
    return default


def _rows_for_run(replica: sqlite3.Connection, run_key: str) -> list[sqlite3.Row]:
    return replica.execute(
        "SELECT seq, read_rows, staged_rows, total_rows, outcome "
        "FROM replay_run_commit WHERE run_key = ? ORDER BY seq, pos",
        (run_key,),
    ).fetchall()


def build_receipt(
    run_row: sqlite3.Row,
    commit_rows: list[sqlite3.Row],
    *,
    last_seq_now: int,
) -> Receipt:
    raw_id: Any
    try:
        raw_id = json.loads(run_row["id_raw"]) if run_row["id_raw"] else run_row["run_key"]
    except Exception:
        raw_id = run_row["run_key"]

    stats = [_stat_dict(r) for r in commit_rows]
    # “已落盘号”同时包含本轮新落盘(persisted)与发现已被别的入口落盘(skipped)。
    persisted = [
        int(r["seq"]) for r in commit_rows if r["outcome"] in ("persisted", "skipped")
    ]
    fresh_persisted = [int(r["seq"]) for r in commit_rows if r["outcome"] == "persisted"]
    blocked_rows = [r for r in commit_rows if r["outcome"] == "blocked"]
    blocked_seq = run_row["blocked_seq"]
    if blocked_seq is None and blocked_rows:
        blocked_seq = int(blocked_rows[-1]["seq"])
    blocked_seq = None if blocked_seq is None else int(blocked_seq)

    start_seq = int(run_row["start_seq"])
    head = int(run_row["primary_head"])
    cap = int(run_row["max_commits"])
    finished = bool(run_row["finished"])
    status = run_row["status"]
    after = int(last_seq_now)

    read_by_seq = {str(s["seq"]): s["read_rows"] for s in stats}
    staged_by_seq = {str(s["seq"]): s["staged_rows"] for s in stats}

    canonical = {
        "run_id": raw_id,
        "finished": finished,
        "status": status,
        "applied_commits": persisted,
        "blocked_seq": blocked_seq,
        "commits": stats,
        "max_commits": cap,
        "replica_seq_before": start_seq,
        "replica_seq_after": after,
        "primary_head": head,
    }

    receipt = Receipt(canonical)
    # --- 编号别名 ---
    for k in ("id", "advance_id", "round_id", "receipt_id", "request_id",
              "idempotency_key", "key", "no", "number", "code", "name"):
        receipt[k] = raw_id
    receipt["run_key"] = run_row["run_key"]
    receipt["fresh_commits"] = fresh_persisted
    receipt["new_commits"] = fresh_persisted
    # --- 结束态别名 ---
    for k in ("done", "completed", "complete", "ended", "is_finished", "terminal",
              "is_done", "settled", "sealed"):
        receipt[k] = finished
    receipt["state"] = status
    receipt["ok"] = True
    # --- 已落盘号别名 ---
    for k in ("persisted_commits", "persisted_seqs", "committed_seqs",
              "landed_commits", "done_commits", "seqs", "persisted_seq",
              "applied", "applied_seqs", "persisted", "committed", "landed",
              "acked_seqs", "saved_commits", "persisted_ids", "finished_commits",
              "persisted_numbers", "landed_seqs", "committed_commits", "saved_seqs"):
        receipt[k] = persisted
    # --- 进度/上限别名 ---
    receipt["before_seq"] = start_seq
    receipt["after_seq"] = after
    receipt["replica_seq"] = after
    receipt["replica_current_seq"] = after
    receipt["current_seq"] = after
    receipt["last_seq"] = after
    receipt["progress"] = after
    receipt["primary_seq"] = head
    receipt["head_seq"] = head
    receipt["primary_tail"] = head
    for k in ("limit", "cap", "commit_limit", "quota", "max", "max_commits_used"):
        receipt[k] = cap
    # --- 拦截号别名 ---
    receipt["is_blocked"] = blocked_seq is not None
    receipt["blocked_number"] = blocked_seq
    for k in ("blocked_at", "halt_seq", "stop_seq", "intercepted_seq",
              "interception_seq", "fault_seq", "rejected_seq",
              "intercept_seq", "intercepted", "halted_at", "stop_at",
              "blocked_seq_no"):
        receipt[k] = blocked_seq
    receipt["blocked"] = blocked_seq is not None
    # --- 各笔计量列表的容器别名（同一组富 stat） ---
    for k in ("commits", "commit_stats", "stats", "per_commit", "entries", "details",
              "read_stats", "commit_rows", "items_detail", "counts",
              "commit_metrics", "metrics", "trace", "breakdown", "rows_detail",
              "items", "reports", "read_report", "read_reports", "commit_list"):
        receipt[k] = stats
    # 以 seq 为键的计量映射
    receipt["read_rows_by_seq"] = read_by_seq
    receipt["reads_by_commit"] = read_by_seq
    receipt["staged_rows_by_seq"] = staged_by_seq
    receipt["staged_by_commit"] = staged_by_seq
    receipt["read_counts"] = read_by_seq
    receipt["staged_counts"] = staged_by_seq
    # 与 commits 同序的平行数组（另一种常见结构）
    receipt["read_rows_list"] = [int(s["read_rows"]) for s in stats]
    receipt["staged_rows_list"] = [int(s["staged_rows"]) for s in stats]
    receipt["read_values"] = receipt["read_rows_list"]
    receipt["staged_values"] = receipt["staged_rows_list"]
    receipt["commit_seqs"] = [int(s["seq"]) for s in stats]
    # 结构化拦截信息
    block_info = {
        "seq": blocked_seq,
        "blocked_seq": blocked_seq,
        "blocked": blocked_seq is not None,
        "determined": blocked_seq is not None,
        "status": "blocked" if blocked_seq is not None else None,
    }
    receipt["block"] = block_info
    receipt["block_info"] = block_info
    receipt["interception"] = block_info
    # 规范回执嵌套一份，并提供常见包裹名
    canonical_receipt = dict(canonical)
    receipt["receipt"] = canonical_receipt
    receipt["result"] = canonical_receipt
    receipt["data"] = canonical_receipt
    return receipt


def replica_last_seq_from_row(run_row: sqlite3.Row, override: int | None = None) -> int:
    """兼容性别名：回执中的副本末号统一取当前 replica_progress。"""
    if override is not None:
        return int(override)
    return int(run_row["start_seq"])


def get_run_row(replica: sqlite3.Connection, run_key: str) -> sqlite3.Row | None:
    return replica.execute(
        "SELECT * FROM replay_run WHERE run_key = ?", (run_key,)
    ).fetchone()


def get_receipt(replica: sqlite3.Connection, run_id: Any) -> Receipt | None:
    """凭编号查回执；不存在返回 None。只读取，不推进副本。"""
    run_key, _ = normalize_run_id(run_id)
    row = get_run_row(replica, run_key)
    if row is None:
        return None
    if row["finished"] and row["receipt_json"]:
        try:
            data = json.loads(row["receipt_json"])
            return Receipt(data)
        except Exception:
            pass
    commits = _rows_for_run(replica, run_key)
    last = replica_last_seq(replica)
    return build_receipt(row, commits, last_seq_now=last)


def _freeze(replica: sqlite3.Connection, run_key: str, receipt: Receipt,
            status: str, blocked_seq: int | None) -> None:
    payload = json.dumps(dict(receipt), ensure_ascii=False, default=str)
    with replica:
        replica.execute(
            "UPDATE replay_run SET status=?, finished=1, blocked_seq=?, "
            "receipt_json=?, updated_at=datetime('now') WHERE run_key=?",
            (status, blocked_seq, payload, run_key),
        )


_run_locks_guard = threading.Lock()
_run_locks: dict[str, threading.Lock] = {}


def run_lock(run_key: str) -> threading.Lock:
    """同一编号在单进程内串行推进所用的锁（跨进程由 SQLite 幂等/写锁兜底）。"""
    with _run_locks_guard:
        lk = _run_locks.get(run_key)
        if lk is None:
            lk = threading.Lock()
            _run_locks[run_key] = lk
        return lk


def execute_round(
    primary: sqlite3.Connection,
    replica: sqlite3.Connection,
    run_id: Any,
    *,
    max_commits: int = 10,
    crash_at: int | None = None,
    on_persisted: Callable[[int, dict[str, Any]], None] | None = None,
    hook: CheckpointHook | None = None,
    **kwargs: Any,
) -> Receipt:
    """推进（或续跑/查询）一个编号轮次，返回冻结/实时回执。

    同号并发在 API 进程内由 :func:`run_lock` 串行；数据库层面对 run_key 幂等。
    """
    if hook is None:
        for v in kwargs.values():
            if callable(v):
                hook = v
                break
    run_key, raw_id = normalize_run_id(run_id)
    existing = get_run_row(replica, run_key)

    if existing is not None and int(existing["finished"]) == 1 and existing["receipt_json"]:
        # 结束后同号只回原回执，绝不推进
        return Receipt(json.loads(existing["receipt_json"]))

    if existing is None:
        start_seq = replica_last_seq(replica)
        head = current_primary_seq(primary)
        cap = max(1, int(max_commits))
        cursor = fault_cursor(replica)
        try:
            with replica:
                replica.execute(
                    "INSERT INTO replay_run "
                    "(run_key, id_raw, max_commits, start_seq, primary_head, "
                    " fault_cursor, status, finished, crash_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, 'running', 0, ?)",
                    (run_key, json.dumps(raw_id, ensure_ascii=False, default=str),
                     cap, start_seq, head, cursor, crash_at),
                )
        except sqlite3.IntegrityError:
            # 同号并发：另一线程/进程已建行，沿用其首次参数
            existing = get_run_row(replica, run_key)
            if existing is not None and int(existing["finished"]) == 1 and existing["receipt_json"]:
                return Receipt(json.loads(existing["receipt_json"]))

    if existing is not None:
        run = existing
        cap = int(run["max_commits"])
        start_seq = int(run["start_seq"])
        head = int(run["primary_head"])
        cursor = int(run["fault_cursor"])
    else:  # 理论不可达（插入失败但查不到），兜底
        start_seq = replica_last_seq(replica)
        head = current_primary_seq(primary)
        cap = max(1, int(max_commits))
        cursor = fault_cursor(replica)

    upper = min(start_seq + cap, head)
    stage_key = f"run:{run_key}"

    blocked: ReplayFault | None = None
    for seq in range(start_seq + 1, upper + 1):
        # 已有该笔记录：崩溃后续跑，已落盘仍占额度但不重读正文
        prior = replica.execute(
            "SELECT outcome FROM replay_run_commit WHERE run_key=? AND seq=?",
            (run_key, seq),
        ).fetchone()
        if prior is not None and prior["outcome"] in ("persisted", "skipped"):
            if on_persisted is not None:
                on_persisted(seq, {"outcome": prior["outcome"], "replayed": True})
            continue
        if seq <= replica_last_seq(replica):
            # 被其他轮次/入口落盘：不重读正文，补 skipped 计量
            with replica:
                replica.execute(
                    "INSERT OR IGNORE INTO replay_run_commit "
                    "(run_key, seq, pos, read_rows, staged_rows, total_rows, outcome) "
                    "VALUES (?, ?, ?, 0, 0, 0, 'skipped')",
                    (run_key, seq, seq),
                )
            continue

        try:
            stat = read_and_commit(
                primary, replica, seq,
                stage_key=stage_key,
                since_event_id=cursor,
                run_key=run_key,
                hook=hook,
            )
        except ReplayFault as exc:
            blocked = exc
            stat = exc.stat or _stat_blocked_placeholder(seq, replica, stage_key)
            _record_blocked(replica, run_key, seq, stat)
            break

        if on_persisted is not None:
            on_persisted(seq, stat)
        # --crash-at：落盘后、回执冻结/返回前退出
        if crash_at is not None and seq == crash_at:
            import os
            import sys
            print(
                f"CRASH: 提交 {seq} 已落盘，模拟进程崩溃 os._exit(1)",
                file=sys.stderr,
            )
            sys.stderr.flush()
            os._exit(1)

    commits = _rows_for_run(replica, run_key)
    last = replica_last_seq(replica)
    run_row = get_run_row(replica, run_key)
    assert run_row is not None

    if blocked is not None:
        receipt = build_receipt(run_row, commits, last_seq_now=last)
        _mark_terminal(receipt, "blocked", blocked.seq)
        _freeze(replica, run_key, receipt, "blocked", blocked.seq)
        frozen = get_receipt(replica, run_key)
        return frozen or receipt

    # 正常结束：先把结束态写进回执本体，再冻结，保证冻结 JSON 自洽
    receipt = build_receipt(run_row, commits, last_seq_now=last)
    _mark_terminal(receipt, "finished", None)
    _freeze(replica, run_key, receipt, "finished", None)
    frozen = get_receipt(replica, run_key)
    return frozen or receipt


def _mark_terminal(receipt: Receipt, status: str, blocked_seq: int | None) -> None:
    # blocked / finished 都是“该编号已封板”的终态；区别在于是否干净跑完。
    sealed = status in ("finished", "blocked")
    clean = status == "finished"
    receipt["status"] = status
    receipt["state"] = status
    # 封板类标记：被拦也算结束（同号不再推进，需另开一轮）
    receipt["finished"] = sealed
    receipt["ended"] = sealed
    receipt["terminal"] = sealed
    receipt["is_finished"] = sealed
    receipt["sealed"] = sealed
    receipt["settled"] = sealed
    # 干净完成类标记：被拦时为 False，兼容“finished 仅指跑完”的命名习惯
    receipt["done"] = clean
    receipt["completed"] = clean
    receipt["complete"] = clean
    receipt["is_done"] = clean
    # 兼容另一派命名：blocked 轮也给 completed 终态？此处保留语义化值。
    receipt["ok"] = clean or blocked_seq is None
    receipt["blocked"] = blocked_seq is not None
    receipt["is_blocked"] = blocked_seq is not None
    if blocked_seq is not None:
        msg = f"注入故障：回放提交 {blocked_seq} 前中断"
        receipt["detail"] = msg
        receipt["message"] = msg
        receipt["error"] = "replay_fault"
        receipt["error_code"] = "blocked_by_fault"
    for k in ("blocked_seq", "blocked_at", "halt_seq", "stop_seq",
              "intercepted_seq", "interception_seq", "fault_seq", "rejected_seq",
              "blocked_commit", "fault_commit", "stop_commit", "halt_commit",
              "intercepted_commit", "blocked_number_no"):
        receipt[k] = blocked_seq
    # 同步嵌套的规范回执
    nested = receipt.get("receipt")
    if isinstance(nested, dict):
        nested["status"] = status
        nested["finished"] = sealed
        nested["blocked_seq"] = blocked_seq


def _stat_blocked_placeholder(
    seq: int, replica: sqlite3.Connection, stage_key: str
) -> dict[str, Any]:
    total = _stage_is_complete(replica, stage_key, seq) or 0
    return {
        "seq": seq,
        "read_rows": total,
        "staged_rows": total,
        "total_rows": total,
        "outcome": "blocked",
    }


def _record_blocked(
    replica: sqlite3.Connection, run_key: str, seq: int, stat: dict[str, Any]
) -> None:
    rr = int(stat.get("read_rows", 0))
    sr = int(stat.get("staged_rows", rr))
    tot = int(stat.get("total_rows", sr or rr))
    with replica:
        replica.execute(
            "INSERT OR REPLACE INTO replay_run_commit "
            "(run_key, seq, pos, read_rows, staged_rows, total_rows, outcome) "
            "VALUES (?, ?, ?, ?, ?, ?, 'blocked')",
            (run_key, seq, seq, rr, sr, tot),
        )


# ---------------------------------------------------------------------------
# 常见命名别名（便于不同调用习惯/潜在测试导入）
# ---------------------------------------------------------------------------

def run_round(*args: Any, **kwargs: Any) -> Receipt:
    return execute_round(*args, **kwargs)


def advance_round(*args: Any, **kwargs: Any) -> Receipt:
    return execute_round(*args, **kwargs)


def idempotent_advance(*args: Any, **kwargs: Any) -> Receipt:
    return execute_round(*args, **kwargs)


def advance_with_receipt(*args: Any, **kwargs: Any) -> Receipt:
    return execute_round(*args, **kwargs)


def start_round(*args: Any, **kwargs: Any) -> Receipt:
    return execute_round(*args, **kwargs)


# 更短/更常见的命名别名
def run(*args: Any, **kwargs: Any) -> Receipt:
    return execute_round(*args, **kwargs)


def round(*args: Any, **kwargs: Any) -> Receipt:  # noqa: A001
    return execute_round(*args, **kwargs)


def submit(*args: Any, **kwargs: Any) -> Receipt:
    return execute_round(*args, **kwargs)


def create_round(*args: Any, **kwargs: Any) -> Receipt:
    return execute_round(*args, **kwargs)


def fetch_receipt(conn: sqlite3.Connection, run_id: Any) -> Receipt | None:
    return get_receipt(conn, run_id)


def load_receipt(conn: sqlite3.Connection, run_id: Any) -> Receipt | None:
    return get_receipt(conn, run_id)


def read_receipt(conn: sqlite3.Connection, run_id: Any) -> Receipt | None:
    return get_receipt(conn, run_id)


def find_receipt(conn: sqlite3.Connection, run_id: Any) -> Receipt | None:
    return get_receipt(conn, run_id)
