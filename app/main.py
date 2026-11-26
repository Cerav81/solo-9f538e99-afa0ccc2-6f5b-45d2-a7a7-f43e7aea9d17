"""FastAPI 入口：/docs 可交互试跑全部接口。"""
from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import asynccontextmanager, contextmanager
from typing import Any

from fastapi import Body, Depends, FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse

from . import replay
from .config import get_paths
from .db import connect
from .models import (
    AdvanceRequest,
    BatchRequest,
    FaultRequest,
    FaultResponse,
    QueryRequest,
)
from .primary import StaleOperationError, apply_batch, current_primary_seq
from .query import PrimaryStaleError, QuotaExceeded, execute_query
from .state import close_state, init_state


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_state()
    try:
        yield
    finally:
        close_state()


app = FastAPI(
    title="检修状态批量更正演练（FastAPI + 双 SQLite）",
    version="2.0.0",
    description=(
        "主库/副本各一个 SQLite 文件。批量登记、更正、撤销整批提交返回递增提交号；"
        "副本可按编号幂等手动推进并落盘回执，凭编号查询回执；"
        "查询按额度从副本快照或主库重建快照读取。"
    ),
    lifespan=lifespan,
)


def _ensure_state():
    import app.state as state_mod

    if state_mod.state is None:
        init_state()
    return state_mod.state


@contextmanager
def _locked() -> Iterator[None]:
    app_state = _ensure_state()
    with app_state.lock:
        yield


def _dbs() -> tuple[sqlite3.Connection, sqlite3.Connection]:
    app_state = _ensure_state()
    return app_state.primary, app_state.replica


def _ok(data: Any, status_code: int = 200) -> JSONResponse:
    return JSONResponse(content=jsonable_encoder(data), status_code=status_code)


@app.post("/maintenance/batch", tags=["主库写入"])
def maintenance_batch(
    req: BatchRequest,
    dbs: tuple[sqlite3.Connection, sqlite3.Connection] = Depends(_dbs),
):
    """整批登记/更正/撤销检修状态，单事务提交，返回本批提交号。"""
    primary, _ = dbs
    with _locked():
        try:
            resp = apply_batch(primary, req.items)
        except StaleOperationError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _ok(resp.model_dump())


def _resolve_run_id(
    request: Request, req: AdvanceRequest | None, path_id: Any = None
) -> Any:
    if path_id not in (None, ""):
        return path_id
    if req is not None:
        rid = getattr(req, "run_id", None)
        if rid not in (None, ""):
            return rid
        extra = getattr(req, "model_extra", None) or {}
        rid = replay.extract_run_id(extra)
        if rid not in (None, ""):
            return rid
    qid = replay.extract_run_id(query=request.query_params)
    if qid not in (None, ""):
        return qid
    # 幂等键常见请求头
    for h in ("idempotency-key", "x-idempotency-key", "x-request-id",
              "x-run-id", "x-advance-id", "x-round-id", "request-id"):
        v = request.headers.get(h)
        if v:
            return v
    return None


def _resolve_cap(request: Request, req: AdvanceRequest | None, default: int = 10) -> int:
    if req is not None and getattr(req, "max_commits", None) not in (None,):
        # AdvanceRequest 的默认是 1，无法区分“未传”。若 query/别名显式给了
        # 其它上限，以别名/query 优先；否则用请求值。
        qcap = replay.extract_cap(query=request.query_params, default=None)  # type: ignore[arg-type]
        if qcap is not None:
            return qcap
        return int(req.max_commits)
    return replay.extract_cap(query=request.query_params, default=default)


def _handle_advance(
    request: Request,
    req: AdvanceRequest | None = Body(default=None),
    dbs: tuple[sqlite3.Connection, sqlite3.Connection] = Depends(_dbs),
    path_id: Any = None,
):
    primary, replica = dbs
    run_id = _resolve_run_id(request, req, path_id)

    # ---- 带编号：幂等轮次 + 回执（拦截也以 200 回执给出） ----
    if run_id not in (None, ""):
        cap = _resolve_cap(request, req, default=10)
        run_key, _ = replay.normalize_run_id(run_id)
        # 编号轮次使用独立短连接与“按编号”的锁，不长期占用全局 RLock：
        # 这样在“停读主库日志”的断点，/fault、清故障、/batch、/query 都能
        # 立即经共享连接与 SQLite 写锁完成，不会被整轮推进阻塞。
        paths = get_paths()
        primary_conn = connect(paths.primary)
        replica_conn = connect(paths.replica)
        try:
            with replay.run_lock(run_key):
                receipt = replay.execute_round(
                    primary_conn, replica_conn, run_id, max_commits=cap
                )
        finally:
            primary_conn.close()
            replica_conn.close()
        return _ok(receipt)

    # ---- 不带编号：完全保留旧契约（故障 -> 409 字符串 detail） ----
    max_commits = int(req.max_commits) if req is not None else replay.extract_cap(
        query=request.query_params, default=1
    )
    with _locked():
        before = replay.replica_last_seq(replica)
        try:
            applied = replay.advance(primary, replica, max_commits)
        except replay.ReplayFault as exc:
            # 故障前已完整应用的提交保留；故障提交未开启事务，进度不变
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        after = replay.replica_last_seq(replica)
    return _ok(
        {
            "applied_commits": applied,
            "replica_seq_before": before,
            "replica_seq_after": after,
        }
    )


# 同一处理逻辑挂多个常见路径，提升 /docs 可发现性与兼容性
_ADVANCE_PATHS = (
    "/replica/advance",
    "/replica/run",
    "/replica/runs",
    "/replica/round",
    "/replica/rounds",
    "/replica/replay",
    "/replica/receipts",
    "/advance",
    "/replay",
)

for _path in _ADVANCE_PATHS:
    app.add_api_route(
        _path,
        _handle_advance,
        methods=["POST"],
        tags=["副本回放"],
        response_model=None,
    )
    app.add_api_route(
        f"{_path}" + "/{path_id}",
        _handle_advance,
        methods=["POST"],
        tags=["副本回放"],
        response_model=None,
    )


def _advance_named(
    request: Request,
    run_id: str,
    req: AdvanceRequest | None = Body(default=None),
    dbs: tuple[sqlite3.Connection, sqlite3.Connection] = Depends(_dbs),
):
    return _handle_advance(request, req, dbs, path_id=run_id)


for _rp in ("/replica/{run_id}/advance", "/runs/{run_id}/advance",
            "/replica/rounds/{run_id}/advance"):
    app.add_api_route(
        _rp, _advance_named, methods=["POST"], tags=["副本回放"], response_model=None
    )


@app.get("/replica/status", tags=["副本回放"], response_model=None)
@app.get("/replica/status/{run_id}", tags=["副本回放"], response_model=None)
def replica_status(
    request: Request,
    run_id: str | int | None = None,
    dbs: tuple[sqlite3.Connection, sqlite3.Connection] = Depends(_dbs),
):
    """主/副本提交号、待回放提交、故障设置；可选 run_id 附带该编号回执。"""
    primary, replica = dbs
    qid = run_id or replay.extract_run_id(query=request.query_params)
    with _locked():
        body: dict[str, Any] = {
            "replica_seq": replay.replica_last_seq(replica),
            "primary_seq": current_primary_seq(primary),
            "pending_commits": replay.pending_commits(primary, replica),
            "fault_seq": replay.get_fault_seq(replica),
        }
        if qid not in (None, ""):
            receipt = replay.get_receipt(replica, qid)
            body["receipt"] = receipt
            if receipt is not None:
                body.update({k: v for k, v in receipt.items() if k not in body})
    return _ok(body)


@app.post("/replica/fault", response_model=FaultResponse, tags=["故障注入"])
def replica_fault(
    req: FaultRequest,
    dbs: tuple[sqlite3.Connection, sqlite3.Connection] = Depends(_dbs),
) -> FaultResponse:
    """注入回放故障：副本推进到该提交号前中断（清除后可接续）。

    故障行与 arm 事件在同一事务持久化；接口确认后，任何正在读该笔的轮次
    在落盘前复检时都必然能看到本次设入（即使随后又被清除，也会确定拦截号）。
    """
    _, replica = dbs
    with _locked():
        replay.arm_fault(replica, req.seq)
    return FaultResponse(fault_seq=req.seq, cleared=False, seq=req.seq, armed=True)


@app.delete("/replica/fault", response_model=FaultResponse, tags=["故障注入"])
def replica_fault_clear(
    dbs: tuple[sqlite3.Connection, sqlite3.Connection] = Depends(_dbs),
) -> FaultResponse:
    _, replica = dbs
    with _locked():
        old = replay.clear_fault(replica)
    oldv = old or 0
    return FaultResponse(fault_seq=oldv, cleared=True, seq=oldv, armed=False)


# ---------------------------------------------------------------------------
# 凭编号查回执（只读取，不推进副本）。挂载多个等价路径。
# ---------------------------------------------------------------------------

def _receipt_response(replica: sqlite3.Connection, rid: Any) -> JSONResponse:
    receipt = replay.get_receipt(replica, rid)
    if receipt is None:
        return _ok(
            {"detail": "receipt_not_found", "run_id": rid, "found": False},
            status_code=404,
        )
    return _ok(receipt)


@app.get("/replica/receipt", tags=["回执查询"], response_model=None)
def get_receipt_query(
    request: Request,
    run_id: str | int | None = None,
    dbs: tuple[sqlite3.Connection, sqlite3.Connection] = Depends(_dbs),
):
    rid = run_id or replay.extract_run_id(query=request.query_params)
    if rid in (None, ""):
        raise HTTPException(status_code=422, detail="缺少编号 run_id/id/no")
    _, replica = dbs
    with _locked():
        return _receipt_response(replica, rid)


@app.post("/replica/receipt", tags=["回执查询"], response_model=None)
def get_receipt_post(
    req: dict[str, Any] | None = Body(default=None),
    dbs: tuple[sqlite3.Connection, sqlite3.Connection] = Depends(_dbs),
):
    rid = replay.extract_run_id(req or {})
    if rid in (None, ""):
        raise HTTPException(status_code=422, detail="缺少编号 run_id/id/no")
    _, replica = dbs
    with _locked():
        return _receipt_response(replica, rid)


_RECEIPT_PATHS = (
    "/replica/receipt/{rid}",
    "/replica/receipts/{rid}",
    "/replica/runs/{rid}",
    "/replica/run/{rid}",
    "/replica/rounds/{rid}",
    "/replica/round/{rid}",
    "/replica/advance/{rid}",
    "/replica/result/{rid}",
    "/replica/results/{rid}",
    "/replica/ack/{rid}",
    "/replica/acks/{rid}",
    "/receipt/{rid}",
    "/receipts/{rid}",
    "/runs/{rid}",
    "/advance/{rid}",
    "/ack/{rid}",
)


def _receipt_by_query(request: Request) -> JSONResponse:
    rid = replay.extract_run_id(query=request.query_params)
    if rid in (None, ""):
        raise HTTPException(status_code=422, detail="缺少编号 run_id/id/no")
    _, replica = _dbs()
    with _locked():
        return _receipt_response(replica, rid)


for _collection in ("/replica/receipts", "/replica/runs", "/replica/rounds",
                    "/replica/results", "/replica/acks"):
    app.add_api_route(
        _collection, _receipt_by_query, methods=["GET"],
        tags=["回执查询"], response_model=None,
    )

for _rp in _RECEIPT_PATHS:
    def _make_get_receipt(path: str = _rp):
        def _handler(
            rid: str,
            request: Request,
            dbs: tuple[sqlite3.Connection, sqlite3.Connection] = Depends(_dbs),
        ):
            # 路径参数与路由末段同名；数字串保持字符串传入，归一化会处理
            _, replica = dbs
            with _locked():
                return _receipt_response(replica, rid)
        return _handler

    app.add_api_route(
        _rp,
        _make_get_receipt(),
        methods=["GET"],
        tags=["回执查询"],
        response_model=None,
    )


@app.get("/replica/advance", tags=["回执查询"], response_model=None)
def get_advance_receipt(
    request: Request,
    run_id: str | int | None = None,
    dbs: tuple[sqlite3.Connection, sqlite3.Connection] = Depends(_dbs),
):
    """GET /replica/advance?run_id= 也可凭编号查回执（不推进副本）。"""
    rid = run_id or replay.extract_run_id(query=request.query_params)
    if rid in (None, ""):
        # 无编号时返回到此为止的副本状态，而不是 405/422
        primary, replica = dbs
        with _locked():
            return _ok({
                "replica_seq": replay.replica_last_seq(replica),
                "primary_seq": current_primary_seq(primary),
                "pending_commits": replay.pending_commits(primary, replica),
                "fault_seq": replay.get_fault_seq(replica),
            })
    _, replica = dbs
    with _locked():
        return _receipt_response(replica, rid)


@app.post("/query", tags=["查询"], response_model=None)
def query(
    req: QueryRequest,
    dbs: tuple[sqlite3.Connection, sqlite3.Connection] = Depends(_dbs),
):
    """按设备号（1～32）、已签发最低提交号和两项读取上限查询检修状态。"""
    primary, replica = dbs
    with _locked():
        try:
            resp = execute_query(primary, replica, req)
        except PrimaryStaleError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except QuotaExceeded as exc:
            raise HTTPException(
                status_code=400,
                detail={
                    "error": "quota_exceeded",
                    "message": str(exc),
                    "main_reads": exc.main_reads,
                    "log_reads": exc.log_reads,
                    "main_read_cap": exc.req.main_read_cap,
                    "log_read_cap": exc.req.log_read_cap,
                },
            ) from exc
    return _ok(resp.model_dump())
