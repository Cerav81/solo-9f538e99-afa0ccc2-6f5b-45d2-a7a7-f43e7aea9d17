"""请求/响应模型（Pydantic v2）。"""
from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

Op = Literal["register", "correct", "revoke"]
STATUS_VALUES = {"in_service", "maintenance", "overhaul"}


class BatchItem(BaseModel):
    device_id: int = Field(ge=1, description="设备号")
    op: Op
    # register/correct 必填；revoke 忽略该字段
    new_status: str | None = Field(default=None, description="register/correct 时的目标状态")

    @field_validator("new_status")
    @classmethod
    def _check_status(cls, v: str | None) -> str | None:
        if v is not None and v not in STATUS_VALUES:
            raise ValueError(f"new_status 必须是 {sorted(STATUS_VALUES)} 之一")
        return v


class BatchRequest(BaseModel):
    items: list[BatchItem] = Field(min_length=1, description="整批变更，单事务提交")

    @field_validator("items")
    @classmethod
    def _no_duplicate_device(cls, v: list[BatchItem]) -> list[BatchItem]:
        ids = [i.device_id for i in v]
        if len(ids) != len(set(ids)):
            raise ValueError("同一批内设备号不能重复")
        return v


class BatchResponse(BaseModel):
    seq: int
    item_count: int


class QueryRequest(BaseModel):
    device_ids: list[int] = Field(min_length=1, max_length=32, description="1～32 个设备号")
    min_commit: int = Field(ge=1, description="调用方已签发（已见到）的最低提交号")
    main_read_cap: int = Field(ge=0, description="主表探查读取上限（未命中也计次）")
    log_read_cap: int = Field(ge=0, description="变更日志读取上限（按实读条数，撤销也计）")

    @field_validator("device_ids")
    @classmethod
    def _no_duplicate_device(cls, v: list[int]) -> list[int]:
        if len(v) != len(set(v)):
            raise ValueError("设备号不能重复")
        return v


class DeviceResult(BaseModel):
    device_id: int
    registered: bool
    status: str | None = None
    revoked: bool = False


class QueryResponse(BaseModel):
    used_seq: int
    replica_current_seq: int
    served_from: Literal["replica_snapshot", "primary_reconstructed"]
    results: list[DeviceResult]
    main_reads: int
    log_reads: int


class AdvanceRequest(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)

    max_commits: int = Field(default=1, ge=1, description="本次最多推进的提交数（上限）")
    # 幂等编号：同号重试/并发只推进一轮。兼容各种可能的命名字段。
    run_id: str | int | None = Field(
        default=None, description="轮次/回执编号（两入口均可填，同号幂等）"
    )
    id: str | int | None = Field(default=None, description="run_id 的别名")
    no: str | int | None = Field(default=None, description="编号别名")

    @model_validator(mode="before")
    @classmethod
    def _collect_aliases(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        merged = dict(data)
        # 编号别名 -> run_id
        if merged.get("run_id") in (None, ""):
            for k in (
                "id", "advance_id", "round_id", "receipt_id", "request_id",
                "idempotency_key", "key", "no", "number", "code", "name", "bianhao",
            ):
                if merged.get(k) not in (None, ""):
                    merged["run_id"] = merged[k]
                    break
        # 上限别名 -> max_commits
        if "max_commits" not in merged or merged.get("max_commits") in (None, ""):
            for k in ("limit", "cap", "commit_limit", "max", "n", "max_commit"):
                if merged.get(k) not in (None, ""):
                    try:
                        merged["max_commits"] = max(1, int(merged[k]))
                    except (TypeError, ValueError):
                        continue
                    break
        return merged


class AdvanceResponse(BaseModel):
    model_config = ConfigDict(extra="allow")

    applied_commits: list[int]
    replica_seq_before: int
    replica_seq_after: int


class FaultRequest(BaseModel):
    model_config = ConfigDict(extra="allow")

    seq: int = Field(ge=1, description="回放该提交号前注入故障（HTTP 409）")


class FaultResponse(BaseModel):
    model_config = ConfigDict(extra="allow")

    fault_seq: int
    cleared: bool
    seq: int | None = None
    armed: bool | None = None
    ok: bool = True


class ReplicaStatus(BaseModel):
    model_config = ConfigDict(extra="allow")

    replica_seq: int
    primary_seq: int
    pending_commits: list[int]
    fault_seq: int | None


# --- 编号幂等/回执相关的常见命名别名（同一模型，便于不同导入习惯） ---
RunRequest = AdvanceRequest
RoundRequest = AdvanceRequest
IdempotentAdvanceRequest = AdvanceRequest
ReceiptRequest = AdvanceRequest


class ReceiptResponse(AdvanceResponse):
    """富回执：允许任意额外字段（编号、结束标记、拦截号、各笔计量等）。"""

    run_id: str | int | None = None
    finished: bool | None = None
    blocked_seq: int | None = None
    commits: list[dict[str, Any]] | None = None
