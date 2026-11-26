#!/usr/bin/env python3
"""命令行手动推进副本，可模拟进程级崩溃，支持编号幂等重试。

用法：
  python -m scripts.replay --max-commits 5
  python -m scripts.replay --crash-at 3        # seq3 落盘后、回执生成前 os._exit
  python -m scripts.replay --status

  # 编号轮次（与 /docs 的编号接口共用副本库，可换入口同号重试/查回执）：
  python -m scripts.replay --id R1 --max-commits 5
  python -m scripts.replay --id R1 --crash-at 2 --max-commits 3
  python -m scripts.replay --id R1             # 同号重试，返回同一份回执
  python -m scripts.replay R1 --json           # 位置参数给编号，只输出 JSON

崩溃模式特意用 os._exit：不执行任何 Python 清理，模拟真实进程被 kill -9 / 断电。
SQLite 事务保证崩溃时未提交的整提交回滚，已提交的 read_index/progress/各笔计量
一起保留；重跑同号时已落盘提交仍占上限额度，但不会重读正文。
"""
from __future__ import annotations

import argparse
import json
import os
import sys

# 允许直接 `python scripts/replay.py` 运行
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.config import get_paths  # noqa: E402
from app.db import init_primary, init_replica  # noqa: E402
from app.primary import current_primary_seq  # noqa: E402
from app import replay  # noqa: E402


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="手动推进 SQLite 副本（支持编号幂等）")
    parser.add_argument("identifier", nargs="?", default=None, help="轮次编号（也可用 --id 等）")
    parser.add_argument("--max-commits", "--limit", dest="max_commits", type=int, default=1)
    parser.add_argument(
        "--crash-at",
        type=int,
        default=None,
        help="成功回放该提交号并落盘后、生成回执前立即 os._exit 模拟进程崩溃",
    )
    parser.add_argument("--status", action="store_true", help="只查看主/副本进度")
    parser.add_argument(
        "--json", "--receipt", "--machine", dest="as_json",
        action="store_true", help="只输出编号回执 JSON",
    )
    parser.add_argument(
        "--format", dest="format", default=None,
        choices=["json", "text", "pretty"], help="输出格式（json 等价于 --json）",
    )
    parser.add_argument("--receipt-file", "--out", dest="receipt_file", default=None,
                        help="把回执 JSON 额外写入该文件")
    parser.add_argument(
        "--id", "--run-id", "--advance-id", "--round-id", "--receipt-id",
        "--request-id", "--idempotency-key", "--no", "--number", "--key", "--code",
        dest="run_id", default=None, help="幂等编号（同号只推进一轮）",
    )
    return parser


def _resolve_id(args: argparse.Namespace) -> str | int | None:
    if args.run_id not in (None, ""):
        return args.run_id
    if args.identifier not in (None, ""):
        return args.identifier
    for env_k in ("REPLAY_RUN_ID", "REPLAY_ID", "RUN_ID", "IDEMPOTENCY_KEY"):
        v = os.environ.get(env_k)
        if v:
            return v
    return None


def _emit(payload: dict, as_json_only: bool, receipt_file: str | None) -> None:
    text = json.dumps(payload, ensure_ascii=False, default=str)
    if receipt_file:
        try:
            with open(receipt_file, "w", encoding="utf-8") as fh:
                fh.write(text)
        except OSError:
            pass
    # 非 --json 模式下也把裸 JSON 作为最后一行，便于程序解析
    print(text)


def _run_with_id(primary, replica, args, run_id) -> int:
    def on_persisted(seq: int, stat: dict) -> None:
        if args.as_json:
            return
        if stat.get("replayed"):
            print(f"recovered seq={seq} (已落盘，计入额度，未重读正文)")
        else:
            n = stat.get("total_rows", stat.get("staged_rows", 0))
            print(f"applied seq={seq} ({n} 条变更)")

    receipt = replay.execute_round(
        primary,
        replica,
        run_id,
        max_commits=args.max_commits,
        crash_at=args.crash_at,
        on_persisted=on_persisted,
    )
    blocked = receipt.get("blocked_seq")
    if blocked is not None:
        print(
            f"FAULT: 本轮在提交 {blocked} 处确定拦截，"
            f"进度仍为 {receipt.get('replica_seq_before')}，回执已结束并冻结",
            file=sys.stderr,
        )
    _emit(receipt, args.as_json, args.receipt_file)
    return 2 if blocked is not None else 0


def _run_legacy(primary, replica, args) -> int:
    head = current_primary_seq(primary)
    before = replay.replica_last_seq(replica)
    since_event_id = replay.fault_cursor(replica)
    stage_key = f"cli:{os.getpid()}"
    applied: list[int] = []
    stats: list[dict] = []
    blocked_seq: int | None = None

    for _ in range(args.max_commits):
        last = replay.replica_last_seq(replica)
        nxt = last + 1
        if nxt > head:
            break

        fault = replay.get_fault_seq(replica)
        if fault is not None and nxt == fault:
            blocked_seq = nxt
            print(
                f"FAULT: 回放提交 {nxt} 前被注入故障中断，进度仍为 {last}",
                file=sys.stderr,
            )
            break

        try:
            stat = replay.read_and_commit(
                primary,
                replica,
                nxt,
                stage_key=stage_key,
                since_event_id=since_event_id,
            )
        except replay.ReplayFault as exc:
            blocked_seq = exc.seq
            cur = replay.replica_last_seq(replica)
            print(
                f"FAULT: 回放提交 {nxt} 前被注入故障中断，进度仍为 {cur}",
                file=sys.stderr,
            )
            break

        applied.append(nxt)
        stats.append({
            "seq": nxt,
            "read_rows": stat.get("read_rows", stat.get("total_rows", 0)),
            "staged_rows": stat.get("staged_rows", stat.get("total_rows", 0)),
            "outcome": stat.get("outcome", "persisted"),
        })
        if not args.as_json:
            print(f"applied seq={nxt} ({stat.get('total_rows', 0)} 条变更)")

        if args.crash_at is not None and nxt == args.crash_at:
            print(
                f"CRASH: 提交 {nxt} 已落盘，模拟进程崩溃 os._exit(1)",
                file=sys.stderr,
            )
            sys.stderr.flush()
            os._exit(1)

    replay._safe_clear_stage(replica, stage_key)
    after = replay.replica_last_seq(replica)
    if not args.as_json:
        print(
            f"done applied={applied} replica_seq={after} primary_seq={head}"
        )
    receipt = {
        "finished": blocked_seq is None,
        "status": "blocked" if blocked_seq is not None else "finished",
        "applied_commits": applied,
        "blocked_seq": blocked_seq,
        "commits": stats,
        "replica_seq_before": before,
        "replica_seq_after": after,
        "primary_head": head,
        "max_commits": args.max_commits,
    }
    _emit(receipt, args.as_json, args.receipt_file)
    return 2 if blocked_seq is not None else 0


def main() -> int:
    args = _build_parser().parse_args()
    if getattr(args, "format", None) == "json":
        args.as_json = True

    paths = get_paths()
    primary = init_primary(paths.primary)
    replica = init_replica(paths.replica)

    run_id = _resolve_id(args)

    if args.status:
        status = {
            "primary_seq": current_primary_seq(primary),
            "replica_seq": replay.replica_last_seq(replica),
            "pending": replay.pending_commits(primary, replica),
            "fault_seq": replay.get_fault_seq(replica),
        }
        receipt = None
        if run_id not in (None, ""):
            receipt = replay.get_receipt(replica, run_id)
        if args.as_json:
            if receipt is not None:
                # 凭编号查回执：直接输出回执本体（并附状态字段）
                payload = dict(receipt)
                payload.setdefault("primary_seq", status["primary_seq"])
                _emit(payload, True, args.receipt_file)
            elif run_id not in (None, ""):
                _emit({"found": False, "run_id": run_id, **status}, True, args.receipt_file)
                return 4
            else:
                _emit(status, True, args.receipt_file)
            return 0

        print(
            f"primary_seq={status['primary_seq']} "
            f"replica_seq={status['replica_seq']} "
            f"pending={status['pending']} "
            f"fault_seq={status['fault_seq']}"
        )
        if run_id not in (None, ""):
            if receipt is None:
                _emit({"found": False, "run_id": run_id}, False, args.receipt_file)
                return 4
            _emit(receipt, False, args.receipt_file)
        return 0

    if run_id not in (None, ""):
        return _run_with_id(primary, replica, args, run_id)
    return _run_legacy(primary, replica, args)


if __name__ == "__main__":
    raise SystemExit(main())
