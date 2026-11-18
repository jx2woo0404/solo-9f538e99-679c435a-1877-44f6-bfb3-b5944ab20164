"""上线执行：执行号、逐步原子提交、源库核对、幂等重试。

设计要点
========
1. 进度库独立于捕获历史库（SQLite），记录每次上线的执行号、计划、每步
   预期与结果；步骤状态只允许 PENDING → DONE，绝不回退、绝不覆盖。
2. 每一步在**一个源 PostgreSQL 事务**内完成：
   a. 对全部相关制品行 `SELECT ... FOR UPDATE` 行锁，阻塞并发写；
   b. 逐行核对源库现值仍等于「上一步预期」（版本 + SHA-256）；
   c. 仅当全部相符时才 UPDATE 当前制品到目标版本/SHA 并提交；
   d. 任何一行被普通 SQL 或其他网页操作改动（含删除）→ 回滚并把执行号
      标记为 ABORTED，保留已提交步骤、停止余步、不覆盖现值。
3. 源事务提交后即使网页响应丢失，重试同一步：
   - 步骤已 DONE → 直接回送已有结果；
   - 源库已更新但进度未落盘 → 识别为「该步此前已生效」，补登 DONE 后
     返回同一结果，不重复 UPDATE。
4. 仅当源事务成功提交后才写进度库；源库连接等基础设施故障不改变执行号
   状态（保持 ACTIVE/PENDING），可安全重试。
"""
from __future__ import annotations

import json
import logging
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from typing import Any

from .planner import Dependency, RolloutPlan, Target
from .source import RolloutConflict, SourceDB
from .storage import lsn_to_num, utc_now_iso

log = logging.getLogger("rollout")

STATUS_ACTIVE = "ACTIVE"
STATUS_DONE = "DONE"
STATUS_ABORTED = "ABORTED"
STEP_PENDING = "PENDING"
STEP_DONE = "DONE"

ROLLOUT_SCHEMA = """
CREATE TABLE IF NOT EXISTS rollouts (
    execution_id      TEXT PRIMARY KEY,
    point_lsn         TEXT NOT NULL,
    point_lsn_num     INTEGER NOT NULL,
    status            TEXT NOT NULL,
    total_steps       INTEGER NOT NULL,
    base_rows_json    TEXT NOT NULL,
    targets_json      TEXT NOT NULL,
    dependencies_json TEXT NOT NULL,
    order_json        TEXT NOT NULL,
    abort_reason      TEXT,
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS rollout_steps (
    execution_id  TEXT NOT NULL,
    step_no       INTEGER NOT NULL,
    artifact_no   INTEGER NOT NULL,
    target_version TEXT NOT NULL,
    sha256        TEXT NOT NULL,
    expected_json TEXT NOT NULL,
    status        TEXT NOT NULL,
    result_json   TEXT,
    finished_at   TEXT,
    PRIMARY KEY (execution_id, step_no)
);
"""


class RolloutStateError(Exception):
    """执行号状态不允许该操作（已中止/已完成/步骤号不符）。"""


def new_execution_id() -> str:
    return "RO-" + datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "-" + uuid.uuid4().hex[:8]


class RolloutStore:
    def __init__(self, path: str) -> None:
        import os

        directory = os.path.dirname(path) or "."
        os.makedirs(directory, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            path, check_same_thread=False, isolation_level=None
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=FULL;")
        self._conn.executescript(ROLLOUT_SCHEMA)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ------------------------------------------------------------- 创建/读取
    def create_rollout(
        self,
        execution_id: str,
        point_lsn: str,
        plan: RolloutPlan,
        base_rows: dict[int, dict[str, str]],
        expected_per_step: list[dict[int, dict[str, str]]],
    ) -> None:
        now = utc_now_iso()
        targets_payload = [
            {
                "artifact_no": t.artifact_no,
                "target_version": t.target_version,
                "sha256": t.sha256,
            }
            for t in plan.targets
        ]
        deps_payload = [
            {
                "artifact_no": d.artifact_no,
                "depends_on": d.depends_on,
                "pairs": sorted(d.pairs),
            }
            for d in plan.dependencies
        ]
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO rollouts(execution_id, point_lsn, point_lsn_num,
                        status, total_steps, base_rows_json, targets_json,
                        dependencies_json, order_json, abort_reason,
                        created_at, updated_at)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
                    """,
                    (
                        execution_id,
                        point_lsn,
                        lsn_to_num(point_lsn),
                        STATUS_ACTIVE,
                        len(plan.order),
                        json.dumps(base_rows, ensure_ascii=False),
                        json.dumps(targets_payload, ensure_ascii=False),
                        json.dumps(deps_payload, ensure_ascii=False),
                        json.dumps(plan.order),
                        None,
                        now,
                        now,
                    ),
                )
                rows = []
                for step_no, no in enumerate(plan.order, start=1):
                    target = next(t for t in plan.targets if t.artifact_no == no)
                    rows.append(
                        (
                            execution_id,
                            step_no,
                            no,
                            target.target_version,
                            target.sha256,
                            json.dumps(expected_per_step[step_no - 1], ensure_ascii=False),
                            STEP_PENDING,
                            None,
                            None,
                        )
                    )
                self._conn.executemany(
                    """
                    INSERT INTO rollout_steps(execution_id, step_no, artifact_no,
                        target_version, sha256, expected_json, status,
                        result_json, finished_at)
                    VALUES(?,?,?,?,?,?,?,?,?)
                    """,
                    rows,
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_rollout(self, execution_id: str) -> dict[str, Any] | None:
        with self._lock:
            head = self._conn.execute(
                "SELECT * FROM rollouts WHERE execution_id=?", (execution_id,)
            ).fetchone()
            if head is None:
                return None
            steps = self._conn.execute(
                "SELECT * FROM rollout_steps WHERE execution_id=? ORDER BY step_no",
                (execution_id,),
            ).fetchall()
            return self._assemble(head, steps)

    def list_rollouts(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._lock:
            heads = self._conn.execute(
                "SELECT * FROM rollouts ORDER BY rowid DESC LIMIT ?", (limit,)
            ).fetchall()
            out = []
            for head in heads:
                steps = self._conn.execute(
                    "SELECT * FROM rollout_steps WHERE execution_id=?"
                    " ORDER BY step_no",
                    (head["execution_id"],),
                ).fetchall()
                out.append(self._assemble(head, steps))
            return out

    def _assemble(
        self, head: sqlite3.Row, steps: list[sqlite3.Row]
    ) -> dict[str, Any]:
        step_list = []
        for s in steps:
            step_list.append(
                {
                    "step_no": s["step_no"],
                    "artifact_no": s["artifact_no"],
                    "target_version": s["target_version"],
                    "sha256": s["sha256"],
                    "expected": json.loads(s["expected_json"]),
                    "status": s["status"],
                    "result": json.loads(s["result_json"])
                    if s["result_json"]
                    else None,
                    "finished_at": s["finished_at"],
                }
            )
        return {
            "execution_id": head["execution_id"],
            "point_lsn": head["point_lsn"],
            "point_lsn_num": head["point_lsn_num"],
            "status": head["status"],
            "total_steps": head["total_steps"],
            "base_rows": json.loads(head["base_rows_json"]),
            "targets": json.loads(head["targets_json"]),
            "dependencies": json.loads(head["dependencies_json"]),
            "order": json.loads(head["order_json"]),
            "abort_reason": head["abort_reason"],
            "created_at": head["created_at"],
            "updated_at": head["updated_at"],
            "steps": step_list,
            "remaining_steps": [
                s["step_no"] for s in step_list if s["status"] == STEP_PENDING
            ],
            "completed_steps": [
                s["step_no"] for s in step_list if s["status"] == STEP_DONE
            ],
        }

    # ------------------------------------------------------------- 状态推进
    def mark_step_done(
        self, execution_id: str, step_no: int, result: dict[str, Any]
    ) -> bool:
        """补登一步完成。返回 True=本次新写入，False=此前已 DONE（幂等）。"""
        now = utc_now_iso()
        with self._lock:
            row = self._conn.execute(
                "SELECT status FROM rollout_steps WHERE execution_id=? AND step_no=?",
                (execution_id, step_no),
            ).fetchone()
            if row is None:
                raise RolloutStateError(f"步骤 {step_no} 不存在")
            if row["status"] == STEP_DONE:
                return False
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    "UPDATE rollout_steps SET status=?, result_json=?,"
                    " finished_at=? WHERE execution_id=? AND step_no=?",
                    (
                        STEP_DONE,
                        json.dumps(result, ensure_ascii=False),
                        now,
                        execution_id,
                        step_no,
                    ),
                )
                pending = self._conn.execute(
                    "SELECT COUNT(*) AS c FROM rollout_steps"
                    " WHERE execution_id=? AND status=?",
                    (execution_id, STEP_PENDING),
                ).fetchone()["c"]
                if pending == 0:
                    self._conn.execute(
                        "UPDATE rollouts SET status=?, abort_reason=NULL,"
                        " updated_at=? WHERE execution_id=?",
                        (STATUS_DONE, now, execution_id),
                    )
                else:
                    self._conn.execute(
                        "UPDATE rollouts SET updated_at=? WHERE execution_id=?",
                        (now, execution_id),
                    )
                self._conn.execute("COMMIT")
                return True
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def mark_aborted(self, execution_id: str, reason: str) -> None:
        """中止执行号：保留已提交步骤，仅状态置 ABORTED，不改动任何步骤结果。"""
        now = utc_now_iso()
        with self._lock:
            self._conn.execute(
                "UPDATE rollouts SET status=?, abort_reason=?, updated_at=?"
                " WHERE execution_id=? AND status=?",
                (STATUS_ABORTED, reason, now, execution_id, STATUS_ACTIVE),
            )


class RolloutExecutor:
    """把规划结果在源库逐步落地，并维护 RolloutStore 进度。"""

    def __init__(self, store: RolloutStore, source: SourceDB) -> None:
        self._store = store
        self._source = source
        # 进程内串行化：并发的同一步重试在进入源事务前排队，
        # 配合源库行锁与进度库状态机，保证同一步只产生一次实际 UPDATE
        self._step_lock = threading.RLock()

    def submit_step(self, execution_id: str, step_no: int) -> dict[str, Any]:
        with self._step_lock:
            return self._submit_step_locked(execution_id, step_no)

    def _submit_step_locked(self, execution_id: str, step_no: int) -> dict[str, Any]:
        rollout = self._store.get_rollout(execution_id)
        if rollout is None:
            raise KeyError(execution_id)
        if rollout["status"] == STATUS_ABORTED:
            raise RolloutStateError(
                f"执行号已中止：{rollout['abort_reason']}"
            )

        step = next(
            (s for s in rollout["steps"] if s["step_no"] == step_no), None
        )
        if step is None:
            raise RolloutStateError(f"步骤 {step_no} 不存在")

        # 幂等：该步已完成（含此前响应丢失后的重试），只回已有结果，不再执行
        if step["status"] == STEP_DONE:
            return {
                "execution_id": execution_id,
                "step_no": step_no,
                "step_result": step["result"],
                "rollout": rollout,
                "idempotent_replay": True,
            }

        pending = rollout["remaining_steps"]
        if rollout["status"] == STATUS_DONE:
            raise RolloutStateError("执行号已全部完成")
        if step_no not in pending:
            raise RolloutStateError(
                f"步骤 {step_no} 不是当前待执行步骤，下一个应为 {pending[0]}"
            )
        if step_no != pending[0]:
            raise RolloutStateError(
                f"必须按顺序执行：请先完成第 {pending[0]} 步"
            )
        involved = sorted(int(n) for n in step["expected"].keys())

        try:
            applied, observed, source_xid, source_lsn = self._source.apply_rollout_step(
                artifact_no=step["artifact_no"],
                target_version=step["target_version"],
                sha256=step["sha256"],
                involved_artifact_nos=involved,
                expected_rows=step["expected"],
            )
        except RolloutConflict:
            # 业务性冲突：向上交给 API 层标记 ABORTED，不能被宽 except 吞掉
            raise
        except Exception as exc:
            # 基础设施故障：不改变执行号状态，保留现场供重试
            log.exception("rollout %s step %s source failure", execution_id, step_no)
            raise RuntimeError(f"源库执行失败，可安全重试: {exc}") from exc

        result = {
            "applied": applied,
            "observed_versions": {
                str(n): row["version"] for n, row in observed.items()
            },
            "source_xid": source_xid,
            "source_wal_lsn": source_lsn,
            "message": "该步此前已在源库生效，本次为重试补登"
            if not applied
            else "本步已在源库原子提交",
        }
        self._store.mark_step_done(execution_id, step_no, result)
        refreshed = self._store.get_rollout(execution_id)
        return {
            "execution_id": execution_id,
            "step_no": step_no,
            "step_result": result,
            "rollout": refreshed,
        }
