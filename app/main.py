"""FastAPI 历史查询网页：源目录成组修改、提交点查询、捕获进度。

初始化未完成（phase != STREAMING）时，所有历史查询接口返回 503，
不对外开放尚未完整的历史；源目录修改走源库自身事务，不受此限制。
"""
from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import Annotated, Literal, Union

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field, field_validator

from .capture import CaptureWorker
from .config import settings
from .planner import (
    MAX_ARTIFACTS,
    Dependency,
    NoSafeOrder,
    PlanError,
    RolloutPlan,
    Target,
    plan_order,
)
from .rollout import (
    RolloutConflict,
    RolloutExecutor,
    RolloutStateError,
    RolloutStore,
    new_execution_id,
)
from .source import SourceDB, SourceError
from .storage import HistoryStore, lsn_to_num

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("web")

SHA256_RE = r"^[0-9a-fA-F]{64}$"


def _check_sha(v: str) -> str:
    import re

    if not re.match(SHA256_RE, v):
        raise ValueError("sha256 必须是 64 位十六进制")
    return v


class _Columns(BaseModel):
    """增/改共用的四列固定字段，严格拒绝额外列。"""

    artifact_no: int = Field(gt=0)
    service_name: str = Field(min_length=1, max_length=200)
    version: str = Field(min_length=1, max_length=100)
    sha256: str

    @field_validator("sha256")
    @classmethod
    def _sha(cls, v: str) -> str:
        return _check_sha(v)


class InsertOp(_Columns):
    op: Literal["insert"]


class UpdateOp(_Columns):
    op: Literal["update"]


class DeleteOp(BaseModel):
    op: Literal["delete"]
    artifact_no: int = Field(gt=0)


AnyOp = Annotated[
    Union[InsertOp, UpdateOp, DeleteOp], Field(discriminator="op")
]


class BatchRequest(BaseModel):
    operations: list[AnyOp] = Field(min_length=1)


# ------------------------------------------------------------- 上线规划/执行
class TargetIn(BaseModel):
    artifact_no: int = Field(gt=0)
    target_version: str = Field(min_length=1, max_length=100)
    sha256: str

    @field_validator("sha256")
    @classmethod
    def _sha(cls, v: str) -> str:
        return _check_sha(v)


class DependencyIn(BaseModel):
    """制品 artifact_no 依赖 depends_on；pairs 列出可共存的
    (depends_on_version, artifact_no_version) 版本对，只有列出的对可共存。"""

    artifact_no: int = Field(gt=0)
    depends_on: int = Field(gt=0)
    pairs: list[tuple[str, str]] = Field(min_length=1)

    @field_validator("pairs")
    @classmethod
    def _no_empty(cls, v: list[tuple[str, str]]) -> list[tuple[str, str]]:
        for dv, av in v:
            if not dv or not av:
                raise ValueError("版本对中的版本不能为空")
        if len(set(v)) != len(v):
            raise ValueError("版本对存在重复")
        return v


class RolloutCreateRequest(BaseModel):
    point: str = Field(description="已捕获提交点 LSN，如 0/16B3748")
    targets: list[TargetIn] = Field(min_length=1, max_length=MAX_ARTIFACTS)
    dependencies: list[DependencyIn] = Field(default_factory=list)


class StepSubmitRequest(BaseModel):
    step_no: int = Field(gt=0)


store = HistoryStore(settings.sqlite_path)
rollout_store = RolloutStore(settings.rollout_sqlite_path)
source = SourceDB(settings)
worker = CaptureWorker(store, source, settings)
executor = RolloutExecutor(rollout_store, source)


@asynccontextmanager
async def lifespan(app: FastAPI):
    worker.start()
    try:
        yield
    finally:
        worker.stop()
        store.close()
        rollout_store.close()


app = FastAPI(title="制品目录历史查询", lifespan=lifespan)


def _require_ready() -> None:
    if not store.is_ready():
        progress = store.get_progress()
        raise HTTPException(
            status_code=503,
            detail={
                "message": "捕获初始化尚未完成，历史暂不开放",
                "phase": progress.get("phase"),
                "last_error": progress.get("last_error"),
            },
        )


# --------------------------------------------------------------------- 页面
@app.get("/", include_in_schema=False)
def index() -> FileResponse:
    return FileResponse(
        os.path.join(os.path.dirname(__file__), "static", "index.html")
    )


# --------------------------------------------------------------------- 进度
@app.get("/api/progress")
def api_progress() -> dict:
    return store.get_progress()


# --------------------------------------------------------------- 源目录读写
@app.get("/api/source/artifacts")
def api_source_list() -> dict:
    return {"artifacts": source.list_artifacts()}


@app.get("/api/capture/lag")
def api_capture_lag() -> dict:
    """源目录现状 vs 已捕获历史的滞后对照。

    源目录直接查源 PostgreSQL；已捕获历史只取自 SQLite 仅增日志。
    两者分开展示：未捕获的更新只出现在 source 段，绝不写成历史。
    """
    _require_ready()
    tip_num = store.get_captured_tip_lsn_num()
    source_lsn = source.current_wal_lsn()
    lagging = None
    if tip_num is not None and source_lsn:
        try:
            lagging = lsn_to_num(source_lsn) > tip_num
        except (ValueError, IndexError):
            lagging = None
    points = store.get_points()
    tip_point = points[-1] if points else None
    captured_directory = (
        store.get_directory_at(tip_num) if tip_num is not None else []
    )
    return {
        "source_wal_lsn": source_lsn,
        "captured_tip_lsn": tip_point["lsn"] if tip_point else None,
        "captured_tip_lsn_num": tip_num,
        "lagging": lagging,
        "source_directory": source.list_artifacts(),
        "captured_directory_at_tip": captured_directory,
    }


@app.post("/api/source/operations")
def api_batch_write(req: BatchRequest) -> dict:
    """成组修改源目录；整组在一个源事务内提交，失败整体回滚。"""
    payload = [op.model_dump() for op in req.operations]
    try:
        result = source.apply_operations(payload)
    except SourceError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"源库错误: {exc}")
    result["operations"] = len(payload)
    return result


# ---------------------------------------------------------------- 历史查询
@app.get("/api/points")
def api_points() -> dict:
    _require_ready()
    return {"points": store.get_points()}


@app.get("/api/directory")
def api_directory(point: str) -> JSONResponse:
    """按提交点（LSN，如 0/16B3748）查看该时刻的整张目录。"""
    _require_ready()
    try:
        lsn_num = lsn_to_num(point)
    except (ValueError, IndexError):
        raise HTTPException(status_code=400, detail="point 必须是 LSN，形如 0/16B3748")
    points = store.get_points()
    valid_nums = {p["lsn_num"] for p in points}
    if lsn_num not in valid_nums:
        raise HTTPException(
            status_code=404,
            detail="该 LSN 不是已捕获的提交点，请先在 /api/points 中选择",
        )
    return JSONResponse(
        {
            "point": point,
            "point_lsn_num": lsn_num,
            "artifacts": store.get_directory_at(lsn_num),
        }
    )


@app.get("/api/history/{artifact_no}")
def api_artifact_history(artifact_no: int) -> dict:
    """单个制品编号的完整变更链；删除后重用编号，旧历史也全部保留。"""
    _require_ready()
    return {
        "artifact_no": artifact_no,
        "history": store.get_history_of(artifact_no),
    }


# ------------------------------------------------------------- 上线规划/执行
def _captured_directory(point: str) -> tuple[int, list[dict]]:
    try:
        lsn_num = lsn_to_num(point)
    except (ValueError, IndexError):
        raise HTTPException(status_code=400, detail="point 必须是 LSN，形如 0/16B3748")
    valid_nums = {p["lsn_num"] for p in store.get_points()}
    if lsn_num not in valid_nums:
        raise HTTPException(
            status_code=404,
            detail="该 LSN 不是已捕获的提交点，请先在 /api/points 中选择",
        )
    return lsn_num, store.get_directory_at(lsn_num)


def _build_expected_steps(
    plan: RolloutPlan, base_rows: dict[int, dict[str, str]]
) -> list[dict[int, dict[str, str]]]:
    """每步核对范围 = 目标制品 ∪ 所有依赖边触及的制品；
    expected[k] = 第 k 步执行前这些制品应有的版本/SHA。"""
    involved = {t.artifact_no for t in plan.targets}
    for d in plan.dependencies:
        involved.add(d.artifact_no)
        involved.add(d.depends_on)
    current = {
        no: {"version": row["version"], "sha256": row["sha256"]}
        for no, row in base_rows.items()
        if no in involved
    }
    expected: list[dict[int, dict[str, str]]] = []
    target_by_no = {t.artifact_no: t for t in plan.targets}
    for no in plan.order:
        # 执行前快照（= 上一步结束后的预期）
        expected.append({n: dict(v) for n, v in current.items()})
        t = target_by_no[no]
        current[no] = {"version": t.target_version, "sha256": t.sha256}
    return expected


@app.post("/api/rollouts/plan")
def api_rollout_plan(req: RolloutCreateRequest) -> dict:
    """只规划、不创建执行号：返回每步都兼容的上线顺序或明确的不兼容原因。"""
    _require_ready()
    lsn_num, directory = _captured_directory(req.point)
    base_rows = {row["artifact_no"]: row for row in directory}
    targets = [
        Target(
            artifact_no=t.artifact_no,
            target_version=t.target_version,
            sha256=t.sha256,
        )
        for t in req.targets
    ]
    deps = [
        Dependency(
            artifact_no=d.artifact_no,
            depends_on=d.depends_on,
            pairs=frozenset(d.pairs),
        )
        for d in req.dependencies
    ]
    try:
        plan = plan_order(
            {no: row["version"] for no, row in base_rows.items()}, targets, deps
        )
    except PlanError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except NoSafeOrder as exc:
        return JSONResponse(
            status_code=409,
            content={
                "safe": False,
                "point": req.point,
                "reason": str(exc),
            },
        )
    plan.point_lsn = req.point
    return {
        "safe": True,
        "point": req.point,
        "order": plan.order,
        "steps": plan.steps,
        "states": plan.states,
    }


@app.post("/api/rollouts")
def api_rollout_create(req: RolloutCreateRequest) -> dict:
    """确认规划后创建执行号；无安全顺序时 409，禁止发起。"""
    _require_ready()
    lsn_num, directory = _captured_directory(req.point)
    base_rows = {row["artifact_no"]: row for row in directory}
    targets = [
        Target(
            artifact_no=t.artifact_no,
            target_version=t.target_version,
            sha256=t.sha256,
        )
        for t in req.targets
    ]
    deps = [
        Dependency(
            artifact_no=d.artifact_no,
            depends_on=d.depends_on,
            pairs=frozenset(d.pairs),
        )
        for d in req.dependencies
    ]
    try:
        plan = plan_order(
            {no: row["version"] for no, row in base_rows.items()}, targets, deps
        )
    except PlanError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except NoSafeOrder as exc:
        raise HTTPException(
            status_code=409,
            detail={"message": "无安全上线顺序，禁止发起", "reason": str(exc)},
        )
    plan.point_lsn = req.point
    expected_per_step = _build_expected_steps(plan, base_rows)
    execution_id = new_execution_id()
    rollout_store.create_rollout(
        execution_id, req.point, plan, base_rows, expected_per_step
    )
    log.info("rollout %s created at %s, order=%s", execution_id, req.point, plan.order)
    return rollout_store.get_rollout(execution_id)


@app.get("/api/rollouts")
def api_rollout_list() -> dict:
    return {"rollouts": rollout_store.list_rollouts()}


@app.get("/api/rollouts/{execution_id}")
def api_rollout_get(execution_id: str) -> dict:
    rollout = rollout_store.get_rollout(execution_id)
    if rollout is None:
        raise HTTPException(status_code=404, detail="执行号不存在")
    return rollout


@app.post("/api/rollouts/{execution_id}/steps")
def api_rollout_step(execution_id: str, req: StepSubmitRequest) -> dict:
    """提交下一步：源库核对 + 原子提交 + 进度同登；重试同一步只回已有结果。"""
    if rollout_store.get_rollout(execution_id) is None:
        raise HTTPException(status_code=404, detail="执行号不存在")
    try:
        return executor.submit_step(execution_id, req.step_no)
    except RolloutStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except RolloutConflict as exc:
        rollout_store.mark_aborted(execution_id, str(exc))
        raise HTTPException(
            status_code=409,
            detail={
                "message": "上线已中止，已提交步骤保留，剩余步骤不再执行",
                "reason": str(exc),
                "rollout": rollout_store.get_rollout(execution_id),
            },
        )
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc))
