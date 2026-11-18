"""上线顺序规划器：依据依赖兼容版本对求每一步都兼容的升级顺序。

语义约定
--------
- 一次上线涉及 1..4 件制品，每件给出目标版本与 SHA-256；
- 一条依赖边 (artifact_no -> depends_on) 带若干「兼容版本对」
  [(depends_on 的版本, artifact_no 的版本), ...]，**只有列出的版本对可共存**；
- 未声明依赖的制品不受任何限制；
- 兼容约束对上线全程有效：起始目录、每个中间状态、最终状态都必须满足；
- 制品数量上限为 4，直接枚举全部排列（最多 4! = 24），
  取第一个完全兼容的顺序（按制品编号字典序枚举，结果确定）；
- 不存在每步都兼容的顺序时抛出 NoSafeOrder，禁止发起上线。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from itertools import permutations
from typing import Any, Iterable

MAX_ARTIFACTS = 4


class PlanError(ValueError):
    """规划输入本身有误（重复编号、未知制品、版本对重复等）。"""


class NoSafeOrder(ValueError):
    """所有排列都存在不兼容的中间状态，无安全上线顺序。"""


@dataclass(frozen=True)
class Target:
    artifact_no: int
    target_version: str
    sha256: str


@dataclass(frozen=True)
class Dependency:
    """artifact_no 依赖 depends_on；pairs 中列出可共存的版本对。

    pair = (depends_on_version, artifact_no_version)。
    """

    artifact_no: int
    depends_on: int
    pairs: frozenset[tuple[str, str]]


@dataclass
class RolloutPlan:
    point_lsn: str
    targets: list[Target]
    dependencies: list[Dependency]
    order: list[int]
    states: list[dict[int, str]] = field(default_factory=list)

    @property
    def steps(self) -> list[dict[str, Any]]:
        result = []
        target_by_no = {t.artifact_no: t for t in self.targets}
        for step_no, no in enumerate(self.order, start=1):
            result.append(
                {
                    "step_no": step_no,
                    "artifact_no": no,
                    "target_version": target_by_no[no].target_version,
                    "sha256": target_by_no[no].sha256,
                }
            )
        return result


def _edge_ok(dep: Dependency, versions: dict[int, str]) -> bool:
    """检查一条依赖边在给定版本快照下是否兼容（缺件视为不限制该边）。"""
    if dep.artifact_no not in versions or dep.depends_on not in versions:
        return True  # 编号不存在/已删除：无共存关系可言，不施加约束
    return (versions[dep.depends_on], versions[dep.artifact_no]) in dep.pairs


def state_compatible(
    versions: dict[int, str], deps: Iterable[Dependency]
) -> list[Dependency]:
    """返回在该状态下不兼容的依赖边列表（空列表 = 完全兼容）。"""
    return [d for d in deps if not _edge_ok(d, versions)]


def _describe_violation(dep: Dependency, versions: dict[int, str]) -> str:
    a = versions.get(dep.artifact_no, "<缺件>")
    b = versions.get(dep.depends_on, "<缺件>")
    allowed = ", ".join(f"({dv}↔{av})" for dv, av in sorted(dep.pairs))
    return (
        f"制品 {dep.artifact_no}(版本 {a}) 与依赖 {dep.depends_on}(版本 {b}) "
        f"不在兼容版本对中；允许的对: {allowed}"
    )


def plan_order(
    base_versions: dict[int, str],
    targets: list[Target],
    dependencies: list[Dependency],
) -> RolloutPlan:
    """求一个每一步（含起始与终态）都兼容的上线顺序。

    base_versions: 所选已捕获提交点处的整目录版本快照。
    """
    if not targets:
        raise PlanError("至少需要 1 件制品")
    if len(targets) > MAX_ARTIFACTS:
        raise PlanError(f"一次最多升级 {MAX_ARTIFACTS} 件制品")

    nos = [t.artifact_no for t in targets]
    if len(set(nos)) != len(nos):
        raise PlanError("制品编号在目标列表中重复")

    target_by_no = {t.artifact_no: t for t in targets}
    for t in targets:
        current = base_versions.get(t.artifact_no)
        if current is None:
            raise PlanError(
                f"制品 {t.artifact_no} 在所选提交点的目录中不存在，无法升级"
            )
        if current == t.target_version:
            raise PlanError(
                f"制品 {t.artifact_no} 目标版本 {t.target_version} 与当前版本相同，"
                "无需上线"
            )

    # 依赖边一致性检查
    seen_edges: set[tuple[int, int]] = set()
    for dep in dependencies:
        edge = (dep.artifact_no, dep.depends_on)
        if edge in seen_edges:
            raise PlanError(f"依赖边 {edge} 重复声明，请合并其版本对")
        seen_edges.add(edge)
        if not dep.pairs:
            raise PlanError(f"依赖边 {edge} 至少需要一个兼容版本对")
        if dep.artifact_no not in target_by_no:
            raise PlanError(
                f"依赖边的发起方制品 {dep.artifact_no} 不在本次上线目标中"
            )
        for dv, av in dep.pairs:
            if not dv or not av:
                raise PlanError(f"依赖边 {edge} 存在空版本")

    # 起始状态本身必须兼容，否则没有任何安全顺序
    start_violations = state_compatible(base_versions, dependencies)
    if start_violations:
        raise NoSafeOrder(
            "起始目录已存在不兼容组合："
            + "；".join(_describe_violation(d, base_versions) for d in start_violations)
        )

    # 枚举所有升级顺序（按编号字典序，结果确定），找全程兼容者
    tried: list[str] = []
    for order in permutations(sorted(nos)):
        versions = dict(base_versions)
        states = [dict(versions)]
        safe = True
        for no in order:
            versions[no] = target_by_no[no].target_version
            violations = state_compatible(versions, dependencies)
            if violations:
                safe = False
                break
            states.append(dict(versions))
        tried.append("→".join(str(n) for n in order))
        if safe:
            return RolloutPlan(
                point_lsn="",
                targets=list(targets),
                dependencies=list(dependencies),
                order=list(order),
                states=states,
            )

    raise NoSafeOrder(
        "不存在每一步都兼容的上线顺序；已尝试排列: " + ", ".join(tried)
    )
