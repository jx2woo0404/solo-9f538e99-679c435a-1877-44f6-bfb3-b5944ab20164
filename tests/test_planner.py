"""上线顺序规划器单元测试：python3 -m unittest tests.test_planner -v"""
import unittest

from app.planner import (
    Dependency,
    NoSafeOrder,
    PlanError,
    Target,
    plan_order,
)

SHA = "a" * 64


def t(no: int, ver: str) -> Target:
    return Target(artifact_no=no, target_version=ver, sha256=SHA)


class PlannerTest(unittest.TestCase):
    def test_no_dependencies_any_order(self):
        # 未声明依赖的制品不受限制：按编号字典序给出顺序
        base = {1: "1.0", 2: "1.0", 3: "1.0"}
        plan = plan_order(base, [t(3, "2.0"), t(1, "2.0"), t(2, "2.0")], [])
        self.assertEqual(plan.order, [1, 2, 3])
        self.assertEqual(len(plan.states), 4)  # 起始 + 每步后

    def test_dependency_forces_order(self):
        # A(1) 依赖 B(2)：只有 B 升级到 2.0 后 A 才能升 2.0
        base = {1: "1.0", 2: "1.0"}
        dep = Dependency(
            artifact_no=1,
            depends_on=2,
            pairs=frozenset({("1.0", "1.0"), ("2.0", "1.0"), ("2.0", "2.0")}),
        )
        plan = plan_order(base, [t(1, "2.0"), t(2, "2.0")], [dep])
        self.assertEqual(plan.order, [2, 1])

    def test_no_safe_order_when_intermediate_incompatible(self):
        # 只允许终态对 (B=2.0, A=2.0)，但 A 先于 B 或 B 先于 A 都会经过
        # 一个不兼容的中间状态 → 无安全顺序
        base = {1: "1.0", 2: "1.0"}
        dep = Dependency(
            artifact_no=1, depends_on=2, pairs=frozenset({("2.0", "2.0")})
        )
        with self.assertRaises(NoSafeOrder):
            plan_order(base, [t(1, "2.0"), t(2, "2.0")], [dep])

    def test_starting_state_incompatible_rejected(self):
        base = {1: "1.0", 2: "1.0"}
        dep = Dependency(
            artifact_no=1, depends_on=2, pairs=frozenset({("9.0", "9.0")})
        )
        with self.assertRaises(NoSafeOrder):
            plan_order(base, [t(1, "2.0")], [dep])

    def test_three_artifact_chain(self):
        # 1 依赖 2，2 依赖 3：唯一安全顺序 3 → 2 → 1
        base = {1: "1.0", 2: "1.0", 3: "1.0"}
        d12 = Dependency(
            1, 2, frozenset({("1.0", "1.0"), ("2.0", "1.0"), ("2.0", "2.0")})
        )
        d23 = Dependency(
            2, 3, frozenset({("1.0", "1.0"), ("2.0", "1.0"), ("2.0", "2.0")})
        )
        plan = plan_order(base, [t(1, "2.0"), t(2, "2.0"), t(3, "2.0")], [d12, d23])
        self.assertEqual(plan.order, [3, 2, 1])
        # 每个中间状态都兼容
        from app.planner import state_compatible

        for st in plan.states:
            self.assertEqual(state_compatible(st, [d12, d23]), [])

    def test_undeclared_artifact_unrestricted(self):
        # 制品 9 不参与任何依赖边，升级它不受限制
        base = {1: "1.0", 2: "1.0", 9: "5.0"}
        dep = Dependency(
            1, 2, frozenset({("1.0", "1.0"), ("2.0", "1.0"), ("2.0", "2.0")})
        )
        plan = plan_order(base, [t(1, "2.0"), t(2, "2.0"), t(9, "6.0")], [dep])
        self.assertIn(9, plan.order)
        self.assertEqual(
            [n for n in plan.order if n in (1, 2)], [2, 1]
        )  # 受约束的两件相对顺序不变

    def test_input_validation(self):
        with self.assertRaises(PlanError):
            plan_order({1: "1"}, [t(1, "1")], [])  # 目标版本与当前相同
        with self.assertRaises(PlanError):
            plan_order({}, [t(1, "2")], [])  # 制品不存在
        with self.assertRaises(PlanError):
            plan_order({1: "1", 2: "1"}, [t(1, "2"), t(1, "3")], [])  # 重复编号
        with self.assertRaises(PlanError):
            plan_order(
                {1: "1"},
                [t(1, "2")],
                [Dependency(1, 2, frozenset())],  # 空版本对
            )
        with self.assertRaises(PlanError):
            plan_order({1: "1"}, [], [])  # 无目标
        with self.assertRaises(PlanError):
            plan_order(
                {1: "1"},
                [t(1, "2")],
                [Dependency(8, 2, frozenset({("1", "1")}))],  # 发起方不在目标中
            )

    def test_max_four_artifacts(self):
        base = {i: "1.0" for i in range(1, 6)}
        with self.assertRaises(PlanError):
            plan_order(base, [t(i, "2.0") for i in range(1, 6)], [])


if __name__ == "__main__":
    unittest.main()
