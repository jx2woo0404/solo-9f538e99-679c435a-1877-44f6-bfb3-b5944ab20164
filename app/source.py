"""源 PostgreSQL 访问：固定结构的增/改/删、快照基线、复制槽推进。

所有写接口都只操作 artifacts 表的四列固定结构，不接受任意 SQL。
"""
from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

import psycopg2
import psycopg2.extras

from .config import Settings

FIXED_COLUMNS = ("artifact_no", "service_name", "version", "sha256")


class SourceError(Exception):
    pass


class RolloutConflict(Exception):
    """上线步骤核对发现源目录已偏离上一步预期（外部改动），必须中止。"""


class SourceDB:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    @contextmanager
    def connect(self) -> Iterator[psycopg2.extensions.connection]:
        conn = psycopg2.connect(self._settings.pg_dsn)
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def ensure_schema(self) -> None:
        """幂等建表 + 空表播种（固定结构，无 DDL 变更通道）。"""
        import os

        sql_path = os.path.join(
            os.path.dirname(os.path.dirname(__file__)), "init", "01_schema.sql"
        )
        with self.connect() as conn, conn.cursor() as cur:
            with open(sql_path, "r", encoding="utf-8") as fh:
                cur.execute(fh.read())

    # ------------------------------------------------------------- 业务写入
    def apply_operations(self, operations: list[dict[str, Any]]) -> dict[str, Any]:
        """成组修改源目录：全部操作在同一个源事务里，要么全成功要么全回滚。"""
        inserted = updated = deleted = 0
        with self.connect() as conn, conn.cursor() as cur:
            for op in operations:
                kind = op["op"]
                if kind == "insert":
                    cur.execute(
                        "INSERT INTO artifacts(artifact_no, service_name, version,"
                        " sha256) VALUES (%s, %s, %s, %s)",
                        (
                            op["artifact_no"],
                            op["service_name"],
                            op["version"],
                            op["sha256"],
                        ),
                    )
                    inserted += 1
                elif kind == "update":
                    cur.execute(
                        "UPDATE artifacts SET service_name=%s, version=%s,"
                        " sha256=%s WHERE artifact_no=%s",
                        (
                            op["service_name"],
                            op["version"],
                            op["sha256"],
                            op["artifact_no"],
                        ),
                    )
                    if cur.rowcount == 0:
                        raise SourceError(
                            f"UPDATE 失败：artifact_no={op['artifact_no']} 不存在"
                        )
                    updated += 1
                elif kind == "delete":
                    cur.execute(
                        "DELETE FROM artifacts WHERE artifact_no=%s",
                        (op["artifact_no"],),
                    )
                    if cur.rowcount == 0:
                        raise SourceError(
                            f"DELETE 失败：artifact_no={op['artifact_no']} 不存在"
                        )
                    deleted += 1
                else:  # pydantic 已拦截，这里只是防御
                    raise SourceError(f"不支持的操作类型: {kind}")
        return {"inserted": inserted, "updated": updated, "deleted": deleted}

    def apply_rollout_step(
        self,
        artifact_no: int,
        target_version: str,
        sha256: str,
        involved_artifact_nos: list[int],
        expected_rows: dict[int | str, dict[str, str]],
    ) -> tuple[bool, dict[int, dict[str, str]], int, str]:
        """执行上线单步：核对 → 行锁 → 更新，全部在一个源事务内原子完成。

        expected_rows: {artifact_no: {"version","sha256"}}，上一步结束时
        全部相关制品应有的样子。任一相关行缺失或版本/SHA 不符：
        - 若当前制品恰好已是目标值且其余行仍符合预期 → 判定为「此前已生效」
          （源事务已提交但进度未落盘/响应丢失后的重试），幂等补登；
        - 否则回滚并抛 RolloutConflict，调用方必须中止执行号，不覆盖现值。

        返回 (applied, observed, source_xid, source_wal_lsn)。
        """
        # JSON 键为字符串，统一转 int
        expected = {int(k): v for k, v in expected_rows.items()}
        with self.connect() as conn, conn.cursor() as cur:
            # 1) 一次性锁住全部相关行（按编号排序，避免多事务交叉死锁）
            cur.execute(
                "SELECT artifact_no, service_name, version, sha256"
                " FROM artifacts WHERE artifact_no = ANY(%s)"
                " ORDER BY artifact_no FOR UPDATE",
                (involved_artifact_nos,),
            )
            observed_rows = {row[0]: dict(zip(FIXED_COLUMNS, row))
                             for row in cur.fetchall()}

            missing = [n for n in involved_artifact_nos if n not in observed_rows]
            mismatch: list[str] = []
            for n, exp in expected.items():
                cur_row = observed_rows.get(n)
                if cur_row is None:
                    continue  # 缺件统一在 missing 分支处理
                if cur_row["version"] != exp["version"] or cur_row["sha256"] != exp["sha256"]:
                    mismatch.append(
                        f"制品 {n} 现值(version={cur_row['version']},"
                        f" sha256={cur_row['sha256'][:12]}…) 与预期"
                        f"(version={exp['version']},"
                        f" sha256={exp['sha256'][:12]}…) 不符"
                    )

            target_row = observed_rows.get(artifact_no)
            already_applied = (
                target_row is not None
                and target_row["version"] == target_version
                and target_row["sha256"] == sha256
            )

            if missing:
                raise RolloutConflict(
                    "源目录已被普通 SQL 或其他网页操作改动，"
                    "为避免覆盖现值，本执行号中止；已提交步骤保留。详情: 相关制品"
                    "已从源目录消失: " + ",".join(map(str, missing))
                )

            if mismatch:
                # 唯一允许的偏离：本步制品此前已更新到目标值（源事务已提交、
                # 响应丢失/进度未落盘后的重试），且其余相关行仍完全符合预期。
                other_mismatch = [m for m in mismatch if not m.startswith(f"制品 {artifact_no} ")]
                if already_applied and not other_mismatch:
                    pass  # 落入下方 already_applied 幂等分支
                else:
                    raise RolloutConflict(
                        "源目录已被普通 SQL 或其他网页操作改动，"
                        "为避免覆盖现值，本执行号中止；已提交步骤保留。详情: "
                        + "；".join(mismatch)
                    )

            if already_applied:
                applied = False  # 源库此前已生效，本次不重复 UPDATE
            else:
                cur.execute(
                    "UPDATE artifacts SET version=%s, sha256=%s"
                    " WHERE artifact_no=%s",
                    (target_version, sha256, artifact_no),
                )
                if cur.rowcount == 0:
                    # 理论上前面的锁查询已覆盖，防御性处理
                    raise RolloutConflict(
                        f"制品 {artifact_no} 在更新时已不存在"
                    )
                applied = True

            cur.execute("SELECT txid_current(), pg_current_wal_lsn()::text")
            source_xid, source_lsn = cur.fetchone()
        return applied, observed_rows, int(source_xid), str(source_lsn)

    def list_artifacts(self) -> list[dict[str, Any]]:
        with self.connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT artifact_no, service_name, version, sha256"
                " FROM artifacts ORDER BY artifact_no"
            )
            return [dict(zip(FIXED_COLUMNS, row)) for row in cur.fetchall()]

    def current_wal_lsn(self) -> str | None:
        """源库当前 WAL 写入位置，用于展示捕获滞后。"""
        try:
            with self.connect() as conn, conn.cursor() as cur:
                cur.execute("SELECT pg_current_wal_lsn()::text")
                return str(cur.fetchone()[0])
        except Exception:
            return None

    # ------------------------------------------------------------- 复制槽
    def slot_exists(self, slot_name: str) -> bool:
        with self.connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s",
                (slot_name,),
            )
            return cur.fetchone() is not None

    def create_slot_with_snapshot(
        self, slot_name: str
    ) -> tuple[str, psycopg2.extensions.connection, str]:
        """创建逻辑复制槽并返回 (consistent_point LSN, 持有快照的连接, snapshot_id)。

        在一条普通连接的事务里先建槽（拿到槽的一致性 LSN），再
        pg_export_snapshot() 导出同一时刻快照；事务在基线读取完成前保持
        打开，另一条普通连接 SET TRANSACTION SNAPSHOT 复用该快照做基线，
        保证基线与复制流起点严格一致。兼容 PG 14/15/16。
        """
        conn = psycopg2.connect(self._settings.pg_dsn)
        conn.autocommit = False
        cur = conn.cursor()
        try:
            cur.execute("BEGIN")
            cur.execute(
                "SELECT lsn::text FROM pg_create_logical_replication_slot(%s, %s)",
                (slot_name, "test_decoding"),
            )
            consistent_lsn = cur.fetchone()[0]
            cur.execute("SELECT pg_export_snapshot()")
            snapshot_id = cur.fetchone()[0]
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            raise
        return consistent_lsn, conn, snapshot_id

    def baseline_rows_using_snapshot(self, snapshot_id: str) -> list[tuple]:
        """在普通连接上复用导出快照，读取基线时刻整目录。"""
        conn = psycopg2.connect(self._settings.pg_dsn)
        try:
            conn.autocommit = False
            with conn.cursor() as cur:
                cur.execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                cur.execute("SET TRANSACTION SNAPSHOT %s", (snapshot_id,))
                cur.execute(
                    "SELECT artifact_no, service_name, version, sha256"
                    " FROM artifacts ORDER BY artifact_no"
                )
                rows = cur.fetchall()
            conn.rollback()  # 只读事务，回滚即可释放快照引用
            return rows
        finally:
            conn.close()
