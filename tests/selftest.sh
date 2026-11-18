#!/usr/bin/env bash
# 端到端自测：在本机用便携 PostgreSQL + uvicorn 跑全链路验证。
# 用法：bash tests/selftest.sh
# 不依赖 Docker；Docker Compose 场景的启动方式见 README。
set -u
cd "$(dirname "$0")/.."
REPO=$PWD

# ------------------------------------------------------------- 环境定位
PGBIN=${PGBIN:-/tmp/pgdeb/extracted/usr/lib/postgresql/15/bin}
PGCLIENT=${PGCLIENT:-/tmp/pgdeb/extracted/usr/lib/postgresql/15/bin}
# 便携解包的 PG 依赖库（libLLVM/libldap 等）；系统已装时该目录可不存在
if [ -d /tmp/pgdeb/extracted/usr/lib/x86_64-linux-gnu ]; then
  export LD_LIBRARY_PATH="/tmp/pgdeb/extracted/usr/lib/x86_64-linux-gnu:${LD_LIBRARY_PATH:-}"
fi
export PATH="$PGCLIENT:$PGBIN:$PATH"
PGDATA=${PGDATA:-/tmp/selftest-pgdata}
PGPORT=55433
PGSOCK=/tmp/selftest-pgsock
SQLDIR=/tmp/selftest-sqlite
APPPORT=8011
BASE="http://127.0.0.1:$APPPORT"
SHA64="a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90"
DSN="host=$PGSOCK port=$PGPORT dbname=postgres user=postgres"
PASS=0; FAIL=0

ok()   { echo "PASS: $1"; PASS=$((PASS+1)); }
bad()  { echo "FAIL: $1"; FAIL=$((FAIL+1)); }
check(){ if [ "$1" = "$2" ]; then ok "$3"; else bad "$3 (got '$1' want '$2')"; fi; }
api()  { curl -s -m 10 "http://127.0.0.1:$APPPORT$1"; }
wait_phase(){ # wait_phase <expected> <timeout_s>
  local want=$1 deadline=$((SECONDS+$2))
  while [ "$SECONDS" -lt "$deadline" ]; do
    [ "$(api /api/progress | jq -r .phase)" = "$want" ] && return 0
    sleep 0.5
  done
  return 1
}
start_app(){ # start_app <sqlite_dir> [init_sleep_ms]
  local dir=$1 sleep_ms=${2:-0}
  stop_app
  for _ in $(seq 1 20); do
    curl -s -m 1 "http://127.0.0.1:$APPPORT/api/progress" >/dev/null 2>&1 || break
    sleep 0.5
  done
  mkdir -p "$dir"
  PG_DSN="$DSN" SQLITE_PATH="$dir/history.db" ROLLOUT_SQLITE_PATH="$dir/rollouts.db" \
    CAPTURE_INIT_SLEEP_MS="$sleep_ms" \
    setsid nohup python3 -m uvicorn app.main:app --host 127.0.0.1 \
    --port "$APPPORT" > /tmp/selftest-app.log 2>&1 < /dev/null &
  local new_pid=$!
  echo "$new_pid" > /tmp/selftest-app.pid
  _wait_app_ready "$new_pid"
}
_wait_app_ready(){ # _wait_app_ready <expected_pid>
  local expected=$1
  for _ in $(seq 1 40); do
    if ! kill -0 "$expected" 2>/dev/null; then
      echo "new app exited early:"; cat /tmp/selftest-app.log; return 1
    fi
    if curl -s -m 1 "http://127.0.0.1:$APPPORT/api/progress" >/dev/null 2>&1; then
      # 确认响应者确实是新进程而不是占用端口的旧实例
      [ "$(app_pid)" = "$expected" ] && return 0
    fi
    sleep 0.5
  done
  echo "app failed to become ready:"; cat /tmp/selftest-app.log; return 1
}
stop_app(){
  local pid
  pid=$(app_pid)
  [ -n "$pid" ] && kill $pid 2>/dev/null || true
  for _ in $(seq 1 20); do
    app_pid | grep -q . || return 0
    sleep 0.5
  done
}
force_kill_app(){
  local pid
  pid=$(app_pid)
  [ -n "$pid" ] && kill -9 $pid 2>/dev/null || true
  sleep 1
}
app_pid(){ ps -eo pid,comm,args | awk '$2=="python3" && /uvicorn app.main:app/ {print $1}'; }
pg_ctl_q(){ pg_ctl -D "$PGDATA" -l /tmp/selftest-pg.log "$@"; }

cleanup(){
  stop_app || true
  pg_ctl_q stop -m fast >/dev/null 2>&1 || true
}
trap cleanup EXIT

# ------------------------------------------------------------- 0. 准备源库
echo "=== 0. 准备全新源 PostgreSQL（wal_level=logical）==="
pg_ctl_q stop -m fast >/dev/null 2>&1 || true
rm -rf "$PGDATA" "$PGSOCK" "$SQLDIR"; mkdir -p "$PGSOCK"
initdb -D "$PGDATA" -U postgres --auth=trust -E UTF8 --no-sync >/dev/null
cat >> "$PGDATA/postgresql.conf" <<EOF
port = $PGPORT
unix_socket_directories = '$PGSOCK'
listen_addresses = ''
wal_level = logical
max_wal_senders = 10
max_replication_slots = 10
EOF
pg_ctl_q start -w >/dev/null
psql -h "$PGSOCK" -p "$PGPORT" -U postgres -q -f init/01_schema.sql
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc 'select count(*) from artifacts')" \
      "3" "源表初始化 3 行示例数据"

# ------------------------------------------------------------- 1. 初始化未完成不开放历史（503）
echo "=== 1. 初始化窗口历史接口 503 ==="
start_app "$SQLDIR" 8000
sleep 1
code=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/api/points")
check "$code" "503" "INITIALIZING 期间 /api/points 返回 503"
code=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/api/directory?point=0/1")
check "$code" "503" "INITIALIZING 期间 /api/directory 返回 503"
check "$(api /api/progress | jq -r .phase)" "INITIALIZING" "进度接口暴露 INITIALIZING"
wait_phase STREAMING 15 && ok "初始化完成进入 STREAMING" || bad "初始化超时"
base_lsn=$(api /api/points | jq -r '.points[]|select(.kind=="BASELINE").lsn')
[ -n "$base_lsn" ] && ok "基线提交点存在: $base_lsn" || bad "缺少基线提交点"
check "$(api "/api/directory?point=$base_lsn" | jq '.artifacts|length')" "3" "基线目录 3 行"

# ------------------------------------------------------------- 2. 基线前开始、基线后提交的事务不漏
echo "=== 2. 跨基线事务（初始化窗口开启，基线后提交）==="
stop_app; sleep 1
rm -rf "$SQLDIR"
# 同步等待旧槽完全删除，避免新实例误走 resume 分支
for _ in $(seq 1 20); do
  psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
    "select pg_drop_replication_slot(slot_name) from pg_replication_slots" 2>/dev/null || true
  n=$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
    "select count(*) from pg_replication_slots")
  [ "$n" = "0" ] && break
  sleep 0.5
done
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "select count(*) from pg_replication_slots")" "0" "旧复制槽已彻底删除，确保走全新基线"
# 清理历史失败运行可能残留的测试行（应用已停，不会再写入），
# 把源目录恢复到与 init/01_schema.sql 一致的 3 行初始状态
psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "delete from artifacts where artifact_no not in (1001,1002,1003)" >/dev/null
psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "insert into artifacts values
   (1001,'billing-gateway','1.4.2','a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90'),
   (1002,'risk-engine','2.7.0','0f1e2d3c4b5a69788796a5b4c3d2e1f009182736455463728190aabbccddeeff'),
   (1003,'notify-hub','0.9.3','ffeeddccbbaa9988776655443322110099887766554433221100998877665544')
   on conflict do nothing" >/dev/null
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc "select count(*) from artifacts")" \
      "3" "源目录已重置为 3 行初始状态"
# 用应用内置测试钩子确定性构造"基线前开始、基线后提交"的事务：
# 应用在建槽/基线前打开源事务写入 2001 并持有，基线落盘后才提交。
start_app_hook(){
  stop_app
  for _ in $(seq 1 20); do
    curl -s -m 1 "http://127.0.0.1:$APPPORT/api/progress" >/dev/null 2>&1 || break
    sleep 0.5
  done
  mkdir -p "$SQLDIR"
  PG_DSN="$DSN" SQLITE_PATH="$SQLDIR/history.db" ROLLOUT_SQLITE_PATH="$SQLDIR/rollouts.db" \
    TEST_INFLIGHT_ARTIFACT_NO=2001 TEST_INFLIGHT_SLEEP_S=3 \
    setsid nohup python3 -m uvicorn app.main:app --host 127.0.0.1 \
    --port "$APPPORT" > /tmp/selftest-app.log 2>&1 < /dev/null &
  local new_pid=$!
  echo "$new_pid" > /tmp/selftest-app.pid
  _wait_app_ready "$new_pid"
}
start_app_hook || bad "带钩子的应用启动失败"
wait_phase STREAMING 20 || bad "钩子场景初始化超时"
grep -q "TEST hook: inflight transaction opened" /tmp/selftest-app.log \
  && ok "测试钩子事务已在基线前打开" \
  || bad "测试钩子未生效: $(grep -c 'TEST hook' /tmp/selftest-app.log)"
# 基线快照里不允许出现 2001（事务尚未提交）
new_base=$(api /api/points | jq -r '.points[]|select(.kind=="BASELINE").lsn')
check "$(api "/api/directory?point=$new_base" | jq '[.artifacts[]|select(.artifact_no==2001)]|length')" \
      "0" "跨基线事务未混入基线快照（不重）"
# 等钩子事务在基线后提交并被复制流捕获
for _ in $(seq 1 30); do
  n=$(api /api/history/2001 | jq '[.history[]|select(.change_type=="INSERT")]|length')
  [ "$n" = "1" ] && break
  sleep 1
done
found=$(api /api/history/2001 | jq '[.history[]|select(.change_type=="INSERT")]|length')
check "$found" "1" "基线前开始、基线后提交的事务被复制流补捕获，无遗漏"
sleep 2
inflight_lsn=$(api /api/points | jq -r '.points[-1].lsn')
check "$(api "/api/directory?point=$inflight_lsn" | jq '[.artifacts[]|select(.artifact_no==2001)]|length')" \
      "1" "跨基线事务在其提交点目录中可见"

# ------------------------------------------------------------- 3. 多行事务整体可见 + 删除后重用编号
echo "=== 3. 多行事务原子性与编号重用 ==="
curl -s -X POST "$BASE/api/source/operations" -H 'Content-Type: application/json' -d "{
 \"operations\":[
  {\"op\":\"insert\",\"artifact_no\":3001,\"service_name\":\"g1\",\"version\":\"1\",\"sha256\":\"$SHA64\"},
  {\"op\":\"insert\",\"artifact_no\":3002,\"service_name\":\"g2\",\"version\":\"1\",\"sha256\":\"$SHA64\"},
  {\"op\":\"delete\",\"artifact_no\":1002}
 ]}" >/dev/null
sleep 2
points=$(api /api/points | jq '[.points[]|select(.kind=="TXN" and .change_count>=3)]|length')
[ "$points" -ge 1 ] && ok "三行操作只产生一个提交点（整体可见）" || bad "多行事务被拆分"
latest=$(api /api/points | jq -r '.points[-1].lsn')
dir3001=$(api "/api/directory?point=$latest" | jq '[.artifacts[]|select(.artifact_no==3001)]|length')
dir1002=$(api "/api/directory?point=$latest" | jq '[.artifacts[]|select(.artifact_no==1002)]|length')
check "$dir3001" "1" "同事务插入的 3001 在提交点可见"
check "$dir1002" "0" "同事务删除的 1002 在提交点消失"
# 重用 1002
curl -s -X POST "$BASE/api/source/operations" -H 'Content-Type: application/json' -d "{
 \"operations\":[{\"op\":\"insert\",\"artifact_no\":1002,\"service_name\":\"reborn\",\"version\":\"2\",\"sha256\":\"$SHA64\"}]}" >/dev/null
sleep 2
chain=$(api /api/history/1002 | jq -r '[.history[].change_type]|join(",")')
case "$chain" in
  *BASELINE*DELETE*INSERT*) ok "删除后重用编号，旧历史完整保留: $chain" ;;
  *) bad "编号重用历史链异常: $chain" ;;
esac

# ------------------------------------------------------------- 4. 失败整组回滚 + 输入校验
echo "=== 4. 回滚与固定结构校验 ==="
code=$(curl -s -o /tmp/r.json -w '%{http_code}' -X POST "$BASE/api/source/operations" \
  -H 'Content-Type: application/json' -d "{
 \"operations\":[
  {\"op\":\"insert\",\"artifact_no\":9001,\"service_name\":\"ghost\",\"version\":\"1\",\"sha256\":\"$SHA64\"},
  {\"op\":\"delete\",\"artifact_no\":999999}
 ]}")
check "$code" "400" "组内失败返回 400"
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "select count(*) from artifacts where artifact_no=9001")" "0" "失败整组回滚，源库无残留"
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/source/operations" \
  -H 'Content-Type: application/json' -d '{"operations":[{"op":"insert","artifact_no":1,"service_name":"x","version":"1","sha256":"bad"}]}')
check "$code" "422" "非法 sha256 被 pydantic 拒绝"
code=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/api/directory?point=not-a-lsn")
check "$code" "400" "非法 LSN 参数 400"

# ------------------------------------------------------------- 5. 强杀应用后续接：无重复、无丢失、槽位不超前落盘
echo "=== 5. 强杀重启一致性 ==="
before_txns=$(api /api/progress | jq .captured_transactions)
curl -s -X POST "$BASE/api/source/operations" -H 'Content-Type: application/json' -d "{
 \"operations\":[{\"op\":\"update\",\"artifact_no\":1001,\"service_name\":\"billing-gateway\",\"version\":\"7.7.7\",\"sha256\":\"$SHA64\"}]}" >/dev/null
sleep 2
after_txns=$(api /api/progress | jq .captured_transactions)
[ "$after_txns" -gt "$before_txns" ] && ok "新事务已捕获 ($before_txns -> $after_txns)" || bad "新事务未捕获"
kill -9 "$(app_pid)" 2>/dev/null || true; sleep 2
start_app "$SQLDIR"
wait_phase STREAMING 15 || true
sleep 3
check "$(api /api/progress | jq .captured_transactions)" "$after_txns" "强杀重启后事务数不重复"
check "$(api /api/history/1001 | jq '[.history[]|select(.version=="7.7.7")]|length')" "1" "强杀前最后一次更新仍在"
flush=$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "select confirmed_flush_lsn from pg_replication_slots where slot_name='artifacts_history_slot'")
last=$(api /api/progress | jq -r .last_commit_lsn)
if [ -n "$flush" ] && [ -n "$last" ]; then
  fnum=$(python3 -c "h,l='$flush'.split('/');print((int(h,16)<<32)+int(l,16))")
  lnum=$(python3 -c "h,l='$last'.split('/');print((int(h,16)<<32)+int(l,16))")
  [ "$fnum" -le "$lnum" ] && ok "槽 confirmed_flush_lsn($flush) 不超前已落盘提交点($last)" \
                            || bad "槽位超前落盘位置: $flush > $last"
fi
# 重启后再写一条，验证续接后的流仍然工作
curl -s -X POST "$BASE/api/source/operations" -H 'Content-Type: application/json' -d "{
 \"operations\":[{\"op\":\"update\",\"artifact_no\":1001,\"service_name\":\"billing-gateway\",\"version\":\"8.8.8\",\"sha256\":\"$SHA64\"}]}" >/dev/null
sleep 2
check "$(api /api/history/1001 | jq '[.history[]|select(.version=="8.8.8")]|length')" "1" "续接后新变更继续被捕获"

# ------------------------------------------------------------- 6. 源库断连恢复
echo "=== 6. 源库重启后自动重连续接 ==="
pg_ctl_q restart -w >/dev/null
sleep 1
for _ in $(seq 1 20); do
  api /api/progress | jq -e '.phase=="STREAMING"' >/dev/null && break
  sleep 1
done
check "$(api /api/progress | jq -r .phase)" "STREAMING" "源库重启后应用自动恢复 STREAMING"
curl -s -X POST "$BASE/api/source/operations" -H 'Content-Type: application/json' -d "{
 \"operations\":[{\"op\":\"update\",\"artifact_no\":1001,\"service_name\":\"billing-gateway\",\"version\":\"9.9.9\",\"sha256\":\"$SHA64\"}]}" >/dev/null
sleep 2
check "$(api /api/history/1001 | jq '[.history[]|select(.version=="9.9.9")]|length')" "1" "断连恢复后的变更未丢失"

# ------------------------------------------------------------- 7. 持久化校验
echo "=== 7. 两侧持久化 ==="
[ -f "$SQLDIR/history.db" ] && ok "SQLite 历史库落盘: $SQLDIR/history.db" || bad "SQLite 未落盘"
[ -d "$PGDATA/pg_wal" ] && ok "PostgreSQL 数据目录持久化: $PGDATA" || bad "PG 数据目录缺失"

# ============================================================
# 8. 逐步上线：规划、原子步骤、并发改动中止、重试幂等、捕获滞后
# 专用制品 5001..5004，版本状态完全由本节控制，不受前序用例污染
# ============================================================
echo "=== 8. 逐步上线全链路 ==="
ROSHA1="1111111111111111111111111111111111111111111111111111111111111111"
ROSHA2="2222222222222222222222222222222222222222222222222222222222222222"
ROSHA3="3333333333333333333333333333333333333333333333333333333333333333"
ROSHA4="4444444444444444444444444444444444444444444444444444444444444444"
seed_fixture(){ # seed_fixture <no> <version> <sha>
  psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
    "insert into artifacts values ($1,'rollout-svc-$1','$2','$3')
     on conflict (artifact_no) do update set version=excluded.version,
       service_name=excluded.service_name, sha256=excluded.sha256" >/dev/null
}
seed_fixture 5001 "1.0.0" "$ROSHA1"
seed_fixture 5002 "1.0.0" "$ROSHA2"
seed_fixture 5003 "1.0.0" "$ROSHA3"
seed_fixture 5004 "1.0.0" "$ROSHA4"
# 等捕获追平，选最新已捕获提交点作为上线起始目录
for _ in $(seq 1 40); do
  lag=$(api /api/capture/lag | jq -r .lagging)
  [ "$lag" = "false" ] && break
  sleep 0.5
done
check "$lag" "false" "上线前捕获与源库同步（无滞后）"
POINT=$(api /api/points | jq -r '.points[-1].lsn')
[ -n "$POINT" ] && ok "选定起始提交点: $POINT" || bad "缺少起始提交点"

# 8.1 依赖约束决定上线顺序：5001 依赖 5002，必须先升 5002
echo "--- 8.1 规划：依赖强制顺序 ---"
PLAN=$(curl -s -X POST "$BASE/api/rollouts/plan" -H 'Content-Type: application/json' -d "{
  \"point\":\"$POINT\",
  \"targets\":[
    {\"artifact_no\":5001,\"target_version\":\"2.0.0\",\"sha256\":\"$ROSHA1\"},
    {\"artifact_no\":5002,\"target_version\":\"2.0.0\",\"sha256\":\"$ROSHA2\"}
  ],
  \"dependencies\":[{\"artifact_no\":5001,\"depends_on\":5002,\"pairs\":[
    [\"1.0.0\",\"1.0.0\"],[\"2.0.0\",\"1.0.0\"],[\"2.0.0\",\"2.0.0\"]
  ]}]
}")
check "$(echo "$PLAN" | jq -r .safe)" "true" "存在安全上线顺序"
check "$(echo "$PLAN" | jq -r '.order|join(",")')" "5002,5001" "规划顺序为先依赖方 5002 后发起方 5001"
check "$(echo "$PLAN" | jq '.steps|length')" "2" "规划共 2 步"
# 未声明依赖的制品不受限制：5003 单独升级可任意规划
PLAN_FREE=$(curl -s -X POST "$BASE/api/rollouts/plan" -H 'Content-Type: application/json' -d "{
  \"point\":\"$POINT\",
  \"targets\":[{\"artifact_no\":5003,\"target_version\":\"9.0.0\",\"sha256\":\"$ROSHA3\"}],
  \"dependencies\":[]
}")
check "$(echo "$PLAN_FREE" | jq -r .safe)" "true" "未声明依赖的制品不受限制"

# 8.2 无安全顺序时禁止发起（409）：中间状态必经过不兼容组合
echo "--- 8.2 无安全顺序禁止发起 ---"
code=$(curl -s -o /tmp/ro-noplan.json -w '%{http_code}' -X POST "$BASE/api/rollouts" \
  -H 'Content-Type: application/json' -d "{
  \"point\":\"$POINT\",
  \"targets\":[
    {\"artifact_no\":5001,\"target_version\":\"2.0.0\",\"sha256\":\"$ROSHA1\"},
    {\"artifact_no\":5002,\"target_version\":\"2.0.0\",\"sha256\":\"$ROSHA2\"}
  ],
  \"dependencies\":[{\"artifact_no\":5001,\"depends_on\":5002,\"pairs\":[
    [\"1.0.0\",\"1.0.0\"],[\"2.0.0\",\"2.0.0\"]
  ]}]
}")
check "$code" "409" "无安全顺序时创建执行号被拒绝（409）"
check "$(jq -r '.detail.message' /tmp/ro-noplan.json)" "无安全上线顺序，禁止发起" "拒绝原因明确"
code=$(curl -s -o /tmp/ro-plan409.json -w '%{http_code}' -X POST "$BASE/api/rollouts/plan" \
  -H 'Content-Type: application/json' -d "{
  \"point\":\"$POINT\",
  \"targets\":[
    {\"artifact_no\":5001,\"target_version\":\"2.0.0\",\"sha256\":\"$ROSHA1\"},
    {\"artifact_no\":5002,\"target_version\":\"2.0.0\",\"sha256\":\"$ROSHA2\"}
  ],
  \"dependencies\":[{\"artifact_no\":5001,\"depends_on\":5002,\"pairs\":[
    [\"1.0.0\",\"1.0.0\"],[\"2.0.0\",\"2.0.0\"]
  ]}]
}")
check "$code" "409" "规划接口对无安全顺序返回 409"
check "$(jq -r .safe /tmp/ro-plan409.json)" "false" "规划结果 safe=false"
# 输入校验：超过 4 件、未知制品、非法 sha
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/rollouts/plan" \
  -H 'Content-Type: application/json' -d "{
  \"point\":\"$POINT\",
  \"targets\":[
    {\"artifact_no\":5001,\"target_version\":\"2.0.0\",\"sha256\":\"$ROSHA1\"},
    {\"artifact_no\":5002,\"target_version\":\"2.0.0\",\"sha256\":\"$ROSHA2\"},
    {\"artifact_no\":5003,\"target_version\":\"2.0.0\",\"sha256\":\"$ROSHA3\"},
    {\"artifact_no\":5004,\"target_version\":\"2.0.0\",\"sha256\":\"$ROSHA4\"},
    {\"artifact_no\":1003,\"target_version\":\"2.0.0\",\"sha256\":\"$SHA64\"}
  ],
  \"dependencies\":[]}")
check "$code" "422" "超过 4 件制品被 pydantic 拒绝"
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/rollouts" \
  -H 'Content-Type: application/json' -d "{
  \"point\":\"$POINT\",
  \"targets\":[{\"artifact_no\":999999,\"target_version\":\"2.0.0\",\"sha256\":\"$ROSHA1\"}],
  \"dependencies\":[]}")
check "$code" "400" "起始目录不存在的制品被拒绝"

# 8.3 创建执行号并逐步提交
echo "--- 8.3 创建执行号与逐步原子提交 ---"
RO=$(curl -s -X POST "$BASE/api/rollouts" -H 'Content-Type: application/json' -d "{
  \"point\":\"$POINT\",
  \"targets\":[
    {\"artifact_no\":5001,\"target_version\":\"2.0.0\",\"sha256\":\"$ROSHA1\"},
    {\"artifact_no\":5002,\"target_version\":\"2.0.0\",\"sha256\":\"$ROSHA2\"}
  ],
  \"dependencies\":[{\"artifact_no\":5001,\"depends_on\":5002,\"pairs\":[
    [\"1.0.0\",\"1.0.0\"],[\"2.0.0\",\"1.0.0\"],[\"2.0.0\",\"2.0.0\"]
  ]}]
}")
EID=$(echo "$RO" | jq -r .execution_id)
[ "${EID#RO-}" != "$EID" ] && ok "执行号已生成: $EID" || bad "执行号格式异常: $EID"
check "$(echo "$RO" | jq -r .status)" "ACTIVE" "新执行号状态 ACTIVE"
check "$(echo "$RO" | jq -r '.steps|length')" "2" "执行号含 2 个 PENDING 步骤"
# 跳步提交应被拒
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/rollouts/$EID/steps" \
  -H 'Content-Type: application/json' -d '{"step_no":2}')
check "$code" "409" "跳过第 1 步直接提交第 2 步被拒绝"
# 提交第 1 步
S1=$(curl -s -X POST "$BASE/api/rollouts/$EID/steps" -H 'Content-Type: application/json' -d '{"step_no":1}')
check "$(echo "$S1" | jq -r .step_result.applied)" "true" "第 1 步源库原子提交"
check "$(echo "$S1" | jq -r .rollout.status)" "ACTIVE" "第 1 步后执行号仍 ACTIVE"
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "select version||'/'||sha256 from artifacts where artifact_no=5002")" \
  "2.0.0/$ROSHA2" "源库 5002 已更新为目标版本与 SHA"
# 已完成步骤重复提交：回已有结果，不重复执行
S1R=$(curl -s -X POST "$BASE/api/rollouts/$EID/steps" -H 'Content-Type: application/json' -d '{"step_no":1}')
check "$(echo "$S1R" | jq -r .idempotent_replay)" "true" "已完成步骤重试走幂等回放"
check "$(echo "$S1R" | jq -r .step_result.applied)" "true" "幂等回放返回既有结果"
check "$(echo "$S1R" | jq -r .step_result.source_xid)" \
  "$(echo "$S1" | jq -r .step_result.source_xid)" "重试返回同一源事务 xid（未重复 UPDATE）"
# 提交第 2 步，整体完成
S2=$(curl -s -X POST "$BASE/api/rollouts/$EID/steps" -H 'Content-Type: application/json' -d '{"step_no":2}')
check "$(echo "$S2" | jq -r .rollout.status)" "DONE" "第 2 步后执行号 DONE"
check "$(echo "$S2" | jq -r '.rollout.remaining_steps|length')" "0" "无剩余步骤"
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "select version from artifacts where artifact_no=5001")" "2.0.0" "源库 5001 已更新"
# DONE 后再提交同一步：幂等回放已有结果（不重复执行）；错误步骤号才拒绝
code=$(curl -s -o /tmp/ro-done-replay.json -w '%{http_code}' -X POST \
  "$BASE/api/rollouts/$EID/steps" -H 'Content-Type: application/json' -d '{"step_no":2}')
check "$code" "200" "DONE 后重试同一步幂等返回已有结果"
check "$(jq -r .idempotent_replay /tmp/ro-done-replay.json)" "true" "DONE 后回放标记为幂等"
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/rollouts/$EID/steps" \
  -H 'Content-Type: application/json' -d '{"step_no":9}')
check "$code" "409" "DONE 执行号对不存在的步骤号拒绝（409）"

# 8.4 响应丢失重试：源库已生效但进度未登记，重试只补登、不覆盖
echo "--- 8.4 源库已生效后的重试幂等（模拟响应丢失）---"
for _ in $(seq 1 40); do
  [ "$(api /api/capture/lag | jq -r .lagging)" = "false" ] && break
  sleep 0.5
done
POINT2=$(api /api/points | jq -r '.points[-1].lsn')
RO2=$(curl -s -X POST "$BASE/api/rollouts" -H 'Content-Type: application/json' -d "{
  \"point\":\"$POINT2\",
  \"targets\":[
    {\"artifact_no\":5003,\"target_version\":\"3.0.0\",\"sha256\":\"$ROSHA3\"}
  ],
  \"dependencies\":[]
}")
EID2=$(echo "$RO2" | jq -r .execution_id)
# 直接用 SQL 把源库改成该步目标值，模拟「源事务已提交、网页响应丢失、进度未写」
psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "update artifacts set version='3.0.0', sha256='$ROSHA3' where artifact_no=5003" >/dev/null
RETRY=$(curl -s -X POST "$BASE/api/rollouts/$EID2/steps" -H 'Content-Type: application/json' -d '{"step_no":1}')
check "$(echo "$RETRY" | jq -r .step_result.applied)" "false" "重试识别为该步此前已生效，不重复 UPDATE"
check "$(echo "$RETRY" | jq -r .rollout.status)" "DONE" "重试补登后执行号 DONE"
check "$(echo "$RETRY" | jq -r .step_result.message)" \
  "该步此前已在源库生效，本次为重试补登" "返回信息标明为重试补登"
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "select version||'/'||sha256 from artifacts where artifact_no=5003")" \
  "3.0.0/$ROSHA3" "现值未被覆盖"

# 8.5 外部改动目录 → 下一步核对失败，中止并保留已提交步骤
echo "--- 8.5 普通 SQL/其他网页操作改动目录，上线安全中止（不覆盖现值）---"
for _ in $(seq 1 40); do
  [ "$(api /api/capture/lag | jq -r .lagging)" = "false" ] && break
  sleep 0.5
done
POINT3=$(api /api/points | jq -r '.points[-1].lsn')
RO3=$(curl -s -X POST "$BASE/api/rollouts" -H 'Content-Type: application/json' -d "{
  \"point\":\"$POINT3\",
  \"targets\":[
    {\"artifact_no\":5002,\"target_version\":\"4.0.0\",\"sha256\":\"$ROSHA2\"},
    {\"artifact_no\":5001,\"target_version\":\"4.0.0\",\"sha256\":\"$ROSHA1\"}
  ],
  \"dependencies\":[{\"artifact_no\":5001,\"depends_on\":5002,\"pairs\":[
    [\"2.0.0\",\"2.0.0\"],[\"4.0.0\",\"2.0.0\"],[\"4.0.0\",\"4.0.0\"]
  ]}]
}")
EID3=$(echo "$RO3" | jq -r .execution_id)
check "$(echo "$RO3" | jq -r '.order|join(",")')" "5002,5001" "第二个执行号规划顺序正确"
# 第 1 步正常提交
curl -s -X POST "$BASE/api/rollouts/$EID3/steps" -H 'Content-Type: application/json' -d '{"step_no":1}' >/dev/null
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "select version from artifacts where artifact_no=5002")" "4.0.0" "第 1 步已把 5002 升到 4.0.0"
# 外部用普通 SQL 改动相关制品（模拟其他网页操作/手工变更）
psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "update artifacts set version='9.9.9-external' where artifact_no=5002" >/dev/null
code=$(curl -s -o /tmp/ro-abort.json -w '%{http_code}' -X POST \
  "$BASE/api/rollouts/$EID3/steps" -H 'Content-Type: application/json' -d '{"step_no":2}')
check "$code" "409" "外部改动后下一步提交被拒绝（409）"
AB=$(api "/api/rollouts/$EID3")
check "$(echo "$AB" | jq -r .status)" "ABORTED" "执行号标记为 ABORTED"
check "$(echo "$AB" | jq -r '.completed_steps|join(",")')" "1" "已提交的第 1 步保留"
check "$(echo "$AB" | jq -r '.remaining_steps|join(",")')" "2" "剩余步骤标明为第 2 步"
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "select version from artifacts where artifact_no=5002")" "9.9.9-external" "外部现值未被覆盖"
# 中止后再提交仍被拒绝
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/rollouts/$EID3/steps" \
  -H 'Content-Type: application/json' -d '{"step_no":2}')
check "$code" "409" "ABORTED 执行号拒绝继续提交"
# 未知执行号 404
code=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/api/rollouts/RO-does-not-exist")
check "$code" "404" "未知执行号返回 404"

# 8.6 捕获滞后：用捕获暂停钩子确定性制造「已提交、未捕获」窗口
echo "--- 8.6 捕获滞后分开展示（未捕获更新不写入历史）---"
stop_app
start_app_paused(){ # 以放慢捕获的方式重启应用，制造确定性滞后窗口
  stop_app
  for _ in $(seq 1 20); do
    curl -s -m 1 "http://127.0.0.1:$APPPORT/api/progress" >/dev/null 2>&1 || break
    sleep 0.5
  done
  mkdir -p "$SQLDIR"
  PG_DSN="$DSN" SQLITE_PATH="$SQLDIR/history.db" ROLLOUT_SQLITE_PATH="$SQLDIR/rollouts.db" \
    TEST_CAPTURE_PAUSE_MS=900 \
    setsid nohup python3 -m uvicorn app.main:app --host 127.0.0.1 \
    --port "$APPPORT" > /tmp/selftest-app.log 2>&1 < /dev/null &
  echo $! > /tmp/selftest-app.pid
  _wait_app_ready $!
}
start_app_paused
wait_phase STREAMING 20 || bad "滞后场景应用重启后未恢复 STREAMING"
# 此刻起每条逻辑消息处理前暂停 0.9s；写入后立即查询，必然落在滞后窗口内
psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "insert into artifacts values (5005,'lag-demo','1.0.0','$SHA64')
   on conflict do nothing" >/dev/null
# 立即检查（不轮询等待，避免错过窗口）
LAG=$(api /api/capture/lag)
check "$(echo "$LAG" | jq -r .lagging)" "true" "滞后接口识别到未捕获更新（确定性暂停窗口）"
check "$(echo "$LAG" | jq -r '[.source_directory[]|select(.artifact_no==5005)]|length')" \
  "1" "未捕获更新出现在源目录侧"
check "$(echo "$LAG" | jq -r '[.captured_directory_at_tip[]|select(.artifact_no==5005)]|length')" \
  "0" "未捕获更新没有被写进已捕获历史"
TIPLSN=$(echo "$LAG" | jq -r .captured_tip_lsn)
check "$(api "/api/directory?point=$TIPLSN" | jq -r '[.artifacts[]|select(.artifact_no==5005)]|length')" \
  "0" "已捕获提交点回看不含未捕获行"
# 等捕获追平后，该行才进入历史
for _ in $(seq 1 40); do
  [ "$(api /api/capture/lag | jq -r .lagging)" = "false" ] && break
  sleep 0.5
done
check "$(api /api/capture/lag | jq -r '[.captured_directory_at_tip[]|select(.artifact_no==5005)]|length')" \
  "1" "捕获追平后该行才进入已捕获历史"
# 恢复正常捕获速度，避免影响后续
stop_app
start_app "$SQLDIR"
wait_phase STREAMING 20 || true

# 8.7 进度库持久化文件存在
[ -f "$SQLDIR/rollouts.db" ] && ok "上线进度库落盘: $SQLDIR/rollouts.db" || bad "进度库未落盘"

echo
echo "================ 自测结果: $PASS passed / $FAIL failed ================"
[ "$FAIL" -eq 0 ]
