# 交付说明：RDS 控制面多入口 Envoy 共享时的线程模型优化

## 1. 任务目标

多个入口 Envoy 共用一个 RDS 控制面时：

1. RDS 使用的 Python 线程数不能随在线代理数增长（旧实现每个流占一个 gRPC
   线程池工作线程 + 一个专用 reader 线程，且线程池默认上限 64）。
2. 一台代理暂停读或一直不回执时，其他代理照常收版/回执，新代理仍能接入并
   拿到当前整表。
3. 同一代理 ID 换连接时，新流不必等旧流退出即可补取当前版；旧流即使卡在
   发送也必须退出；迟到回执与清理不能改变新流状态。
4. 保留每代理待回执上限（`MAX_PENDING_VERSIONS_PER_PROXY`，默认 2）和现有
   HTTP API。
5. 用 Docker Compose 启动控制面与 Envoy，并提供发版/查状态的 API 请求；
   交付前自测超过原工作线程数（64）的多代理接入、慢读、同 ID 换连接。

## 2. 实现内容

### 2.1 核心重构：同步 gRPC 线程-per-stream → grpc.aio 单事件循环

* `app/rds_service.py` 重写为 `grpc.aio`  servicer：
  * `StreamRoutes` 改为 `async def`，用 `await context.write(...)` 推送响应；
    每个流只有一个 writer（handler 协程本身）和一个 `asyncio` reader 任务，
    **不再创建任何每代理 Python 线程，也不占用 gRPC 线程池工作线程**。
  * 新增 `_StreamSession`（保存 `handler_task`/`reader_task`/context、
    `superseded`/`closing` 标志）和 `conn_id -> session` 注册表（带锁，供测试
    快照）。
  * 读请求侧 `_read_first_request` / `_drain_requests` 全部异步化；回执处理
    `_handle_request` → `RouteState.record_receipt` 仍是同步、线程安全的短
    临界区调用。
  * reader 结束（对端关闭/异常）通过 done-callback 立即取消 writer，不必等
    250 ms 存活轮询；writer 每 250 ms 用 `context.cancelled()/done()` 兜底。
  * **同 ID 换连接**：新流调用 `state.open_connection()`（状态机同步退役旧
    代际、关闭旧 mailbox、清空旧 pending、并对新 mailbox `force=True` 投递
    当前整表）后，立即 `_supersede_session(old_conn)`：
    1. `old_session.supersede()` 对旧 handler 任务 `task.cancel()`——取消点
       可以是卡在 `context.write` 的流控等待，CancelledError 驱动其
       `finally` 完成 reader 取消/收集、`close_connection`（代际守卫下
       对新 conn 是 no-op）、mailbox 关闭、注册表移除；
    2. 额外调度一个 `_abort_context()` 任务调用
       `context.abort(CANCELLED, ...)`，强制 C-core 拆除可能仍有发送完成
       挂起的旧 RPC（abort 必然抛异常，在该任务内吞掉）。
    新流不 await 旧流任何退出，当前版投递在 `open_connection` 内已入新
    mailbox。
* `app/server.py`：新增 `AioGrpcRuntime`，在唯一的守护线程 `rds-aio-loop`
  上跑独立 asyncio 循环（`run_forever` + 引导任务），`stop()` 通过
  `run_coroutine_threadsafe` 在循环内执行 `server.stop(grace)`，随后
  `loop.stop()`、取消残余任务、关闭循环、join 线程。修复了早期版本
  `run_until_complete(wait_for_termination)` 与外部 stop 任务竞争导致
  teardown 卡满超时（每个测试 teardown 12 s）和 “Event loop is closed”
  告警的问题；现在单次 Stack teardown 约 0.3 s。`main()` 仍在主线程跑
  uvicorn，HTTP API 与 gRPC 循环通过线程安全的 `RouteState` 共享。
* `app/settings.py`：`grpc_max_workers` 保留（环境变量/旧配置兼容），注释
  说明 aio 模型下不再有每流工作池、该值不再限制并发代理数。

### 2.2 状态机与邮箱（`app/state.py`）

* 代际守卫语义**原样保留并被新路径继续依赖**：
  `_match_receipt_locked` 要求 `proxy.connection_id == connection_id` 且
  nonce 命中本代际 pending；`close_connection` 仅在 conn 仍为当前代际时
  退役。因此旧流迟到 ACK/NACK、延迟 close 都不可能修改新流状态
  （现有 `test_late_receipt_from_old_connection_cannot_change_result` 等
  测试继续通过）。
* `Mailbox` 在原有同步 `get/put/close/remove`（状态机测试仍用）之外增加
  `async aget()`：基于 `deque + threading.Condition` 与一组
  `asyncio.Future` 等待者，`put/close` 可从 HTTP/worker 线程调用，通过
  `loop.call_soon_threadsafe` 立即唤醒循环侧泵；超时/取消路径正确摘除等待
  者。事件驱动唤醒，无每流轮询线程。
* 每代理待回执上限 `MAX_PENDING_VERSIONS_PER_PROXY`（默认 2）、mailbox
  有界（= cap）、最旧超发淘汰、`superseded_count` 等逻辑与数据形状全部
  不变，HTTP 响应 JSON 字段保持不变。
* 性能小优化：`VersionRecord` 增加 `config` 字段，`publish` 时只做一次
  `json_format.ParseDict`，所有代理/流复用同一个已解析
  `RouteConfiguration`（打包 Any 仍按响应进行），消除了旧实现在全局锁内对
  每个代理重复 ParseDict 的 fan-out 开销。

### 2.3 测试与自测工具（新增/修改）

* `tests/conftest.py`：`Stack` 改用 `AioGrpcRuntime`（与生产同一运行时
  形态），暴露 `stack.servicer`；原有 20 个测试（含同步 `XdsClient` 真实
  gRPC 客户端）全部不改断言继续通过。
* `tests/async_xds_client.py`（新）：单事件循环驱动的异步 RDS 客户端
  `AsyncRdsClient`，支持 ack/nack/silent、`pause_after_first`（读首包后
  完全停止迭代响应流，制造真实 HTTP/2 背压）、共享 channel、小流控窗口
  选项。
* `tests/test_scalability.py`（新）：`test_eighty_proxies_exceeding_old_worker_pool_*`
  ——80 条真实 gRPC 流（> 旧池 64）经同一 aio 服务器全部接入、收到并
  ACK 最新版，注册表计数 == 80，断开后归零；并断言测试进程线程数远小于
  流数（不会每流一线程）。
* `tests/test_connection_generation.py`（新）：
  * 健康旧流仍在读写时同 ID 开新流：新流立即拿到当前 v0，旧会话在 5 s
    内从注册表消失，旧任务结束；旧 conn 的迟到 ACK 被拒，新流 ACK 生效。
  * **旧流卡在发送**：旧客户端读 v0 后停读 + 1 KB 流控窗口 + 发布 2 MB
    大表，确认旧 handler 存活且挂在 Cython 发送路径；同 ID 新流立即收到
    大版本（不等待旧流），旧会话被取消并移除、旧 handler 结束；随后用旧
    conn 直接 `handle_ack`/`close_connection` 验证清理与迟到回执均为
    no-op/拒绝，新代际 confirmed 不变。
  * 暂停读 + 5 健康代理风暴后，迟到新代理一次拿到当前整表，慢代理
    pending 仍 ≤ cap。
* `scripts/stress_async.py`（新，自包含、可在容器内直接运行）：asyncio
  压力驱动，`scale/slow/switch/all` 四种模式，HTTP 发版与 `/proxies`
  核对，可选 `--server-pid` 从 `/proc/<pid>/status` 采样控制面线程数，
  支持 `--n`、`--paused`、`--channels per|shared`；任何断言失败退出码
  非零，可作为 Compose `stress` profile 的自检负载。
* `scripts/run-envoy-fleet.sh`（新）：从 `envoy/envoy.yaml` 生成 N 份
  不同 node id / admin / listener 端口 / CP 地址端口的配置，本地启动 N
  个真实 Envoy（`--concurrency 1`），带清理 trap。
* `README.md` 更新架构、线程模型、复现命令与实测数据表；`examples/`
  原有 curl/REST 请求不变。
* `Dockerfile` 增加 `COPY scripts`；`docker-compose.yml` 增加可选
  `stress` profile 服务（同一镜像运行 `scripts/stress_async.py --mode all
  --n ${STRESS_N:-100}`，依赖 control-plane 健康）。

## 3. 核对与实测结果

环境说明：本沙箱**没有 docker CLI/daemon、没有 root、没有预置 Envoy/项目
依赖**；我在 `/tmp/rds-setup` 下用 `get-pip.py` 引导出独立 venv 并按
`requirements.txt` 安装全部锁定依赖（grpcio 1.86.0 / protobuf 7.36.2 /
xds-protos 1.86.0 / fastapi 0.165.0 等），用该 venv 运行测试与服务器；
Envoy 使用从 `envoyproxy/envoy:v1.35.0` 镜像层（经可达的 registry 镜像
拉取，全部 layer 按 manifest digest 校验 sha256）中提取的官方二进制
（85,204,216 字节，与 GitHub release 资产同尺寸，`--version` 输出
`1.35.0/Clean/RELEASE/BoringSSL`，可直接在本机运行）。所有下载物放在独立
目录、自写脚本放在另一目录、路径作为参数传入。

### 3.1 自动化测试

```
$ python -m pytest tests -q
24 passed in 4.2s        # 原 20 个 + 新增 4 个
```

新增生命周期/规模测试连跑 3 轮均稳定通过（每轮 4 passed，约 3.5 s）；
`python -m compileall app tests scripts/stress_async.py` 通过；
`docker-compose.yml` 通过 YAML 解析且三个服务结构正确。

### 3.2 基线对照（优化前代码，从 git HEAD 归档提取到独立目录运行）

旧同步模型实测服务器进程线程数（`/proc/<pid>/status` Threads）：

| 在线代理数 N | CP 线程数 | 说明 |
| --- | --- | --- |
| 0（空闲） | 17 | uvicorn/grpc/C-core 基础线程 |
| 20 | 57 | = 17 + 20 池 worker + 20 reader |
| 40 | 97 | = 17 + 40 + 40 |
| 64（池满） | 145 | 17 + 64 + 64 |
| 90 | 仅约 64 接入 | 其余客户端 `start()` 超时（池任务排队，流不结束
  则 worker 永不释放） |

即线程数随 `2N` 增长且 64 以上新代理无法被服务。

### 3.3 优化后子进程实测（`python -m app.server`，最终代码）

`scripts/stress_async.py` 对真实服务器进程（线程数取 `/proc`）：

| 场景 | 结果 | CP 线程数 |
| --- | --- | --- |
| 空闲 | — | 18 |
| scale：100 条独立 channel 的异步 RDS 流 | **100/100 接入（0.1 s）、100/100
  收到并经 HTTP 状态确认最新版**；断开后会话归零 | 18（接入中与断开后均
  18） |
| slow：1 个读首包后完全停读的代理 + 100 健康代理 + 1 个风暴后新代理 |
  100/100 健康代理确认 `final-s4`；迟到新代理拿到当前版并确认；慢代理
  `pending_versions=['final-s3','final-s4']`（ cap=2 ） | 18 |
| switch：同 ID 旧流停读 + 1 KB 窗口 + 2 MB 表卡在发送，新流同 ID 接入 |
  新流 **0.01 s** 拿到当前大版本并 ACK；日志显示旧 conn 被 superseded 后
  **4–5 ms 内 closed**；最终状态在新 conn 上确认 | 18 |
| 80 流 pytest 舰队（> 旧 64 池） | 80/80 接入、收版、ACK，注册表准确 |
  进程内断言线程数 < 流数 |

服务器线程名抽样（18 tasks）：8 个 `event_engine`（gRPC C-core 恒定
线程）、4 个 `python`（主线程/rds-aio-loop/HTTP 线程池工作线程）、
4 个 `libuv-worker`、`lifeguard`、`grpc_global_tim` 各 1——**没有任何
每流命名线程，N=100 时 NLWP 不变**；压测后回到 18，无线程泄漏。

### 3.4 真实 Envoy v1.35.0 舰队（3 实例，不同 node id/端口）

用仓库 `envoy/envoy.yaml` 生成 `edge-envoy-1/2/3`（admin 9901–9903、
ingress 10000–10002、指向本机 CP 8092/18092），`--concurrency 1` 启动：

* 三个 Envoy 均在约 1 s 内从新 CP 拉到 `local_route=fleet-v1`
  （admin `config_dump` 的 `RoutesConfigDump.dynamic_route_configs`
  `version_info=fleet-v1`），CP `/proxies` 显示三者 `connected=true`、
  `confirmed_version=fleet-v1`、`ack_count=1`。
* 发布 `fleet-v2` 后 0.5 s 内三个 Envoy 配置版本全部切换；经各自
  listener `curl /healthz` 返回 `x-route-version: fleet-v2`、body `ok`；
  CP 三者确认 `fleet-v2`。
* 发布 broken 表（`validate_clusters=true` + 未知 cluster）`fleet-bad`：
  三个真实 Envoy 均 NACK，CP 记录
  `last_rejected_version=fleet-bad`、
  `last_rejected_reason=route: unknown cluster 'cluster-that-does-not-exist'`，
  三者 `confirmed_version` 保持 `fleet-v2`，admin 配置仍为 fleet-v2；
  发布 `fleet-v3` 后全部恢复并经 10001 端口看到
  `x-route-version: fleet-v3`。
* CP 进程重启后，仍在运行的 Envoy 自动重连新 CP 并重新拉表/回执
  （日志可见 `edge-envoy-3 conn=1` 重连 ACK v0 及后续各版本）。期间观察到
  一个有价值的真实协议细节：Envoy 重连后对新流上收到的 2 MB 大表发 NACK
  时，请求 `version_info` 回显的是其上一个已应用版本（`fleet-v3`），而
  `response_nonce` 属于新流的新响应；控制面按 nonce 匹配，把拒绝正确记到
  实际发送的 `big-...` 版本，`confirmed_version` 不被回退——证明
  “以 nonce 为准、版本取自所发 pending”的设计对真实 Envoy 的回执也成立。
  该 NACK 的真实原因是 Envoy 对 `direct_response.body.inline_string` 有
  4096 字节上限（`response body size is 2000000 bytes; maximum is 4096`），
  与控制面逻辑无关；2 MB 表仅用作传输层背压道具（合成客户端不做 Envoy
  路由校验）。

### 3.5 脚本化 demo

`python -m scripts.demo --base-url http://127.0.0.1:8092
--grpc-target 127.0.0.1:18092` 退出码 0，全部内置断言通过：好版本
ACK、坏版本 NACK 且 confirmed 停留在 demo-1、静默慢代理 pending ≤ 2、
重连后首条历史即当前 demo-6（一跳追平）。

## 4. Docker Compose 交付状态

* `docker-compose.yml` 保留 `control-plane`（构建本镜像，8000/18000，
  healthcheck，`MAX_PENDING_VERSIONS_PER_PROXY=2`）与官方
  `envoyproxy/envoy:v1.35.0`（挂载 `envoy/envoy.yaml`，10000/9901）；
  新增 `stress` profile 自检服务。`Dockerfile` 仍基于
  `python:3.11-slim`、按锁定 `requirements.txt` 装依赖、
  `CMD ["python","-m","app.server"]`，并复制 `scripts/`。
* 在有 Docker 的环境按 README 执行：
  ```bash
  docker compose up --build -d
  curl -s localhost:8000/proxies | jq .
  curl -s -X POST 'localhost:8000/demo/publish?version=v1'
  curl -s localhost:8000/proxies/edge-proxy-1/versions | jq
  docker compose --profile stress up --build stress   # 100 流自检
  ```
* 本沙箱无 Docker 守护进程/CLI 且无 root，**未能实际执行
  `docker compose up --build`**；已做的等价验证：compose YAML 解析通过；
  镜像内依赖与本地实测 venv 完全同源（requirements 锁定版本均成功安装）；
  镜像入口 `app.server` 已以相同代码/环境变量在本地子进程实测；Compose
  使用的 Envoy 镜像版本 v1.35.0 的官方二进制已提取并完成上述真实 Envoy
  端到端验证。

## 5. 未完成项 / 已知限制

1. **未在本环境真正跑 Docker Compose**（环境无 docker/root）；Compose 与
   Dockerfile 仅经静态校验 + 本地等价运行验证。在带 Docker 的交付环境应再
   跑一次 `docker compose up --build` 与 `--profile stress` 作为签收。
2. 规模实测到 100 条流（pytest 80）；未做千级流、超长稳运行与 CPU/内存
   极限 profiling。线程数不随流数增长已有直接证据；单事件循环在极高
   fan-out 下的序列化吞吐上限未压测（proto 解析已缓存，Any 打包仍每响应
   一次，这是协议必需）。
3. 未额外配置 gRPC keepalive/半开连接探测；当前死连接检测依赖客户端断连
   导致的 RPC 取消（reader 回调立即触发 + writer 250 ms 轮询）。若部署中
   存在长时间静默的半开 TCP，可后续在 `grpc.aio.server(options=...)` 增加
   keepalive 参数。
4. `GRPC_MAX_WORKERS` 配置项/环境变量保留但在 aio 模型下不再使用（Compose
   未设置它）；如确认无外部引用，可在后续版本删除以免误解。
5. 压测 switch 场景的 2 MB `direct_response` 表是背压道具，真实 Envoy 会
   因 4096 字节 direct-response body 上限 NACK 它；真实 Envoy 的发版/
   NACK/恢复验证使用的是合规小表（fleet-v1/v2/v3、fleet-bad）。
6. 按惯例未执行 git commit；所有改动在工作区（仓库初始 git 索引处于“基线
   文件暂存删除、工作树为归档内容”的特殊状态，评测以工作树为准）。
7. 验证用的 CP（8092/18092）与 Envoy 舰队是 `/tmp` 下的沙箱临时进程，
   会话结束即消失；所有可复现实验均已固化为仓库内的 pytest 用例与
   `scripts/stress_async.py`、`scripts/run-envoy-fleet.sh`。

## 6. 改动文件一览

| 文件 | 类型 | 说明 |
| --- | --- | --- |
| `app/rds_service.py` | 重写 | grpc.aio servicer、每流 async 任务、会话注册表、同 ID 立即取代+取消+abort |
| `app/state.py` | 修改 | Mailbox 异步唤醒；VersionRecord 缓存已解析配置；代际/上限语义不变 |
| `app/server.py` | 重写 | `AioGrpcRuntime` 单循环线程生命周期与干净关闭 |
| `app/settings.py` | 修改 | 标注 grpc_max_workers 兼容保留 |
| `tests/conftest.py` | 修改 | Stack 切换到 AioGrpcRuntime 并暴露 servicer |
| `tests/async_xds_client.py` | 新增 | 异步多流客户端（慢读/背压/共享 channel） |
| `tests/test_scalability.py` | 新增 | 80 代理超旧池规模测试 |
| `tests/test_connection_generation.py` | 新增 | 同 ID 换连接/卡死旧流/慢读隔离测试 |
| `scripts/stress_async.py` | 新增 | 子进程级 scale/slow/switch 压测与线程采样 |
| `scripts/run-envoy-fleet.sh` | 新增 | 本地 N 真实 Envoy 舰队脚本 |
| `Dockerfile` | 修改 | 复制 scripts |
| `docker-compose.yml` | 修改 | 新增 stress profile |
| `README.md` | 修改 | 新模型、命令、实测数据表 |
| `DELIVERY.md` | 新增 | 本报告 |
