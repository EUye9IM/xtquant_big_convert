# 命名管道部署：QMT 侧只服务管道，远端走 ZMQ 桥

适用场景：**QMT 终端所在的券商沙箱禁止 socket**——既不能 `connect()` 出去（会被弹窗
`非法IP:127.0.0.1:…` 并冻结策略线程，有的终端是 EDR 直接杀进程），也不能绑端口。
这时 QMT 唯一能提供的通道是命名管道，而管道是内核对象，线缆到机器边界为止。

```
远端客户端 --ZMQ TCP--> 本机桥 --命名管道--> QMT 策略
  (现有 SDK)            (pipe_zmq_bridge.py)     (transport="pipe")
```

- QMT 侧不拨号、不 bind，只 `CreateNamedPipeW` / `ConnectNamedPipe`。
- 远端不装额外东西：还是同一套 SDK，配置里把 `transport` 改成 `zmq` 即可。
- 桥是**字节透明**的：请求/响应信封、`timeout_seconds`、`RequestExpired`（#303）、
  按 `request_id` 下的单去重（#245）、typed-payload 全部原样透过去。

> 这条路线与仓库里 redis / zmq / mysql 直连方案是分开的：那些方案要求 QMT 自己
> 拨号或 bind，在禁 socket 的终端上不成立。

## 版本要求

本流程要求 **≥ 0.3.80**。旧版本在 pipe 上有几个坑，别跳过：

| 版本 | 修复的问题 |
|---|---|
| 0.3.77 | 非 redis 传输的 `NoopPositionSyncSink` 快照无界增长（约 1MB/s 内存泄漏） |
| 0.3.78 | pipe drain 模式延迟应答串线；`stop()` 与 accept 线程竞态（模型重跑后残留死实例） |
| 0.3.79 | pipe 单文件构建重新启用事件推送管道（`quote_push`） |
| 0.3.80 | `tools/pipe_zmq_bridge.py` 远端桥 + 事件转发 |

> ⚠️ **0.3.78 的 pipe 单文件不要用于交易**：那一版的构建把 `quote_push` 关着，而客户端
> 已不再走轮询合成回调，结果是 `on_stock_order` / `on_stock_trade` 一个都不来，
> `order_stock` 也学不到委托号，而且全程静默（订阅端对 `ERROR_FILE_NOT_FOUND` 无限重试）。

## 一、QMT 侧：生成并启动管道的单文件策略

### 1. 生成单文件

```powershell
cd <仓库>
python tools\build_pipe_single_file_flat.py
# WROTE ...\src\BIGQMT_DRYRUN_PIPE_FLAT_ALL_IN_ONE.py
```

- 产物编码是 **GBK**（QMT 编辑器要求）；可用环境变量 `BIGQMT_BUILD_OUT` 改输出路径。
- 该构建强制 `transport="pipe"`、`redis_enabled=False`、`native_xtdata_enabled=False`，
  并从 0.3.79 起启用事件推送管道。
- 单文件自带内存 loader，**只需要这一个文件**，不用拷包、不用 `下载 python 库`。

### 2. 改配置

打开产物，找到 `BIGQMT_REDIS_CONFIG`，至少改这一项：

```python
"BIGQMT_ACCOUNT_ID": "<你的资金账号>",
```

其余按需：

- `rpc_allow_order_methods`：默认 `False`（只读）。要开放 buy/sell/cancel 才改 `True`，
  改完必须**重启策略**。
- `pipe.pipe_name`：默认 `bigqmt_rpc`。远端桥要用同一个值。
- `rpc_background_threads`：保持默认（pipe 构建默认 `False`，走 adjust drain）。
  在 < 0.3.78 上**不要**改成 `False`，drain 串线修复是在 0.3.78。

### 3. 拷进 QMT

```
<QMT安装目录>\python\BIGQMT_DRYRUN_PIPE_FLAT_ALL_IN_ONE.py
```

### 4. 在 QMT 里启动

1. 策略编辑器：打开文件 → 点**编译**（无语法错误）。
2. 策略编辑器：点**运行**一次，只为确认 `init` 不报错。
3. **模型交易**：新建/编辑策略 → 选这个文件 → **绑定资金账号** →
   运行模式先选"模拟信号" → 启动。

> **不要勾"启动本地 python"**。勾了脚本只当普通文件执行一遍就结束，
> `init` / `handlebar` / 回调都不会触发（现象：只有"开始运行/结束运行"）。

### 5. 确认管道建起来了

启动日志（`<QMT>\python\logs\bigqmt.log`）应出现：

```
[bigqmt_shell] pipe mode: transport=pipe background_threads=False redis_enabled=False
```

管道对象应存在（服务端是 QMT）：

```powershell
[System.IO.Directory]::GetFiles("\\.\pipe\") | Where-Object { $_ -match 'bigqmt_rpc' }
# 期望：\\.\pipe\bigqmt_rpc_<账号>
```

事件推送是第二条管道：`\\.\pipe\bigqmt_rpc_events_<账号>`。

## 二、先验证管道本身（接桥之前）

```powershell
python tools\verify_pipe_events.py --account-id 8888
python tools\verify_pipe_events.py --account-id 8888 --wait 120
python tools\verify_pipe_events.py --account-id 8888 --subscribe 000001.SZ
```

它分开验证三件容易混淆的事：

1. QMT 侧构建是否真的启用了 `quote_push`（事件管道存不存在）；
2. 事件管道路径的 `pipe_name` / `account_id` 是否一致；
3. 观察窗口内是否真的有委托/成交（不靠日志猜）。

## 三、起远端桥

在 **QMT 同一台机器**上启动（管道是本机的）：

```powershell
python tools\pipe_zmq_bridge.py --account-id 8888
python tools\pipe_zmq_bridge.py --account-id 8888 --bind tcp://10.0.0.5:15563
python tools\pipe_zmq_bridge.py --account-id 8888 --bind tcp://10.0.0.5:15563 --no-events
```

| 参数 | 说明 |
|---|---|
| `--account-id` | 必填，必须与 QMT 策略里的账号一致 |
| `--pipe-name` | 默认 `bigqmt_rpc`，与 `pipe.pipe_name` 一致 |
| `--bind` | 默认 `tcp://127.0.0.1:<按账号派生的端口>`；跨机时改成网卡地址 |
| `--push-bind` | 事件推送的 bind 地址，默认 RPC 端口 + 1 |
| `--no-events` | 不转发事件推送 |
| `--timeout` | 默认 30s；桥侧管道超时 = 调用方超时 + `--grace`（默认 5s） |
| `--grace` | 让调用方先过期，保留 #303 的 `RequestExpired` / `get_request_outcome` 语义 |
| `--stats-interval` | 周期打印统计（默认关） |

桥是单连接：`ZmqTransport` 在 ROUTER 线程内联调 handler，管道客户端句柄又是线程本地的，
所以全程只有一条管道连接——`PIPE_UNLIMITED_INSTANCES` 耗尽在这里结构上不可能发生。

## 四、远端客户端配置

不需要改任何代码，只改配置：

```python
BIGQMT_REDIS_CONFIG = {
    "transport": "zmq",
    "zmq": {
        "connect_address": "tcp://10.0.0.5:15563",
        # 必须显式设！它由 zmq["host"]（默认 127.0.0.1）推导，不是 connect_address。
        # 不设，回调永远到不了。
        "quote_push_connect_address": "tcp://10.0.0.5:15564",
    },
}
```

`transport` 也可用环境变量 `BIGQMT_RPC_TRANSPORT=zmq` 覆盖。

## 五、安全

- ZMQ 传输**没有鉴权**（无 CURVE、无 PLAIN、无方法白名单）。**谁能连上这个端口，谁就能
  调用策略暴露的一切，包括下单。**
- 跨机时：绑定指定网卡 + 防火墙只放行白名单来源；或 `--bind tcp://127.0.0.1:PORT`
  加 SSH 隧道。
- 下单能力默认关闭（`rpc_allow_order_methods=False`）。开启后要重启策略，且默认只读
  查询仍可用。

## 六、常见现象对照

| 现象 | 原因 / 处理 |
|---|---|
| 只有"开始运行/结束运行"，没有回调日志 | 勾了"启动本地 python"；取消勾选，用模型交易启动 |
| 策略显示运行，但管道列表里没有 `bigqmt_rpc_*` | 跑的不是 pipe 构建 / 改完账号没重新加载 / 端口名不一致 |
| `ping` 通，但 `on_stock_order` / `on_stock_trade` 不来 | 0.3.78 问题（构建关着 quote_push）；先跑 `verify_pipe_events.py` |
| 全部请求 503 / 连接不上 | 桥起来了但 QMT 策略没起、或 `pipe_name` / `account_id` 不一致 |
| 弹 `非法IP:127.0.0.1:…` 且策略卡住 | 有代码在拨号：别用 redis/zmq 直连方案、确认 `native_xtdata_enabled=False` |
| 下单返回 `ORDER_DISABLED` | `rpc_allow_order_methods=False` |
| 请求超时 | 调用方 `timeout_seconds` 太小；桥侧是 `timeout + grace`，先把调用方调大。QMT 在 adjust 拍上 drain，一拍可能 ~100ms |
| 长时间运行后内存增长 | < 0.3.77 的泄漏，升级 |
| 模型重跑后连不上/客户端连到死实例 | < 0.3.78 的 stop/accept 竞态，升级 |

## 七、已知限制

- 管道只在本机有效，桥必须和 QMT 同机。
- 桥是单点：它挂了，远端全部断开；QMT 重启后桥会按 `--connect-timeout` 重试等待。
- 只有一条 RPC 管道连接（串行），与 QMT 在策略线程上串行 drain 的模型一致。
- 单文件构建的编码是 GBK，编辑后重新保存请保持该编码（或改完重新生成）。
