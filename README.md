# 固件上传网关（中途拒收即时回执）

设备更新站在**收包途中拒收固件**（HTTP `413 Payload Too Large`）时，上传端
必须立刻看到状态和拒收原因——哪怕它已经停止发送、正在等待答复。本项目用
Python（仅标准库，基于 `asyncio`）实现一个流式转发的 HTTP/1.1 上传网关，
外加一个带大小限制的样例上游（设备更新站）。

## 组件

| 路径 | 作用 |
| --- | --- |
| `gateway/app.py` | 上传网关。接收带 `Content-Length` 的 HTTP/1.1 POST，正文**随收随转**，不缓存整包；上游中途回 413 时立即停发并把状态与原因回给客户端。自行应答 `Expect: 100-continue` 握手（按更新站同一上限，声明超限则正文前回 413） |
| `upstream/app.py` | 样例上游。流式落盘并逐字节计数，超过 `--max-bytes` 即回 413 并停止收包；提供 `GET /stats` 核对实际收到的字节数；`GET /health` 暴露当前上限供网关握手使用 |
| `client/upload_client.py` | 可直接调用的上传 API（`FirmwareUploader` 类 + CLI），支持「发一段就停下等答复」(`--pause-after`)、`Expect: 100-continue`（`--expect-continue`，见 100 后才发正文）和同连接多次上传 |
| `tests/run_e2e.py` | 端到端验证（普通上传 / 半包拒收 / 拒收后再次上传 / drain 与 close 两种模式 / keep-alive 复用 / Expect 握手三条路径 / 普通上传仍收中途 413），共 73 项断言 |
| `demo/run_demo.sh` | 不依赖 Docker 的一键演示脚本（含 Expect 许可后上传、先拒收、再次上传） |
| `docker-compose.yml` | 用 Compose 启动网关 + 样例上游 |

## 核心机制

1. **流式转发**：网关为每个请求建立一条到上游的连接，请求头透传（剔除
   hop-by-hop 头），正文以 64 KiB 块从客户端读一块、向上游写一块，内存占用与
   固件大小无关。
2. **早响应多路复用**：一个后台任务盯上游响应头，另一个后台任务从客户端
   socket 读正文并放入有界队列；主泵用 `asyncio.wait(..., FIRST_COMPLETED)`
   同时等待「下一块正文」与「上游早响应」。客户端暂停发送时，泵不会卡在
   `read()` 上——上游的 413 一到立刻被处理。
3. **拒收处理（关键）**：
   - 立即停止向上游转发正文；
   - 把上游的状态行、`Content-Length`、JSON 原因体（含
     `error`/`reason`/`received_bytes`/`limit_bytes`）转发给客户端，即使
     客户端已经停发、阻塞在等答复；
   - 回执的 `Connection` 头明确告知后续策略。
4. **两种收尾策略**（`--mode`）：
   - `drain`（默认）：读完并丢弃本次请求剩余正文，复用 keep-alive 连接
     服务下一次上传；客户端若迟迟不发完，`--drain-timeout` 后改为关连接。
   - `close`：发完回执即关连接，客户端重连后再传。
5. **下一次上传正常**：两种模式下，拒收后的下一次上传都能正常完成
   （drain 模式走原连接，close 模式走新连接）。
6. **`Expect: 100-continue` 握手（网关自行应答）**：
   - 客户端只发请求头，然后停下来等许可；
   - 网关用**与更新站相同的上限**判断（默认向更新站 `GET /health` 读取
     `max_firmware_bytes` 并短期缓存，也可用 `--max-bytes` 固定）。两者同源，
     不会出现网关放行、上游却中途拒收的错位；
   - `Content-Length` **已超过**上限 → **正文前**回 `413`，JSON 里带
     `reason`/`limit_bytes`/`received_bytes: 0`/`rejected_before_body: true`，
     且带 `Connection: close`，客户端不发正文、重连即可再次上传；
   - 未超过（含恰好等于上限）→ 先回 `100 Continue`，再边收边转；
   - `Expect` 头**不会**转给上游：握手只由网关应答一次，避免重复应答；
   - 普通（不带 `Expect`）上传行为不变，仍保留「收包途中 413」。
7. **客户端 API**：`upload_file(..., expect_continue=True)` 带握手；只在收到
   `100` 后才发正文，**只把最终回执返回**给调用方（100 在内部消化）。若先
   收到拒收（如正文前 413），一个正文字节都不发，并主动断开本连接，下一次
   上传自动重连，无需调用方处理。

## 用 Docker Compose 启动

```bash
docker compose up --build
# 网关:   http://localhost:8000/upload
# 上游:   http://localhost:8080  (/upload, /stats, /stats/reset, /health)
```

上游默认在收到超过 64 KiB 时拒收（见 `docker-compose.yml` 中的
`--max-bytes`）。网关默认向该更新站询问同一上限（`GET /health`），也可在网关
`command` 里用 `--max-bytes` 固定；两者应保持一致。把网关 `command` 里的
`drain` 改成 `close` 可切换收尾策略。

> 本工作环境未安装 Docker（无 `docker` 命令、无守护进程 socket、无网络与
> 安装权限），Compose 文件随代码交付但未在此处实际构建；所有功能均通过本地
> Python 进程方式完成验证（与镜像内入口完全一致，见 `DELIVERY.md`）。

## 上传 API（可直接调用）

### CLI

```bash
# 正常上传
python3 -I client/upload_client.py ./firmware.bin \
    --gateway http://localhost:8000/upload

# Expect: 100-continue：先只发请求头，收到 100 才发正文
python3 -I client/upload_client.py ./firmware.bin \
    --gateway http://localhost:8000/upload --expect-continue

# 声明超限（正文前即被 413 拒收）：一个正文字节都不发，随后重连再传一个正常固件
python3 -I client/upload_client.py ./big-firmware.bin \
    --gateway http://localhost:8000/upload \
    --expect-continue --then-upload ./firmware.bin --then-expect-continue

# 半包拒收演示：只发前 20 KiB 就停下等答复，随后再传一个正常固件
python3 -I client/upload_client.py ./big-firmware.bin \
    --gateway http://localhost:8000/upload \
    --pause-after 20480 --then-upload ./firmware.bin
```

### Python 库

```python
from client.upload_client import FirmwareUploader

with FirmwareUploader("http://localhost:8000/upload") as up:
    # 普通上传
    r = up.upload_file(open("firmware.bin", "rb"), size, "firmware.bin")
    r.status          # 200
    r.json()          # {"status": "accepted", "received_bytes": ...}

    # Expect 握手：收到 100 才发正文；只返回最终回执
    r = up.upload_file(open("firmware.bin", "rb"), size, "firmware.bin",
                       expect_continue=True)
    r.status          # 200

    # 声明超限：正文前收到 413，一个正文字节都没发
    r = up.upload_file(open("big.bin", "rb"), big_size, "big.bin",
                       expect_continue=True)
    r.status          # 413
    r.json()["reason"]
    # 下一次上传自动重连，无需处理：
    r2 = up.upload_file(open("small.bin", "rb"), small_size, "small.bin",
                        expect_continue=True)
    r2.status         # 200

    # 发一段就停下等答复（socket 保持打开）
    r = up.upload_paused(open("big.bin", "rb"), size,
                         pause_after=20 * 1024, firmware_name="big.bin")
    r.status          # 413
    r.json()["reason"]
```

## 不依赖 Docker 的本地演示 / 验证

```bash
bash demo/run_demo.sh          # 交互式演示（普通上传 / 半包拒收 / Expect 握手 / 上游字节核对）
python3 -I tests/run_e2e.py    # 73 项断言的自动化端到端验证
```

## 上游字节核对

样例上游对每一次接收逐字节计数：

```bash
curl -s http://localhost:8080/stats
# {"uploads_completed":2,"uploads_rejected":1,
#  "total_bytes_received":36864,
#  "last_reject_received_bytes":20480, ...}
```

拒收时上游实际收到的字节数（如 20480）远小于声明的固件大小（如 131072），
证明网关在 413 后确实停止了转发，而不是把整包送完。Expect 握手下的超限请求
则连上游都不会到达（`uploads_rejected` 不增加、`total_bytes_received` 不变）。

## 上游中途拒收为何不会误伤回执

上游在收包途中回 413 后会**先短暂 linger**（丢弃仍在到达的正文，最长 2 秒 /
4 MiB）再关连接。否则，若发送端已把整包快速推入 socket，上游接收队列里还有
未读数据就 close，内核会发 RST，可能把发送端尚未读走的 413 回执一并丢掉
（表现为偶发「网关未应答」）。linger 是有限界的，恶意/极慢发送端无法借此长期
占用连接。

## 已验证 / 未完成

见交付说明（仓库根目录 `DELIVERY.md`）。
