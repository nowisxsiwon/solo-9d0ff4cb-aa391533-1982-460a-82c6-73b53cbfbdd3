# 交付说明

## 实际完成的事项

1. **流式上传网关（`gateway/app.py`，Python 标准库 asyncio）**
   - 接收带 `Content-Length` 的 HTTP/1.1 POST，请求头透传（剔除
     hop-by-hop / `Expect` 头），正文 64 KiB 分块随收随转，不整包缓存。
   - 上游中途回 413 时：立即停止向上游送正文；把状态码、拒收原因 JSON
     （`error`/`reason`/`received_bytes`/`limit_bytes`）回给客户端，
     **即使客户端已停发并阻塞等待答复**（通过「客户端正文队列 + 上游响应
     监听 + `asyncio.wait(FIRST_COMPLETED)`」实现，泵不会卡在 `read()`）。
   - 两种回执后策略，`--mode drain|close` 切换：
     - `drain`：读完丢弃本次剩余正文后复用 keep-alive 连接；
     - `close`：发完回执即关连接，由客户端重连。
     - drain 模式带 `--drain-timeout`，客户端不发完则超时关连接。
2. **样例上游（`upstream/app.py`）**：流式落盘 + 逐字节计数，超
   `--max-bytes` 立即 413 并停止收包；提供 `GET /stats`、
   `POST /stats/reset`、`GET /health`。
3. **可直接调用的上传 API（`client/upload_client.py`）**：
   - `FirmwareUploader` 类：`upload_file()` 普通上传、`upload_paused()`
     发 N 字节后停下等答复、单连接多次上传；
   - CLI：`--pause-after`、`--then-upload` 等参数。
4. **Docker**：两个服务各自的 `Dockerfile`（基于 `python:3.11-slim`，
   无第三方依赖、入口用 `python -I`）+ `docker-compose.yml`
   （含 64 KiB 拒收限制与数据卷）。
5. **验证资产**：`tests/run_e2e.py`（29 项断言）与 `demo/run_demo.sh`。

## 实际验证的事项（本环境内执行通过）

命令：`python3 -I tests/run_e2e.py` —— **29/29 PASS**，覆盖：

- 正常上传（8 KiB，限制 16 KiB）：网关 200，上游 `/stats` 字节数与文件一致；
- **半包拒收（drain 与 close 两种模式各一次）**：客户端只发 20 KiB 即停发
  等待，仍立即收到 `413` 及拒收原因；回执 `received_bytes=20480` 与上游
  `/stats.last_reject_received_bytes` 完全一致；128 KiB 的固件上游实际只
  收到 20480 字节，证明停发生效；
- **拒收后的再次上传**：drain 模式在同一 TCP 连接上成功（网关日志可见
  `drained 110592 leftover bytes; keep-alive connection reusable`），
  close 模式重连后成功，均返回 200 且字节数正确；
- keep-alive 复用：两次完整上传共用同一条 TCP 连接；
- close 模式：回执带 `Connection: close`，客户端本地连接被关闭，重连后上传成功。

另用 CLI（`demo/run_demo.sh` 所用命令）手工跑通正常上传、`--pause-after`
半包拒收、`--then-upload` 拒收后再传，并核对上游计数
（20480 + 8192 + 8192 = 36864，与 `/stats.total_bytes_received` 一致）。

开发过程中发现并修复的两个真实缺陷：
1. 上游统计字段错挂到实例（`self.uploads_completed` → `self.stats.*`），
   曾导致正常上传时上游 500；
2. 初版泵循环直接 `await client_reader.read()`，客户端暂停时无法响应上游
   早响应（413 回执发不出去），改为独立读任务 + 有界队列的可竞争结构；
   同时补齐回执上的 `Connection: close/keep-alive` 头。

## 未完成 / 限制事项

- **Docker 未在本环境实际构建运行**：当前环境没有 Docker / 容器运行时也
  没有安装权限，`docker compose up --build` 未实测；Dockerfile 与 compose
  文件已按与本地验证相同的入口和参数编写，镜像内只有标准库代码。
- 仅支持 `Content-Length` 请求体（明确拒绝 `Transfer-Encoding: chunked`，
  场景本身要求 Content-Length）；未实现 TLS、认证鉴权、HTTP/2。
- 网关与上游之间固定「每请求一条连接」（上游拒收后本就会关连接，刻意保持
  成帧简单）；未做上游连接池、重试、多上游负载均衡。
- 上游拒收判定基于简单字节阈值；未做固件签名/格式校验。
- 并发压测、超长连接老化、极端慢客户端（除 drain 超时外）未专门测试。
