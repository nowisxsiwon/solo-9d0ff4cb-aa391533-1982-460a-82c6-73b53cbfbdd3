# 交付说明

## 本轮修复：`Expect: 100-continue` 握手

### 问题

发版脚本给 `POST /upload` 加 `Expect: 100-continue` 后，客户端只发请求头就停下
等许可，但网关不认这个头（请求头里把它剔除了，也不回 `100`），客户端与网关两边
都在等对方：客户端等 `100`，网关等正文——握手卡死。

### 修复内容

1. **网关（`gateway/app.py`）自行应答握手，`Expect` 不转给上游**（避免被应答
   两次）：
   - 上限与更新站**同源**：默认向更新站 `GET /health` 读取
     `max_firmware_bytes` 并缓存 15 秒，也可用 `--max-bytes` 固定；两侧不会
     出现「网关放行、上游又中途拒收」的错位；
   - `Content-Length` 已超过上限 → **正文前**回 `413`，JSON 带
     `reason` / `limit_bytes` / `received_bytes: 0` /
     `rejected_before_body: true`，并带 `Connection: close`；客户端不必发正文，
     重连即可再传；
   - 未超过（含恰好等于上限，无 off-by-one）→ 先回 `100 Continue`，再建立上游
     连接、边收边转；若此刻上游连不上，回 `502`（JSON 原因）而不是静默断连，
     客户端不会在发完头之后悬着等；
   - 对忽略许可、仍强推正文的客户端，回 413 后短暂读一点再关，避免 RST 把回执
     冲掉；正常客户端不发正文，这一步立即返回。
2. **客户端 API（`client/upload_client.py`）**：
   - `upload_file(..., expect_continue=True)`（CLI `--expect-continue`）先只发带
     `Expect` 的请求头，**收到 `100` 才发正文**；
   - **只把最终回执返回给调用方**，`100` 在内部消化；新增的
     `on_continue=` 仅用于 CLI 进度提示，不改变返回契约；
   - 若先收到拒收（正文前 413），**一个正文字节都不发**，并主动断开本连接；下次
     `upload_file` 自动重连，调用方无需处理（CLI 里由 `--then-upload` 复现）；
   - 110/103 等其它 1xx 会跳过继续读，最终回执前的字节不会被丢弃（响应缓冲带
     了 pending 缓冲，避免「100 与最终回执合并在一次 recv」时丢数据）。
3. **普通上传保留收包途中的 413**：非 `Expect` 请求的泵/早响应逻辑未改。
4. **顺带修掉一个真实竞态（影响「普通上传 413」稳定性）**：快速整包上传时，网关
   会把整包推进上游 socket；上游到阈值就停读并回 413，随即在仍有未读数据时
   close，内核发 RST，可能把网关尚未读走的 413 回执丢掉（表现为偶发「网关未
   应答/断连」）。上游现在在拒收后**有限 linger**（最长 2 秒 / 4 MiB，丢弃仍在
   到达的正文）再关连接，回执稳定送达。
5. **Compose/镜像**：网关默认向 `upstream` 询问上限（`GET /health`），
   `docker-compose.yml` 增加 `/health` 健康检查与注释说明；网关新增
   `--max-bytes`（固定上限）和 `--body-idle-timeout`（100 之后正文停顿的兜底，
   默认 30 秒）。
6. **演示脚本**（`demo/run_demo.sh`）扩成 5 步：普通上传、半包拒收、上游对账、
   Expect 许可后上传、Expect 先拒收再上传（含上游计数核对）。

## 本环境实际验证结果

环境：Python 3.11.2（Debian 12）。**无 Docker**：`docker` 命令不存在、无
`/var/run/docker.sock`、进程 `CapEff=0` 且非 root、无网络/无 pip，因此无法在此
构建镜像或运行 `docker compose up`。验证改用与镜像入口完全一致的本地进程
（`python -I upstream/app.py ...`、`python -I gateway/app.py ...`）。

### 自动化：`python3 -I tests/run_e2e.py` → **73/73 PASS**

新增 Expect 覆盖（drain 与 close 两种模式各一遍）：

- 允许的 Expect 上传：原始 socket 在收到 `100` 后只发**半个**正文，并确认网关
  此时**不产生最终回执**（证明许可先发、正文随后才被接收）；补发后半包后最终
  200，上游计数与正文一致（6144 字节）；
- **恰好等于上限**的 Expect 上传：放行（200），上游收到 16384 字节（无
  off-by-one 漂移）；
- 超限 Expect 上传：**正文前** 413、带 reason；测试用原始 socket 记录
  `bytes_sent_after_100 = 0`（一个正文字节未发）；上游 `uploads_rejected` 仍为
  0、`total_bytes_received` 仍为 0，证明请求根本没到上游；
- 客户端 API 路径：`upload_file(expect_continue=True)` 超限时源文件读取偏移仍为
  0（正文一字节未读），拿到 413 后连接被主动断开；同一个 uploader 的下一次上传
  自动重连并 200；`on_continue` 只触发一次、返回给调用方的只有最终回执，100 在
  内部消化；
- 普通（非 Expect）超限上传：仍收到收包途中的 413，`received_bytes > limit`；
- 手工补测：网关 `--max-bytes` 固定上限时握手同样正确（8 KiB→100、128 KiB→
  413）；上游不可达时 Expect 请求收到明确的 `502`（而非挂起或裸断连）。

原有用例全部保持：普通上传、半包拒收（发出的与上游实收字节均 20480、上游未收
到整包）、拒收后再次上传、同连接 keep-alive 复用、close 模式回执后断连与重连。

### 手工演示：`bash demo/run_demo.sh`（实测输出摘要）

```
[4/5] gateway answered 100 Continue -- sending body now
      HTTP 200 OK {"status":"accepted","firmware":"ok.bin","received_bytes":8192}
[5/5] HTTP 413 Request Entity Too Large
      {"error":"firmware image too large","reason":"declared 131072 bytes, limit is 16384 bytes",
       "limit_bytes":16384,"received_bytes":0,"rejected_before_body":true}
      gateway answered 100 Continue -- sending body now
      upload #2 (after rejection): HTTP 200 OK {"received_bytes":8192}
upstream: {"uploads_completed":2,"uploads_rejected":0,"total_bytes_received":16384,...}
```

网关日志可核对：`answering 100 Continue ... (8192 bytes, limit 16384)`、
`pre-body 413 ... declared 131072 bytes > limit 16384`，随后下一次
`answering 100 Continue` + `relayed 200`。

### 回归中发现并修复的问题（实测）

加入 Expect 用例后，跑全套曾稳定暴露「普通快速整包上传收不到 413 回执」：
上游 `REJECT plain-big.bin after 65536/131072 bytes`，但客户端在网关侧只看到
断连、无回执；网关 DEBUG 日志显示那一刻上游头已读到 413、客户端随即断开。
直接对上游压整包可复现 RST。修复（上游拒收后有限 linger）后，同一用例连跑 3
次全套均为 73/73 PASS，单点重复上传亦稳定返回 413。

## 仍未完成 / 限制事项

- **Docker 未在本环境实际构建运行**（原因见上：无 Docker、无 socket、无权限、
  无网络）。`docker-compose.yml` 只做了结构/缩进检查与入口参数核对；镜像构建与
  `docker compose up` 需在有 Docker 的机器上复核。
- 网关与更新站的上限一致性依赖 `GET /health`（15 秒缓存）。若更新站在缓存窗口
  内改阈值，网关可能短暂放行后由上游收包途中拒收（此时走原有 413 逻辑，仍可
  正常回执）；也可用 `--max-bytes` 显式固定两端一致值。
- 仅支持 `Content-Length` 请求体，明确拒绝 `Transfer-Encoding: chunked`；未实现
  TLS、鉴权、HTTP/2。
- 上游 linger 是有界的（2 秒 / 4 MiB）；极端「永远发不完」的对端最终仍会被
  关连接，属预期。
- Expect 下正文停顿时网关按 `--body-idle-timeout`（默认 30 秒）中断；未做专门
  的慢客户端/并发压测。
