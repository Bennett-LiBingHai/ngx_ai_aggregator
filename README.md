# ngx_ai_aggregator_module（骨架）

AI 网关模块的 v1 骨架。行为/配置语义见 [`docs/ai聚合模块设计.md`](docs/ai聚合模块设计.md)，
实现结构见 [`docs/ai聚合模块架构设计.md`](docs/ai聚合模块架构设计.md)。

## 当前已实现

- 完整指令表面：`ai_aggregator*`、`ai_upstream { ... }`、`ai_key_file`、自动发现相关指令。
- 配置创建/合并与基本校验：
  - `ai_upstream` 重名、`format` 必填、`addr` 必填
  - `key` / `key_ref` 互斥、`weight` 范围
  - `base_path` 首尾 `/` 校验
  - `ai_aggregator on` 叶子 location 限制
  - `api on` 必须引用至少一个 `ai_upstream`
  - location 引用未定义 provider
  - `models_discovery` 必须配 `ai_models_cache_zone`
- **凭据**：
  - master 解析期读取 `ai_key_file`，校验普通文件、无 group/other 权限
  - `<ref> <key>` 逐行解析，`key_ref` 解析成实际 key 注入上游
  - 文件内容副本用完后清零；key 不进日志/admin
  - 负例：文件权限过宽、`key_ref` 找不到、有 `key_ref` 但没配 `ai_key_file`
- **自动发现（v1.5）**：
  - `ai_models_cache_zone` 共享区，按 provider 固定 slot + seqlock
  - 每个 worker 一个 timer，共享 `inflight` 原子标志，同一时刻只有一个 worker 拉取
  - 异步 HTTP(S) 客户端：resolver、连接、TLS（SNI/证书校验）、
    Content-Length / connection-close / **chunked** 响应
  - `models_path` / `models_json_path`（`data[].id` 这类简单语法）、
    `models_exclude` glob
  - 发现到的模型参与路由；`auto_expose off` 默认不出现在 `/v1/models`
  - reload 时按 provider 名 + 发现配置签名复用或清零共享快照
- content handler：
  - `/health`、`/healthz` → 200 JSON
  - `/metrics` → Prometheus 文本（请求/上游计数、耗时直方图、
    `up` 与发现 gauge；每 worker 独立计数，带 `worker` 标签）
  - `/admin*` → JSON 占位
  - `ai_aggregator_prefix` 下的 API 请求：
    - **M0**：非流式透传（`create_request` / `process_header` /
      event_pipe 缓冲）
    - 支持 `addr http://host[:port]`、`addr https://host[:port]` 和
      `addr upstream://name`
    - TLS：需 nginx 带 `--with-http_ssl_module`；`ssl_verify` 默认 on，
      `ssl_ca_file` 缺省用系统 CA，`ssl_server_name` 控制 SNI
    - 上游 4xx/5xx 原样透传，客户端 `Authorization` 等凭据头被剥离
    - 按 `key_ref` 注入上游凭据
    - **M2**：顶层 JSON 扫描 `model`/`stream`；静态 alias 路由
      （`models alias=real`）；`model` 字节区间改写，body 变长/变短都重建
      `Content-Length`
    - 端点白名单：`chat/completions`、`completions`、`embeddings`、
      `images/generations`、`audio/speech`；方法/未知端点按 404/405 返回
    - `GET /v1/models` 从静态路由表生成，不再转发给上游
    - `GET /v1/models/{model}` 返回单个 Model 对象（含 `created`），
      id 为对外 alias；未知 alias 返回 404 `model_not_found`
    - 错误：非法 JSON 400、缺 model 400、未知 model 404、body 超限 413
    - **M4**：`stream:true` / `audio/speech` 走非缓冲路径
      （`u->buffering=0`），chunked 解码 filter 逐块 flush，关闭 gzip
    - 非流式响应支持 Content-Length 和 chunked（event_pipe buffered
      chunked filter）
    - 同一 alias 多 provider：**无状态加权随机**（权重是静态配置，所有
      worker 共用，每次请求独立抽样）
    - 被动摘除：连接失败/502/503/504/超时连续 `ai_upstream_max_fails`
      次（默认 2）摘除 `ai_upstream_fail_timeout`（默认 10s），到期后
      试探恢复
    - 摘除状态在 `ai_aggregator_eject` 共享 zone 里用原子操作维护，
      所有 worker 看到同一份状态
    - 响应头 `X-AI-Upstream` 标识实际服务的 provider
  - 其他 → 404 JSON

### 当前边界

- `https://` 需要 nginx 构建时带 `--with-http_ssl_module`；无 SSL 构建
  配置 https 会在 `nginx -t` 报 EMERG。`upstream://` + TLS 暂未支持
  （池按 HTTP 处理）。
- 共享摘除区固定大小，最多 1024 个 provider；provider 名/顺序变化时
  reload 会清零摘除状态。
- 自动发现只支持 raw `http(s)://` 上游；`upstream://` + discovery 配置期 EMERG。
  `auto_expose off`（默认）时发现的模型只参与路由、不在 `/v1/models` 列出；
  `on` 时列入可见集合并按名字去重（与静态 alias 同名只列一次）。
  stale 时继续用旧快照；`/healthz` 把 stale 和摘除状态计入 readiness
  （引用到的 provider 全部不可用或未引用任何 provider 时返回 503）。
- 不做请求级重试：同请求 failover 列为可选里程碑（仅连接阶段，默认 off）；
  配额/usage 未做；请求体 gzip 暂返回 400 而不是 415。

## 构建

静态模块：

```sh
cd /path/to/nginx-1.30.0
# 需要 https 上游时加 --with-http_ssl_module；不加仍可构建，
# 但 https:// 配置会在 nginx -t 报 EMERG
./auto/configure --with-http_ssl_module \
    --add-module=/path/to/ngx_ai_aggregator_module
make
```

动态模块（TLS 同样需要 `--with-http_ssl_module` + `--with-compat`）：

```sh
cd /path/to/nginx-1.30.0
./auto/configure --with-compat --with-http_ssl_module \
    --add-dynamic-module=/path/to/ngx_ai_aggregator_module
make modules
# 把 objs/*.so 放到 modules 目录，并在 nginx.conf 顶部 load_module
```

## 运行示例

```sh
# 在模块目录下（examples/nginx.conf 使用相对 pid/日志路径）
mkdir -p logs
/path/to/objs/nginx -t -p "$PWD" -c examples/nginx.conf
/path/to/objs/nginx    -p "$PWD" -c examples/nginx.conf

curl -i http://127.0.0.1:18080/health
curl -i http://127.0.0.1:18080/healthz
```

`examples/nginx.conf` 里的上游是占位地址 `127.0.0.1:8080`；要测 API 透传，
用 `tests/run_tests.py --features upstream,auth` 会启动 mock 上游。
`ai_key_file` 和 `key_ref` 已实现；示例里保留注释，使用时取消注释并提供 0600 文件。

## 测试

```sh
python3 tests/run_tests.py --nginx /path/to/objs/nginx
python3 tests/run_tests.py --nginx /path/to/objs/nginx \
    --features upstream,auth,routing,models,stream,weights,ejection,discovery,tls  # 全量功能
python3 tests/run_tests.py --nginx /path/to/objs/nginx \
    --module-so /path/to/ngx_ai_aggregator_module.so   # 动态模块
```

默认跑配置负例和骨架端点；每个里程碑用 `--features` 打开对应功能分组
（`upstream`、`auth`、`routing`、`models`、`stream`、`weights`、`ejection`、
`discovery`、`tls`），详见 [`tests/README.md`](tests/README.md)。`tls` 需要用
SSL 构建的 nginx 跑。

## 下一步（TODO）

M0 + 凭据 + 静态路由 + SSE + 非流式 chunked + 加权随机/摘除 + TLS + 自动发现
+ 指标已完成：
`--features upstream,auth,routing,models,stream,weights,ejection,discovery,metrics,tls`
全绿。后续：

1. `$ai_*` 变量、admin 实际内容、TTFB/usage 指标。
2. 发现收尾：429 `Retry-After`、`models_json_path` 配置期校验。

可选（未排期）：同请求**连接阶段** failover（`ai_upstream_retry` /
`ai_upstream_retry_tries`），默认 off；请求字节已发出或首字节已返回后不重试。

## 文件

| 文件 | 说明 |
|---|---|
| `ngx_ai_aggregator.h` | 公共类型与声明 |
| `ngx_ai_aggregator_module.c` | module 定义、指令表、conf、校验 |
| `ngx_ai_aggregator_config.c` | `ai_upstream` 块与数组字段解析 |
| `ngx_ai_aggregator_handler.c` | content handler、端点分发、body 读取、alias 路由 |
| `ngx_ai_aggregator_discovery.c` | 自动发现：worker timer、异步 HTTP(S)、共享快照 |
| `ngx_ai_aggregator_json.c` | 最小 JSON 扫描：顶层 model/stream |
| `ngx_ai_aggregator_upstream.c` | core upstream 集成：请求构造、响应头解析、缓冲 |
| `examples/nginx.conf` | 可运行的最小配置 |
| `tests/` | mock 上游 + 集成测试底座 |
| `docs/` | 设计与架构文档 |
