# 集成测试底座

纯 Python 标准库实现，包含：

- `mock_upstream.py`：OpenAI 兼容 mock 上游，支持正常/SSE/慢响应/错误码/断连/非法 JSON；
- `run_tests.py`：启动 mock + nginx、生成配置、跑配置负例和 HTTP 功能测试。

## 用法

```sh
# 静态编译了本模块的 nginx
python3 tests/run_tests.py --nginx /path/to/objs/nginx

# 动态模块
python3 tests/run_tests.py \
    --nginx /path/to/objs/nginx \
    --module-so /path/to/objs/ngx_ai_aggregator_module.so

# 保留临时目录（排查用）
python3 tests/run_tests.py --nginx ... --keep -v
```

默认只跑配置负例 + 骨架端点测试。随着里程碑推进，用 `--features` 打开对应分组：

| feature | 覆盖内容 |
|---|---|
| `upstream` | 非流式透传、非流式 chunked、上游 4xx/5xx 透传、慢响应、上游断连 |
| `auth` | 客户端 `Authorization` 被剥离、注入 `key_ref` 对应 key |
| `routing` | alias→real 改写（变长/变短）、未知模型 404 且不触达上游、非法 JSON/缺 model/405/未知端点 |
| `models` | `/v1/models` 返回静态别名集合 |
| `stream` | SSE 逐块到达、`[DONE]` |
| `weights` | 同 alias 多 provider 的加权随机分布（按 `X-AI-Upstream` 计数） |
| `ejection` | 失败 provider 连续失败后被摘除（共享状态），请求转给健康 provider |
| `discovery` | 自动发现填充共享快照（HTTP/HTTPS/chunked）；发现模型可路由但默认不在 `/v1/models` 列出；`auto_expose on` 时列出并按名去重（含单模型端点） |
| `metrics` | `/metrics` 的请求/上游计数、耗时直方图、`up` 与发现 gauge |
| `variables` | `$ai_provider/$ai_model/$ai_upstream_model/$ai_stream/$ai_status/$ai_ttfb` 在 access_log 中的取值（`client_auth` 组另外校验 `$ai_client`） || `client_auth` | `ai_client_key_file`：缺失/错误 key 401、allow_upstreams/allow_models 过滤、/v1/models 按客户端可见性裁剪 |
| `tls` | https 上游：正确 CA、`ssl_verify off`、错误 CA、SNI 不匹配；含 HTTPS 发现 |

例如全量功能：

```sh
python3 tests/run_tests.py --nginx ... \
    --features upstream,auth,routing,models,stream,weights,ejection,discovery,metrics,variables,client_auth,tls
```

`tls` 需要 nginx 构建时带 `--with-http_ssl_module`；不需要 TLS 的构建会
自动 skip 该分组。harness 会自动生成自签 CA/server 证书并启动 TLS mock。

如果 `--features upstream` 但探针发现 `/ai/v1/chat/completions` 仍返回 501
`not_implemented`，相关测试会自动 skip，不会制造假失败。

## mock 上游

单独运行：

```sh
python3 tests/mock_upstream.py --port 0
# mock upstream listening on 127.0.0.1:<port>
```

请求头控制行为：

| 头 | 行为 |
|---|---|
| `X-Mock-Status: 400` | 返回该状态 + OpenAI 风格错误 body |
| `X-Mock-Mode: abort` | 直接断开连接，不返回响应 |
| `X-Mock-Mode: invalid-json` | 返回非法 JSON |
| `X-Mock-Mode: sse` | 强制 SSE（即使 body 里没有 `stream:true`） |
| `X-Mock-Delay: 0.3` | 响应前 sleep |
| `X-Mock-First-Delay: 0.2` | 首个 SSE 块前 sleep |
| `X-Mock-Chunk-Delay: 0.2` | SSE 块之间 sleep |

非流式响应里带 `_mock.headers` / `_mock.body`，用于断言上游实际收到的头和
请求体（例如验证客户端 `Authorization` 被剥离、`model` 被改写）。

辅助端点：

- `GET /_health`：`{"status":"ok"}`
- `GET /_requests`：已收到的请求列表
- `POST /_reset`：清空请求列表

## 说明

- mock 与 nginx 都在 `127.0.0.1` 的临时端口上，互不冲突。
- 配置负例断言的是当前设计文档里的 EMERG 语义；如果语义调整，需要同步更新
  `ConfigValidationTests`。
- 还没有覆盖：权重分布、主动健康检查、自动发现、TLS、reload 后流式请求 drain。
  这些会随着对应里程碑补进 `--features` 分组。
