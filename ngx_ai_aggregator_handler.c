/*
 * content handler：端点分发、请求体解析、静态 alias 路由、上游转发入口。
 *
 * 当前能力：
 *   - 内建端点 /health、/healthz、/metrics、/admin 只读端点
 *   - GET /v1/models：从静态路由表生成
 *   - POST 模型端点：读取 body、解析顶层 model、alias→real 改写、转发
 *
 * 流式（SSE）仍在后续里程碑实现；chunked 上游响应暂不支持。
 */


#include "ngx_ai_aggregator.h"


/* stream_options 定位结果：用于给流式请求注入 include_usage。 */
typedef struct {
  size_t     obj_open;        /* 顶层对象 '{' 偏移 */
  size_t     obj_end;         /* 顶层对象 '}' 之后偏移 */
  size_t     so_start;        /* stream_options 值原始区间 */
  size_t     so_end;
  size_t     iu_start;        /* include_usage 值原始区间 */
  size_t     iu_end;
  ngx_uint_t obj_seen;
  ngx_uint_t obj_has_members; /* 顶层对象是否已有成员 */
  ngx_uint_t so_seen;
  ngx_uint_t so_type;
  ngx_uint_t so_open;         /* stream_options 容器尚未闭合 */
  ngx_uint_t so_has_members;  /* stream_options 对象是否已有成员 */
  ngx_uint_t in_so;           /* 正在 stream_options 对象内 */
  ngx_uint_t iu_seen;
  ngx_uint_t iu_type;         /* include_usage 值类型 */
} ngx_ai_stream_opts_t;


/* 发送固定内容响应；返回 send_header/output_filter 的结果。 */
static ngx_int_t ngx_ai_send(ngx_http_request_t *r, ngx_uint_t status,
    ngx_str_t *content_type, const char *body, size_t len);

/* 发送已经构造好的 buffer；用于 /v1/models 等预拼响应，避免再拷一次。 */
static ngx_int_t ngx_ai_send_buf(ngx_http_request_t *r, ngx_uint_t status,
    ngx_str_t *content_type, ngx_buf_t *b);

/* 发送响应并 finalize；用于异步 body 回调里的错误响应。 */
static void ngx_ai_finish(ngx_http_request_t *r, ngx_uint_t status,
    const char *body, size_t len);

/* 全部候选被摘除的 503；retry_ms > 0 时带 Retry-After。 */
static void ngx_ai_finish_unavailable(ngx_http_request_t *r,
    ngx_msec_t retry_ms);

/* 405 响应，带 Allow 头。 */
static ngx_int_t ngx_ai_method_not_allowed(ngx_http_request_t *r,
    const char *allow);

/* 比较 r->uri（或任意 ngx_str_t）是否与字面量 s 完全相等。 */
static ngx_int_t ngx_ai_uri_eq(ngx_str_t *uri, const char *s);

/* 判断 ngx_str_t 是否以 prefix 开头。 */
static ngx_int_t ngx_ai_uri_starts(ngx_str_t *uri, ngx_str_t *prefix);

/* API 请求入口：端点分发、建 ctx、异步读取 body。 */
static ngx_int_t ngx_ai_start_api(ngx_http_request_t *r,
    ngx_ai_aggregator_loc_conf_t *alcf);

/* 请求体读完后：解析 JSON、查路由、改写 model、启动上游。 */
static void ngx_ai_body_ready(ngx_http_request_t *r);

/* 生成 /v1/models 响应。 */
static ngx_int_t ngx_ai_models_response(ngx_http_request_t *r,
    ngx_ai_aggregator_loc_conf_t *alcf, ngx_ai_client_t *client);

/* 生成 /v1/models/{model} 响应：单个 Model 对象。 */
static ngx_int_t ngx_ai_model_response(ngx_http_request_t *r,
    ngx_ai_aggregator_loc_conf_t *alcf, ngx_str_t *id,
    ngx_ai_client_t *client);

/* 生成 /healthz 响应：统计当前 location 引用 provider 的可用数。 */
static ngx_int_t ngx_ai_ready_response(ngx_http_request_t *r,
    ngx_ai_aggregator_loc_conf_t *alcf);

/* 判断后缀是否为允许的 POST 模型端点。 */
static ngx_int_t ngx_ai_is_post_endpoint(ngx_str_t *suffix);

/* 把请求体拼成连续 buffer；超过 max 返回 NGX_DECLINED。 */
static ngx_int_t ngx_ai_read_body(ngx_http_request_t *r, ngx_str_t *body,
    size_t max);

/* 在 alias 的候选里做加权随机，跳过摘除中/无权使用的 provider。 */
static ngx_ai_provider_t *ngx_ai_select_route(
    ngx_ai_aggregator_loc_conf_t *alcf, ngx_str_t *model,
    ngx_ai_client_t *client, ngx_str_t *real, ngx_uint_t *found,
    ngx_uint_t *permitted, ngx_msec_t *retry_after);

/* 记录候选 provider 的最短剩余摘除时长（ms）。 */
static void ngx_ai_retry_track(ngx_ai_provider_t *p, ngx_msec_t *best);

/* 判断某个 provider 是否已有该 alias 的静态路由（避免和发现结果重复加权）。 */
static ngx_int_t ngx_ai_static_has_provider(
    ngx_ai_aggregator_loc_conf_t *alcf, ngx_ai_provider_t *p,
    ngx_str_t *model);

/* 在 provider 的共享发现快照里查 model。 */
static ngx_int_t ngx_ai_discovered_has(ngx_ai_provider_t *p,
    ngx_str_t *model);

/* 判断 route[i] 的 alias 是否在前面出现过（用于 /v1/models 去重）。 */
static ngx_int_t ngx_ai_alias_seen(ngx_ai_route_t *routes, ngx_uint_t i,
    ngx_ai_client_t *client);

/* 收集可见的发现模型名：只取 discovery 且 auto_expose 打开、已有成功快照的 provider。 */
static ngx_int_t ngx_ai_discovered_collect(ngx_http_request_t *r,
    ngx_ai_aggregator_loc_conf_t *alcf, ngx_array_t *names,
    ngx_ai_client_t *client);

/* 判断 name 是否等于某个客户端可见的静态 alias。 */
static ngx_int_t ngx_ai_static_alias_has(ngx_ai_route_t *routes, ngx_uint_t n,
    ngx_str_t *name, ngx_ai_client_t *client);

/* 判断 name 是否已在前 n 个发现名里出现过。 */
static ngx_int_t ngx_ai_name_seen(ngx_str_t *names, ngx_uint_t n,
    ngx_str_t *name);

/* 把 body 里的 model 原始区间替换成 real，并按需注入 stream_options。 */
static ngx_int_t ngx_ai_rewrite_body(ngx_http_request_t *r, ngx_str_t *body,
    ngx_ai_json_req_t *req, ngx_str_t *real, ngx_uint_t replace_model,
    ngx_ai_stream_opts_t *opts, ngx_uint_t inject_usage);

/* 定位请求体里的 stream_options / include_usage 区间。 */
static ngx_int_t ngx_ai_stream_opts_handler(void *ctx,
    ngx_ai_json_value_t *v);

/* 判断 JSON key 是否等于字面量。 */
static ngx_int_t ngx_ai_json_key_is(ngx_str_t *key, const char *s);

/* 校验 Authorization: Bearer key；成功返回客户端记录，否则 NULL。 */
static ngx_ai_client_t *ngx_ai_client_auth(ngx_http_request_t *r,
    ngx_ai_aggregator_main_conf_t *amcf);

/* 取 Authorization 里的 Bearer token；没有则 NGX_DECLINED。 */
static ngx_int_t ngx_ai_client_token(ngx_http_request_t *r,
    ngx_str_t *token);

/* 长度无关的 key 比较，避免计时侧信道。 */
static ngx_int_t ngx_ai_key_eq(ngx_str_t *a, ngx_str_t *b);

/* 客户端是否允许使用该 provider / 模型；NULL 客户端表示不限制。 */
static ngx_int_t ngx_ai_client_allows_provider(ngx_ai_client_t *c,
    ngx_ai_provider_t *p);
static ngx_int_t ngx_ai_client_allows_model(ngx_ai_client_t *c,
    ngx_str_t *model);

/* 401（带 WWW-Authenticate）的 JSON 响应。 */
static ngx_int_t ngx_ai_unauthorized(ngx_http_request_t *r);


/* JSON 响应的 Content-Type。 */
static ngx_str_t  ngx_ai_json_type = ngx_string("application/json");

/* 纯文本响应的 Content-Type（/metrics）。 */
static ngx_str_t  ngx_ai_text_type = ngx_string("text/plain");

/* /admin 端点的绝对路径前缀；内建端点不参与 ai_aggregator_prefix。 */
static ngx_str_t  ngx_ai_admin_prefix = ngx_string("/admin/");


/* 允许转发的 POST 模型端点；以 ngx_null_string 结尾。 */
static ngx_str_t  ngx_ai_post_endpoints[] = {
    ngx_string("chat/completions"),
    ngx_string("completions"),
    ngx_string("embeddings"),
    ngx_string("images/generations"),
    ngx_string("audio/speech"),
    ngx_null_string
};

/*
 * OpenAI Model 对象模板；/v1/models 列表和 /v1/models/{model} 共用。
 * id/object/created/owned_by 是规范里的 required 字段。
 */
static const char  ngx_ai_model_item_fmt[] =
    "{\"id\":\"%V\",\"object\":\"model\",\"created\":%T,"
    "\"owned_by\":\"ai-gateway\"}";


/* /health 响应体：只表示 worker 存活，不检查上游。 */
static const char  ngx_ai_health_body[] =
    "{\"status\":\"ok\"}\n";

/* API 请求找不到可用 provider 时的 503。 */
static const char  ngx_ai_unavailable_body[] =
    "{\"error\":{\"message\":\"no upstream available\","
    "\"type\":\"server_error\",\"param\":null,"
    "\"code\":\"upstream_unavailable\"}}\n";

/* 不匹配任何已启用端点时的 404。 */
static const char  ngx_ai_not_found_body[] =
    "{\"error\":{\"message\":\"not found\","
    "\"type\":\"invalid_request_error\",\"param\":null,"
    "\"code\":\"not_found\"}}\n";

/* 请求体不是合法 JSON。 */
static const char  ngx_ai_invalid_json_body[] =
    "{\"error\":{\"message\":\"invalid JSON request body\","
    "\"type\":\"invalid_request_error\",\"param\":null,"
    "\"code\":\"invalid_json\"}}\n";

/* 缺少 model 字段。 */
static const char  ngx_ai_model_required_body[] =
    "{\"error\":{\"message\":\"model is required\","
    "\"type\":\"invalid_request_error\",\"param\":null,"
    "\"code\":\"model_required\"}}\n";

/* model 不在可路由集合里。 */
static const char  ngx_ai_model_not_found_body[] =
    "{\"error\":{\"message\":\"model not found\","
    "\"type\":\"invalid_request_error\",\"param\":null,"
    "\"code\":\"model_not_found\"}}\n";

/* 请求体超过 request_max_json。 */
static const char  ngx_ai_too_large_body[] =
    "{\"error\":{\"message\":\"request body too large\","
    "\"type\":\"invalid_request_error\",\"param\":null,"
    "\"code\":\"request_too_large\"}}\n";

/* 方法不允许。 */
static const char  ngx_ai_method_body[] =
    "{\"error\":{\"message\":\"method not allowed\","
    "\"type\":\"invalid_request_error\",\"param\":null,"
    "\"code\":\"method_not_allowed\"}}\n";

/* 模块内部错误。 */
static const char  ngx_ai_internal_body[] =
    "{\"error\":{\"message\":\"internal error\","
    "\"type\":\"server_error\",\"param\":null,"
    "\"code\":\"internal_error\"}}\n";

/* 客户端 key 缺失或无效。 */
static const char  ngx_ai_unauthorized_body[] =
    "{\"error\":{\"message\":\"missing or invalid api key\","
    "\"type\":\"invalid_request_error\",\"param\":null,"
    "\"code\":\"invalid_api_key\"}}\n";

/* 客户端无权使用该模型或上游。 */
static const char  ngx_ai_forbidden_body[] =
    "{\"error\":{\"message\":\"permission denied\","
    "\"type\":\"invalid_request_error\",\"param\":null,"
    "\"code\":\"permission_denied\"}}\n";


/*
 * content handler 入口。
 * r 为当前请求；返回内容下发结果，由 content phase 负责 finalize。
 *
 * 分发顺序：
 *   1. 绝对路径内建端点（/health、/healthz、/metrics、/admin）
 *   2. ai_aggregator_prefix 下的 API 请求
 *   3. 其他 → 404 JSON
 */
ngx_int_t
ngx_ai_aggregator_handler(ngx_http_request_t *r)
{
    ngx_ai_aggregator_loc_conf_t  *alcf;   /* 当前 location 的模块配置 */
    ngx_ai_aggregator_main_conf_t *amcf;   /* http 级配置，取客户端 key 表 */
    ngx_ai_client_t               *client; /* /metrics、/admin 的鉴权结果 */
    ngx_buf_t                     *b;      /* /metrics 渲染结果 */
    ngx_str_t                      suffix; /* /admin/ 之后的路径 */
    ngx_int_t                      rc;     /* admin 渲染结果 */

    alcf = ngx_http_get_module_loc_conf(r, ngx_ai_aggregator_module);
    amcf = ngx_http_get_module_main_conf(r, ngx_ai_aggregator_module);

    /* 内建端点：绝对路径，优先于 prefix */
    if (alcf->health && ngx_ai_uri_eq(&r->uri, "/health")) {
        return ngx_ai_send(r, NGX_HTTP_OK, &ngx_ai_json_type,
                           ngx_ai_health_body,
                           sizeof(ngx_ai_health_body) - 1);
    }

    if (alcf->health && ngx_ai_uri_eq(&r->uri, "/healthz")) {
        return ngx_ai_ready_response(r, alcf);
    }

    if (alcf->metrics && ngx_ai_uri_eq(&r->uri, "/metrics")) {
        if (amcf->client_key_file.len) {
            client = ngx_ai_client_auth(r, amcf);

            if (client == NULL || !(client->scope & NGX_AI_SCOPE_METRICS)) {
                return ngx_ai_unauthorized(r);
            }
        }

        b = ngx_ai_metrics_render(r);

        if (b == NULL) {
            return NGX_HTTP_INTERNAL_SERVER_ERROR;
        }

        return ngx_ai_send_buf(r, NGX_HTTP_OK, &ngx_ai_text_type, b);
    }

    if (alcf->admin && ngx_ai_uri_starts(&r->uri, &ngx_ai_admin_prefix)) {
        if (amcf->client_key_file.len) {
            client = ngx_ai_client_auth(r, amcf);

            if (client == NULL || !(client->scope & NGX_AI_SCOPE_ADMIN)) {
                return ngx_ai_unauthorized(r);
            }
        }

        if (r->method != NGX_HTTP_GET && r->method != NGX_HTTP_HEAD) {
            return ngx_ai_method_not_allowed(r, "GET, HEAD");
        }

        suffix.data = r->uri.data + ngx_ai_admin_prefix.len;
        suffix.len = r->uri.len - ngx_ai_admin_prefix.len;

        rc = ngx_ai_admin_render(r, &suffix, &b);

        if (rc == NGX_DECLINED) {
            return ngx_ai_send(r, NGX_HTTP_NOT_FOUND, &ngx_ai_json_type,
                               ngx_ai_not_found_body,
                               sizeof(ngx_ai_not_found_body) - 1);
        }

        if (rc != NGX_OK) {
            return NGX_HTTP_INTERNAL_SERVER_ERROR;
        }

        return ngx_ai_send_buf(r, NGX_HTTP_OK, &ngx_ai_json_type, b);
    }

    /* API 面：端点分发 + 模型路由 */
    if (alcf->api && ngx_ai_uri_starts(&r->uri, &alcf->prefix)) {
        return ngx_ai_start_api(r, alcf);
    }

    return ngx_ai_send(r, NGX_HTTP_NOT_FOUND, &ngx_ai_json_type,
                       ngx_ai_not_found_body,
                       sizeof(ngx_ai_not_found_body) - 1);
}


/*
 * API 请求入口。
 *
 * 先按 suffix 分发：
 *   - models：GET/HEAD 直接生成
 *   - 允许的 POST 模型端点：异步读 body，交给 ngx_ai_body_ready
 *   - 其他：404
 */
static ngx_int_t
ngx_ai_start_api(ngx_http_request_t *r, ngx_ai_aggregator_loc_conf_t *alcf)
{
    ngx_ai_aggregator_ctx_t       *ctx;    /* 本次请求的模块上下文 */
    ngx_ai_aggregator_main_conf_t *amcf;   /* http 级配置 */
    ngx_ai_client_t               *client; /* 通过鉴权的客户端 */
    ngx_str_t                      suffix; /* ai_aggregator_prefix 之后的路径 */
    ngx_int_t                      rc;     /* 读 body 的返回值 */

    /* 配置了 ai_client_key_file 时，API 面必须先过鉴权 */
    amcf = ngx_http_get_module_main_conf(r, ngx_ai_aggregator_module);
    client = NULL;

    if (amcf->client_key_file.len) {
        client = ngx_ai_client_auth(r, amcf);

        if (client == NULL || !(client->scope & NGX_AI_SCOPE_API)) {
            return ngx_ai_unauthorized(r);
        }
    }

    if (alcf->resolved == NULL || alcf->resolved->nelts == 0) {
        return ngx_ai_send(r, NGX_HTTP_SERVICE_UNAVAILABLE,
                           &ngx_ai_json_type, ngx_ai_unavailable_body,
                           sizeof(ngx_ai_unavailable_body) - 1);
    }

    if (r->uri.len < alcf->prefix.len) {
        return ngx_ai_send(r, NGX_HTTP_NOT_FOUND, &ngx_ai_json_type,
                           ngx_ai_not_found_body,
                           sizeof(ngx_ai_not_found_body) - 1);
    }

    suffix.data = r->uri.data + alcf->prefix.len;
    suffix.len = r->uri.len - alcf->prefix.len;

    /* GET/HEAD /v1/models：从路由表生成 */
    if (ngx_ai_uri_eq(&suffix, "models")) {
        if (r->method != NGX_HTTP_GET && r->method != NGX_HTTP_HEAD) {
            return ngx_ai_method_not_allowed(r, "GET, HEAD");
        }

        return ngx_ai_models_response(r, alcf, client);
    }

    /* GET/HEAD /v1/models/{model}：单个 Model 对象 */
    if (suffix.len > sizeof("models/") - 1
        && ngx_strncmp(suffix.data, "models/", sizeof("models/") - 1) == 0)
    {
        if (r->method != NGX_HTTP_GET && r->method != NGX_HTTP_HEAD) {
            return ngx_ai_method_not_allowed(r, "GET, HEAD");
        }

        suffix.data += sizeof("models/") - 1;
        suffix.len  -= sizeof("models/") - 1;

        return ngx_ai_model_response(r, alcf, &suffix, client);
    }

    if (!ngx_ai_is_post_endpoint(&suffix)) {
        return ngx_ai_send(r, NGX_HTTP_NOT_FOUND, &ngx_ai_json_type,
                           ngx_ai_not_found_body,
                           sizeof(ngx_ai_not_found_body) - 1);
    }

    if (r->method != NGX_HTTP_POST) {
        return ngx_ai_method_not_allowed(r, "POST");
    }

    ctx = ngx_pcalloc(r->pool, sizeof(ngx_ai_aggregator_ctx_t));
    if (ctx == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    ctx->head = (r->method == NGX_HTTP_HEAD);
    ctx->client = client;
    ctx->max_response = amcf->max_response;
    ctx->usage_tracking = amcf->usage_tracking;

    /* audio/speech 的响应是二进制流，按流式处理 */
    if (suffix.len == sizeof("audio/speech") - 1
        && ngx_strncmp(suffix.data, "audio/speech", suffix.len) == 0)
    {
        ctx->streaming = 1;
    }

    ngx_http_set_ctx(r, ctx, ngx_ai_aggregator_module);

    rc = ngx_http_read_client_request_body(r, ngx_ai_body_ready);
    if (rc >= NGX_HTTP_SPECIAL_RESPONSE) {
        return rc;
    }

    /* body 读完或正在读；回调会接管请求生命周期 */
    return NGX_DONE;
}


/*
 * 请求体读取完成后的回调。
 *
 * 解析顶层 model/stream，在 location 的静态路由表里找 alias，必要时
 * 改写 body 中的 model，然后建立 core upstream。
 */
static void
ngx_ai_body_ready(ngx_http_request_t *r)
{
    ngx_ai_aggregator_ctx_t        *ctx;      /* 请求上下文 */
    ngx_ai_aggregator_loc_conf_t   *alcf;     /* location 配置 */
    ngx_ai_aggregator_main_conf_t  *amcf;     /* 全局配置 */
    ngx_ai_provider_t              *provider; /* 命中的 provider */
    ngx_str_t                       real;     /* 上游真实模型名 */
    ngx_ai_json_req_t               jreq;     /* JSON 顶层字段 */
    ngx_str_t                       body;     /* 连续请求体 */
    ngx_int_t                       rc;       /* 读 body 的返回值 */
    ngx_uint_t                      found;    /* alias 是否存在（用于 404/503） */
    ngx_uint_t                      permitted;/* 是否有客户端可用候选 */
    ngx_msec_t                      retry_after; /* 最短剩余摘除时长，用于 503 */
    ngx_ai_stream_opts_t            opts;     /* stream_options 定位结果 */
    ngx_uint_t                      replace_model; /* 是否需要改写 model */
    ngx_uint_t                      inject_usage;  /* 是否注入 include_usage */

    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);
    alcf = ngx_http_get_module_loc_conf(r, ngx_ai_aggregator_module);
    amcf = ngx_http_get_module_main_conf(r, ngx_ai_aggregator_module);

    if (ctx == NULL) {
        ngx_ai_finish(r, NGX_HTTP_INTERNAL_SERVER_ERROR, ngx_ai_internal_body,
                      sizeof(ngx_ai_internal_body) - 1);
        return;
    }

    //收集整个请求体
    rc = ngx_ai_read_body(r, &body, amcf->request_max_json);

    if (rc == NGX_DECLINED) {
        ngx_ai_finish(r, NGX_HTTP_REQUEST_ENTITY_TOO_LARGE,
                      ngx_ai_too_large_body,
                      sizeof(ngx_ai_too_large_body) - 1);
        return;
    }

    if (rc != NGX_OK) {
        ngx_ai_finish(r, NGX_HTTP_INTERNAL_SERVER_ERROR, ngx_ai_internal_body,
                      sizeof(ngx_ai_internal_body) - 1);
        return;
    }

    ctx->request_bytes = body.len;  /* $ai_request_bytes */

    //提取请求信息
    if (ngx_ai_json_parse_request(body.data, body.len, &jreq) != NGX_OK) {
        ngx_ai_finish(r, NGX_HTTP_BAD_REQUEST, ngx_ai_invalid_json_body,
                      sizeof(ngx_ai_invalid_json_body) - 1);
        return;
    }

    if (!jreq.has_model || jreq.model.len == 0) {
        ngx_ai_finish(r, NGX_HTTP_BAD_REQUEST, ngx_ai_model_required_body,
                      sizeof(ngx_ai_model_required_body) - 1);
        return;
    }

    /* $ai_model：客户端请求的别名（model 值仍指向请求体内存） */
    ctx->alias = jreq.model;

    /* 客户端 allow_models 之外的模型一律拒绝 */
    if (!ngx_ai_client_allows_model(ctx->client, &jreq.model)) {
        ngx_ai_finish(r, NGX_HTTP_FORBIDDEN, ngx_ai_forbidden_body,
                      sizeof(ngx_ai_forbidden_body) - 1);
        return;
    }

    /* stream:true 走非缓冲转发 */
    ctx->streaming = ctx->streaming || jreq.stream;

    //查找模型路由：alias 不存在 404；无权使用 403；全部候选被摘除 503
    provider = ngx_ai_select_route(alcf, &jreq.model, ctx->client, &real,
                                   &found, &permitted, &retry_after);

    if (provider == NULL) {
        if (!found) {
            ngx_ai_finish(r, NGX_HTTP_NOT_FOUND, ngx_ai_model_not_found_body,
                          sizeof(ngx_ai_model_not_found_body) - 1);

        } else if (!permitted) {
            ngx_ai_finish(r, NGX_HTTP_FORBIDDEN, ngx_ai_forbidden_body,
                          sizeof(ngx_ai_forbidden_body) - 1);

        } else {
            ngx_ai_finish_unavailable(r, retry_after);
        }

        return;
    }

    ctx->provider = provider;
    ctx->real = real;  /* $ai_upstream_model：实际发给上游的名字 */

    replace_model = (real.len != jreq.model.len
                     || ngx_strncmp(real.data, jreq.model.data,
                                    jreq.model.len) != 0);

    inject_usage = 0;
    ngx_memzero(&opts, sizeof(opts));

    /*
     * ai_usage_tracking on 且客户端要流式时，给请求补
     * stream_options.include_usage=true，保证上游回传 usage。
     * 上游会多发一条 choices 为空的 usage 事件，客户端可见输出会多一条。
     */
    if (ctx->usage_tracking && jreq.stream) {
        if (ngx_ai_json_scan(body.data, body.len,
                             ngx_ai_stream_opts_handler, &opts) == NGX_OK
            && opts.obj_seen)
        {
            inject_usage = 1;
        }
    }

    if (replace_model || inject_usage) {
        if (ngx_ai_rewrite_body(r, &body, &jreq, &real, replace_model,
                                &opts, inject_usage) != NGX_OK)
        {
            ngx_ai_finish(r, NGX_HTTP_INTERNAL_SERVER_ERROR,
                          ngx_ai_internal_body,
                          sizeof(ngx_ai_internal_body) - 1);
            return;
        }
    }

    if (ngx_ai_upstream_start(r, provider) != NGX_OK) {
        ngx_ai_finish(r, NGX_HTTP_INTERNAL_SERVER_ERROR, ngx_ai_internal_body,
                      sizeof(ngx_ai_internal_body) - 1);
        return;
    }
}


/*
 * 生成 /v1/models 响应。
 *
 * 可见集合 = 静态路由 alias ∪（auto_expose on 时）发现快照里的模型名。
 * 两部分都按名字去重：发现模型与静态 alias 同名时只列一次。
 */
static ngx_int_t
ngx_ai_models_response(ngx_http_request_t *r,
    ngx_ai_aggregator_loc_conf_t *alcf, ngx_ai_client_t *client)
{
    static const char  prefix[] = "{\"object\":\"list\",\"data\":[";
    static const char  suffix[] = "]}";

    ngx_ai_aggregator_main_conf_t  *amcf; /* http 级配置，取 created */
    ngx_ai_route_t  *routes;      /* 路由数组首元素 */
    ngx_uint_t       nroutes;     /* 静态路由数量 */
    ngx_array_t     *names;       /* 可见的发现模型名（auto_expose） */
    ngx_str_t       *discovered;  /* names 首元素 */
    ngx_uint_t       i, j;        /* 遍历下标 */
    ngx_uint_t       first;       /* 是否还是第一个输出项 */
    size_t           len;         /* 响应体总长度 */
    size_t           item_len;    /* item_fmt 去掉 %V/%T 后的固定长度 */
    time_t           created;     /* Model.created，配置加载时固定 */
    ngx_buf_t       *b;           /* 预拼的响应 buffer */
    u_char          *last;        /* 写指针 */

    routes = alcf->routes ? alcf->routes->elts : NULL;
    nroutes = alcf->routes ? alcf->routes->nelts : 0;

    amcf = ngx_http_get_module_main_conf(r, ngx_ai_aggregator_module);
    created = amcf->created;

    names = ngx_array_create(r->pool, 8, sizeof(ngx_str_t));
    if (names == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    if (ngx_ai_discovered_collect(r, alcf, names, client) != NGX_OK) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    //计算响应体长度；多候选路由表要按 alias 去重
    item_len = sizeof(ngx_ai_model_item_fmt) - 1 - 2 - 2;  /* %V、%T 各 2 字符 */

    len = (sizeof(prefix) - 1) + (sizeof(suffix) - 1);
    first = 1;

    for (i = 0; i < nroutes; i++) {
        if (ngx_ai_alias_seen(routes, i, client)
            || !ngx_ai_client_allows_model(client, &routes[i].alias)
            || !ngx_ai_client_allows_provider(client, routes[i].provider))
        {
            continue;
        }

        len += item_len + routes[i].alias.len + NGX_TIME_T_LEN
               + (first ? 0 : 1);
        first = 0;
    }

    /* 发现模型去重：静态 alias + 之前已列出的发现名 */
    discovered = names->elts;

    for (j = 0; j < names->nelts; j++) {
        if (ngx_ai_static_alias_has(routes, nroutes, &discovered[j], client)
            || ngx_ai_name_seen(discovered, j, &discovered[j])
            || !ngx_ai_client_allows_model(client, &discovered[j]))
        {
            continue;
        }

        len += item_len + discovered[j].len + NGX_TIME_T_LEN
               + (first ? 0 : 1);
        first = 0;
    }

    b = ngx_create_temp_buf(r->pool, len);
    if (b == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    //填充响应体
    last = ngx_cpymem(b->pos, prefix, sizeof(prefix) - 1);
    first = 1;

    for (i = 0; i < nroutes; i++) {
        if (ngx_ai_alias_seen(routes, i, client)
            || !ngx_ai_client_allows_model(client, &routes[i].alias)
            || !ngx_ai_client_allows_provider(client, routes[i].provider))
        {
            continue;
        }

        if (!first) {
            *last++ = ',';
        }

        last = ngx_sprintf(last, ngx_ai_model_item_fmt,
                           &routes[i].alias, created);
        first = 0;
    }

    for (j = 0; j < names->nelts; j++) {
        if (ngx_ai_static_alias_has(routes, nroutes, &discovered[j], client)
            || ngx_ai_name_seen(discovered, j, &discovered[j])
            || !ngx_ai_client_allows_model(client, &discovered[j]))
        {
            continue;
        }

        if (!first) {
            *last++ = ',';
        }

        last = ngx_sprintf(last, ngx_ai_model_item_fmt,
                           &discovered[j], created);
        first = 0;
    }

    last = ngx_cpymem(last, suffix, sizeof(suffix) - 1);

    b->last = last;
    b->last_buf = 1;
    b->last_in_chain = 1;

    return ngx_ai_send_buf(r, NGX_HTTP_OK, &ngx_ai_json_type, b);
}


/*
 * 生成 /v1/models/{model} 响应：单个 Model 对象。
 *
 * 查找范围与 /v1/models 的可见集合一致：静态 alias，加上
 * auto_expose on 时可路由的发现模型；id 用请求里的 alias。
 * 未知模型返回 404 model_not_found。
 */
static ngx_int_t
ngx_ai_model_response(ngx_http_request_t *r,
    ngx_ai_aggregator_loc_conf_t *alcf, ngx_str_t *id,
    ngx_ai_client_t *client)
{
    ngx_ai_aggregator_main_conf_t  *amcf;    /* http 级配置，取 created */
    ngx_ai_route_t   *routes;                /* 路由数组首元素 */
    ngx_ai_provider_t **providers;           /* 引用的 provider 数组 */
    ngx_ai_provider_t *p;                    /* 当前 provider */
    ngx_uint_t        i;                     /* 遍历下标 */
    ngx_uint_t        found;                 /* 是否命中可见集合 */
    size_t            len;                   /* 响应体长度 */
    size_t            item_len;              /* 模板去掉 %V/%T 的固定长度 */
    ngx_buf_t        *b;                     /* 预拼的响应 buffer */

    routes = alcf->routes ? alcf->routes->elts : NULL;
    found = 0;

    for (i = 0; routes && i < alcf->routes->nelts; i++) {
        if (routes[i].alias.len == id->len
            && ngx_strncmp(routes[i].alias.data, id->data, id->len) == 0
            && ngx_ai_client_allows_model(client, id)
            && ngx_ai_client_allows_provider(client, routes[i].provider))
        {
            found = 1;
            break;
        }
    }

    /* 静态 alias 没命中时，auto_expose on 的发现模型同样可见 */
    if (!found && alcf->resolved && ngx_ai_client_allows_model(client, id)) {
        providers = alcf->resolved->elts;

        for (i = 0; i < alcf->resolved->nelts; i++) {
            p = providers[i];

            if (p->discovery && p->auto_expose
                && ngx_ai_client_allows_provider(client, p)
                && ngx_ai_discovered_has(p, id))
            {
                found = 1;
                break;
            }
        }
    }

    if (!found) {
        return ngx_ai_send(r, NGX_HTTP_NOT_FOUND, &ngx_ai_json_type,
                           ngx_ai_model_not_found_body,
                           sizeof(ngx_ai_model_not_found_body) - 1);
    }

    amcf = ngx_http_get_module_main_conf(r, ngx_ai_aggregator_module);

    item_len = sizeof(ngx_ai_model_item_fmt) - 1 - 2 - 2;  /* %V、%T 各 2 字符 */
    len = item_len + id->len + NGX_TIME_T_LEN;

    b = ngx_create_temp_buf(r->pool, len);
    if (b == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    b->last = ngx_sprintf(b->last, ngx_ai_model_item_fmt, id, amcf->created);
    b->last_buf = 1;
    b->last_in_chain = 1;

    return ngx_ai_send_buf(r, NGX_HTTP_OK, &ngx_ai_json_type, b);
}


/*
 * 生成 /healthz 响应。
 *
 * 只读被动状态：provider 可用 = 不在摘除期，且（开启发现时）快照不 stale。
 * 当前 location 引用的 provider 至少一个可用 → 200，否则 503；
 * 没有引用任何 provider 也返回 503。
 */
static ngx_int_t
ngx_ai_ready_response(ngx_http_request_t *r,
    ngx_ai_aggregator_loc_conf_t *alcf)
{
    ngx_ai_provider_t **providers;  /* 引用的 provider 数组 */
    ngx_ai_provider_t  *p;          /* 当前 provider */
    ngx_uint_t          total;      /* 引用总数 */
    ngx_uint_t          available;  /* 可用数 */
    ngx_uint_t          i;          /* 遍历下标 */
    ngx_uint_t          ready;      /* 是否 ready */
    ngx_buf_t          *b;          /* 响应 buffer */

    providers = alcf->resolved ? alcf->resolved->elts : NULL;
    total = alcf->resolved ? alcf->resolved->nelts : 0;
    available = 0;

    for (i = 0; i < total; i++) {
        p = providers[i];

        if (!ngx_ai_provider_available(p)) {
            continue;
        }

        if (p->discovery
            && ngx_ai_discovery_state(p) == NGX_AI_MODELS_STALE)
        {
            continue;
        }

        available++;
    }

    ready = available > 0;

    b = ngx_create_temp_buf(r->pool, 256);
    if (b == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    b->last = ngx_sprintf(b->pos,
                          "{\"status\":\"%s\",\"ready\":%s,"
                          "\"providers\":{\"total\":%ui,\"available\":%ui}}\n",
                          ready ? "ok" : "unavailable",
                          ready ? "true" : "false",
                          total, available);

    b->last_buf = 1;
    b->last_in_chain = 1;

    return ngx_ai_send_buf(r, ready ? NGX_HTTP_OK
                                    : NGX_HTTP_SERVICE_UNAVAILABLE,
                           &ngx_ai_json_type, b);
}


/*
 * 判断 suffix 是否是允许的 POST 模型端点。
 */
static ngx_int_t
ngx_ai_is_post_endpoint(ngx_str_t *suffix)
{
    ngx_str_t  *e;  /* 端点数组当前项 */

    for (e = ngx_ai_post_endpoints; e->len; e++) {
        if (suffix->len == e->len
            && ngx_strncmp(suffix->data, e->data, e->len) == 0)
        {
            return 1;
        }
    }

    return 0;
}


/*
 * 把 r->request_body->bufs 拼成一个连续 buffer。
 *
 * 返回：
 *   NGX_OK       成功（body 可能为空）
 *   NGX_DECLINED 超过 max
 *   NGX_ERROR    读失败
 */
static ngx_int_t
ngx_ai_read_body(ngx_http_request_t *r, ngx_str_t *body, size_t max)
{
    ngx_chain_t  *cl;    /* 请求体链 */
    ngx_buf_t    *b;     /* 当前 buf */
    ngx_file_t   *file;  /* temp file 的 ngx_file_t */
    u_char       *p;     /* 输出写指针 */
    off_t         total; /* 总体长度 */
    off_t         chunk; /* 当前 buf 长度 */
    ssize_t       n;     /* ngx_read_file 返回长度 */

    body->data = NULL;
    body->len = 0;

    if (r->request_body == NULL || r->request_body->bufs == NULL) {
        return NGX_OK;
    }

    /* 第一遍：计算长度并检查上限 */
    total = 0;

    for (cl = r->request_body->bufs; cl; cl = cl->next) {
        b = cl->buf;

        if (b->in_file) {
            chunk = b->file_last - b->file_pos;

        } else {
            chunk = b->last - b->pos;
        }

        total += chunk;

        if (total > (off_t) max) {
            return NGX_DECLINED;
        }
    }

    if (total == 0) {
        return NGX_OK;
    }

    p = ngx_pnalloc(r->pool, (size_t) total);
    if (p == NULL) {
        return NGX_ERROR;
    }

    body->data = p;
    body->len = (size_t) total;

    /* 第二遍：复制内存 buf，或从 temp file 读 */
    for (cl = r->request_body->bufs; cl; cl = cl->next) {
        b = cl->buf;

        if (b->in_file) {
            chunk = b->file_last - b->file_pos;

            file = b->file;

            if (file == NULL) {
                if (r->request_body->temp_file == NULL) {
                    return NGX_ERROR;
                }

                file = &r->request_body->temp_file->file;
            }

            n = ngx_read_file(file, p, (size_t) chunk, b->file_pos);

            if (n == NGX_ERROR || n != chunk) {
                return NGX_ERROR;
            }

            p += chunk;

        } else {
            chunk = b->last - b->pos;

            ngx_memcpy(p, b->pos, (size_t) chunk);
            p += chunk;
        }
    }

    return NGX_OK;
}


/*
 * 在 alias 的候选里按 weight 做无状态加权随机。
 *
 * 候选 = 静态路由（alias=real）+ 开启发现的 provider 的共享快照。
 * 发现的模型 alias=real，所以 real 直接指向请求里的 model。
 *
 * 权重是配置期静态值，所有 worker 相同；每次请求独立抽样，全局无偏，
 * 不需要共享 current_weight，也不引入热路径锁。
 *
 * *found = 1 表示 alias 存在；*permitted = 1 表示存在客户端可用的候选。
 * 返回 NULL 且 found=1、permitted=1 说明候选都被摘除（503）；
 * found=1、permitted=0 说明客户端无权使用（403）；found=0 是 404。
 */
static ngx_ai_provider_t *
ngx_ai_select_route(ngx_ai_aggregator_loc_conf_t *alcf, ngx_str_t *model,
    ngx_ai_client_t *client, ngx_str_t *real, ngx_uint_t *found,
    ngx_uint_t *permitted, ngx_msec_t *retry_after)
{
    ngx_ai_route_t     *routes;     /* 静态路由数组 */
    ngx_ai_provider_t **providers;  /* 引用的 provider 数组 */
    ngx_ai_provider_t  *p;          /* 当前 provider */
    ngx_int_t           total;      /* 可用候选权重总和 */
    ngx_int_t           rnd;        /* 本轮随机点 */
    ngx_uint_t          i;          /* 遍历下标 */

    *found = 0;
    *permitted = 0;
    *retry_after = 0;
    total = 0;

    /* 第一遍：静态候选 */
    if (alcf->routes) {
        routes = alcf->routes->elts;

        for (i = 0; i < alcf->routes->nelts; i++) {
            if (routes[i].alias.len != model->len
                || ngx_strncmp(routes[i].alias.data, model->data, model->len)
                   != 0)
            {
                continue;
            }

            *found = 1;

            if (!ngx_ai_client_allows_provider(client, routes[i].provider)) {
                continue;
            }

            *permitted = 1;

            if (!ngx_ai_provider_available(routes[i].provider)) {
                ngx_ai_retry_track(routes[i].provider, retry_after);
                continue;
            }

            total += routes[i].weight;
        }
    }

    /* 第一遍：发现候选（同一 provider 已有静态路由时跳过） */
    if (alcf->resolved) {
        providers = alcf->resolved->elts;

        for (i = 0; i < alcf->resolved->nelts; i++) {
            p = providers[i];

            if (!p->discovery   // 没开自动发现
                || ngx_ai_static_has_provider(alcf, p, model)// 该 provider 已对这个 alias 有静态声明
                || !ngx_ai_discovered_has(p, model))// 共享快照里没有这个模型
            {
                continue;
            }

            *found = 1;

            if (!ngx_ai_client_allows_provider(client, p)) {
                continue;
            }

            *permitted = 1;

            if (!ngx_ai_provider_available(p)) {// 被摘除
                ngx_ai_retry_track(p, retry_after);
                continue;
            }

            total += p->weight;
        }
    }

    if (total <= 0) {
        return NULL;
    }

    /* 第二遍：静态候选按权重区间落点 */
    rnd = ngx_random() % total;

    if (alcf->routes) {
        routes = alcf->routes->elts;

        for (i = 0; i < alcf->routes->nelts; i++) {
            if (routes[i].alias.len != model->len
                || ngx_strncmp(routes[i].alias.data, model->data, model->len)
                   != 0
                || !ngx_ai_client_allows_provider(client, routes[i].provider)
                || !ngx_ai_provider_available(routes[i].provider))
            {
                continue;
            }

            if (rnd < routes[i].weight) {
                *real = routes[i].real;
                return routes[i].provider;
            }

            rnd -= routes[i].weight;
        }
    }

    /* 第二遍：发现候选 */
    if (alcf->resolved) {
        providers = alcf->resolved->elts;

        for (i = 0; i < alcf->resolved->nelts; i++) {
            p = providers[i];

            if (!p->discovery
                || !ngx_ai_client_allows_provider(client, p)
                || !ngx_ai_provider_available(p)
                || ngx_ai_static_has_provider(alcf, p, model)
                || !ngx_ai_discovered_has(p, model))
            {
                continue;
            }

            if (rnd < p->weight) {
                *real = *model;
                return p;
            }

            rnd -= p->weight;
        }
    }

    return NULL;
}


/*
 * 判断 provider 是否已经为该 alias 提供了静态候选。
 * 用于避免同一 provider 的静态声明和发现结果被重复加权。
 */
static ngx_int_t
ngx_ai_static_has_provider(ngx_ai_aggregator_loc_conf_t *alcf,
    ngx_ai_provider_t *p, ngx_str_t *model)
{
    ngx_ai_route_t  *routes;  /* 静态路由数组 */
    ngx_uint_t       i;       /* 遍历下标 */

    if (alcf->routes == NULL) {
        return 0;
    }

    routes = alcf->routes->elts;

    for (i = 0; i < alcf->routes->nelts; i++) {
        if (routes[i].provider == p
            && routes[i].alias.len == model->len
            && ngx_strncmp(routes[i].alias.data, model->data, model->len)
               == 0)
        {
            return 1;
        }
    }

    return 0;
}


/*
 * 在 provider 的共享发现快照里查 model。
 *
 * 快照用 seqlock 写入：seq 为奇数时表示写入中，读到的前后 seq 不一致
 * 就重试；最多重试 3 次，失败按未命中处理，绝不阻塞请求。
 */
static ngx_int_t
ngx_ai_discovered_has(ngx_ai_provider_t *p, ngx_str_t *model)
{
    ngx_ai_models_slot_t  *slot;   /* provider 的快照 slot */
    ngx_atomic_t           seq1, seq2; /* 读写前后的 seqlock */
    u_char                *data;   /* 名字池 */
    size_t                 off;    /* 名字池偏移 */
    size_t                 data_len; /* 名字池长度 */
    ngx_uint_t             count;  /* 模型数量 */
    ngx_uint_t             name_len; /* 当前名字长度 */
    ngx_uint_t             i;      /* 模型下标 */
    ngx_uint_t             attempt;/* 重试次数 */
    ngx_uint_t             found;  /* 本次扫描是否命中 */

    slot = p->models_slot;

    if (slot == NULL || slot->last_success == 0) {
        return 0;
    }

    for (attempt = 0; attempt < 3; attempt++) {
        seq1 = slot->seq;

        if (seq1 & 1) {
            continue;
        }

        ngx_memory_barrier();

        data_len = (size_t) slot->data_len;
        count = (ngx_uint_t) slot->count;

        if (data_len > p->models_capacity) {
            continue;
        }

        data = (u_char *) slot + sizeof(ngx_ai_models_slot_t);
        off = 0;
        found = 0;

        //ngx_ai_models_slot_t后面跟着name_len|name|name_len|name...
        for (i = 0; i < count && off + 2 <= data_len; i++) {
            name_len = ((ngx_uint_t) data[off] << 8) | data[off + 1];
            off += 2;

            if (name_len > data_len - off) {
                break;
            }

            if (name_len == model->len
                && ngx_strncmp(data + off, model->data, model->len) == 0)
            {
                found = 1;
                break;
            }

            off += name_len;
        }

        ngx_memory_barrier();
        seq2 = slot->seq;

        if (seq1 == seq2) {
            return found;
        }
    }

    return 0;
}


/*
 * 收集可见的发现模型名到 names。
 *
 * 只取 discovery 与 auto_expose 都打开的 provider；快照读取由
 * ngx_ai_discovery_names 完成（seqlock，拿不到稳定快照就跳过）。
 * 名字指向 r->pool 里的拷贝。
 */
static ngx_int_t
ngx_ai_discovered_collect(ngx_http_request_t *r,
    ngx_ai_aggregator_loc_conf_t *alcf, ngx_array_t *names,
    ngx_ai_client_t *client)
{
    ngx_ai_provider_t  **providers; /* 引用的 provider 数组 */
    ngx_ai_provider_t   *p;         /* 当前 provider */
    ngx_uint_t           i;         /* 遍历下标 */

    if (alcf->resolved == NULL) {
        return NGX_OK;
    }

    providers = alcf->resolved->elts;

    for (i = 0; i < alcf->resolved->nelts; i++) {
        p = providers[i];

        if (!p->discovery || !p->auto_expose
            || !ngx_ai_client_allows_provider(client, p))
        {
            continue;
        }

        if (ngx_ai_discovery_names(r->pool, p, names) != NGX_OK) {
            return NGX_ERROR;
        }
    }

    return NGX_OK;
}


/*
 * 判断 name 是否等于某个静态 alias。
 */
static ngx_int_t
ngx_ai_static_alias_has(ngx_ai_route_t *routes, ngx_uint_t n, ngx_str_t *name,
    ngx_ai_client_t *client)
{
    ngx_uint_t  i;  /* 路由下标 */

    for (i = 0; i < n; i++) {
        if (routes[i].alias.len == name->len
            && ngx_strncmp(routes[i].alias.data, name->data, name->len) == 0
            && ngx_ai_client_allows_model(client, &routes[i].alias)
            && ngx_ai_client_allows_provider(client, routes[i].provider))
        {
            return 1;
        }
    }

    return 0;
}


/*
 * 判断 name 是否已在前 n 个发现名里出现过。
 */
static ngx_int_t
ngx_ai_name_seen(ngx_str_t *names, ngx_uint_t n, ngx_str_t *name)
{
    ngx_uint_t  i;  /* 前序下标 */

    for (i = 0; i < n; i++) {
        if (names[i].len == name->len
            && ngx_strncmp(names[i].data, name->data, name->len) == 0)
        {
            return 1;
        }
    }

    return 0;
}


/*
 * 判断 routes[i] 的 alias 是否在前面出现过且对客户端可见。
 * /v1/models 用它在多候选路由表里去重。
 */
static ngx_int_t
ngx_ai_alias_seen(ngx_ai_route_t *routes, ngx_uint_t i,
    ngx_ai_client_t *client)
{
    ngx_uint_t  j;  /* 前序路由下标 */

    for (j = 0; j < i; j++) {
        if (routes[j].alias.len == routes[i].alias.len
            && ngx_strncmp(routes[j].alias.data, routes[i].alias.data,
                           routes[i].alias.len) == 0
            && ngx_ai_client_allows_model(client, &routes[j].alias)
            && ngx_ai_client_allows_provider(client, routes[j].provider))
        {
            return 1;
        }
    }

    return 0;
}


/*
 * 判断 JSON key 是否等于字面量。
 */
static ngx_int_t
ngx_ai_json_key_is(ngx_str_t *key, const char *s)
{
    size_t  len;  /* 字面量长度 */

    len = ngx_strlen(s);

    return key->len == len && ngx_strncmp(key->data, s, len) == 0;
}


/*
 * 扫描回调：定位顶层对象区间和 stream_options.include_usage。
 */
static ngx_int_t
ngx_ai_stream_opts_handler(void *ctx, ngx_ai_json_value_t *v)
{
    ngx_ai_stream_opts_t  *o;  /* 定位结果 */

    o = ctx;

    if (v->type == NGX_AI_JSON_OBJECT && v->depth == 0) {
        o->obj_seen = 1;
        o->obj_open = v->raw_start;
        return NGX_OK;
    }

    if (v->type == NGX_AI_JSON_OBJECT_END && v->depth == 0) {
        o->obj_end = v->raw_end;
        return NGX_OK;
    }

    if (v->depth == 1 && v->key.len != 0) {
        o->obj_has_members = 1;

        if (ngx_ai_json_key_is(&v->key, "stream_options")) {
            o->so_seen = 1;
            o->so_type = v->type;
            o->so_start = v->raw_start;

            if (v->type == NGX_AI_JSON_OBJECT) {
                o->so_open = 1;
                o->in_so = 1;

            } else if (v->type == NGX_AI_JSON_ARRAY) {
                o->so_open = 1;

            } else {
                o->so_end = v->raw_end;
            }
        }

        return NGX_OK;
    }

    if (o->in_so && v->depth == 2 && v->key.len != 0) {
        o->so_has_members = 1;

        if (ngx_ai_json_key_is(&v->key, "include_usage")) {
            o->iu_seen = 1;
            o->iu_type = v->type;
            o->iu_start = v->raw_start;
            o->iu_end = v->raw_end;
        }

        return NGX_OK;
    }

    if ((v->type == NGX_AI_JSON_OBJECT_END
         || v->type == NGX_AI_JSON_ARRAY_END)
        && v->depth == 1 && o->so_open)
    {
        o->so_end = v->raw_end;
        o->so_open = 0;
        o->in_so = 0;
    }

    return NGX_OK;
}


/* 请求体的一条编辑：把 [pos, pos+old_len) 换成 data。 */
typedef struct {
    size_t        pos;
    size_t        old_len;
    const u_char *data;
    size_t        len;
} ngx_ai_body_edit_t;


/*
 * 重建上游请求体：
 *   - replace_model 时把 model 值替换成 real；
 *   - inject_usage 时确保顶层有 stream_options.include_usage = true
 *     （不存在则插入，已存在则合并/覆盖，已为 true 则不动）。
 * 没有编辑时保持 request_body->bufs 原样。
 */
static ngx_int_t
ngx_ai_rewrite_body(ngx_http_request_t *r, ngx_str_t *body,
    ngx_ai_json_req_t *req, ngx_str_t *real, ngx_uint_t replace_model,
    ngx_ai_stream_opts_t *opts, ngx_uint_t inject_usage)
{
    static const char  so_full[] =
        "\"stream_options\":{\"include_usage\":true}";
    static const char  so_full_comma[] =
        ",\"stream_options\":{\"include_usage\":true}";
    static const char  so_field[] = "\"include_usage\":true";
    static const char  so_field_comma[] = "\"include_usage\":true,";
    static const char  so_whole[] = "{\"include_usage\":true}";
    static const char  true_lit[] = "true";

    ngx_ai_body_edit_t  edits[2]; /* 最多：model + stream_options */
    ngx_ai_body_edit_t  tmp;      /* 交换用 */
    ngx_uint_t          n;        /* 编辑条数 */
    ngx_uint_t          i;        /* 循环下标 */
    size_t              new_len;  /* 新 body 长度 */
    size_t              off;      /* 已拷贝到的原偏移 */
    size_t              chunk;    /* 本次拷贝长度 */
    ngx_buf_t          *b;        /* 新 body buffer */
    ngx_chain_t        *cl;       /* 新 body chain */

    n = 0;

    if (replace_model) {
        edits[n].pos = req->model_start;
        edits[n].old_len = req->model_end - req->model_start;
        edits[n].data = real->data;
        edits[n].len = real->len;
        n++;
    }

    if (inject_usage && opts != NULL && opts->obj_seen) {
        if (!opts->so_seen) {
            /* 没有 stream_options：插到顶层对象 '}' 前 */
            edits[n].pos = opts->obj_end - 1;
            edits[n].old_len = 0;
            edits[n].data = (u_char *) (opts->obj_has_members
                                        ? so_full_comma : so_full);
            edits[n].len = (opts->obj_has_members
                            ? sizeof(so_full_comma) : sizeof(so_full)) - 1;
            n++;

        } else if (opts->so_type == NGX_AI_JSON_OBJECT) {
            if (opts->iu_seen && opts->iu_type == NGX_AI_JSON_TRUE) {
                /* 已经显式打开，不用改 */

            } else if (opts->iu_seen) {
                /* 已存在但为 false/其他值：覆盖成 true */
                edits[n].pos = opts->iu_start;
                edits[n].old_len = opts->iu_end - opts->iu_start;
                edits[n].data = (u_char *) true_lit;
                edits[n].len = sizeof(true_lit) - 1;
                n++;

            } else {
                /* 合并：插到 stream_options 对象的 '{' 后 */
                edits[n].pos = opts->so_start + 1;
                edits[n].old_len = 0;
                edits[n].data = (u_char *) (opts->so_has_members
                                            ? so_field_comma : so_field);
                edits[n].len = (opts->so_has_members
                                ? sizeof(so_field_comma)
                                : sizeof(so_field)) - 1;
                n++;
            }

        } else {
            /* stream_options 不是对象：整体替换成规范对象 */
            edits[n].pos = opts->so_start;
            edits[n].old_len = opts->so_end - opts->so_start;
            edits[n].data = (u_char *) so_whole;
            edits[n].len = sizeof(so_whole) - 1;
            n++;
        }
    }

    if (n == 0) {
        return NGX_OK;
    }

    /* 两条编辑按位置排序（互不重叠） */
    if (n == 2 && edits[1].pos < edits[0].pos) {
        tmp = edits[0];
        edits[0] = edits[1];
        edits[1] = tmp;
    }

    new_len = body->len;

    for (i = 0; i < n; i++) {
        new_len -= edits[i].old_len;
        new_len += edits[i].len;
    }

    b = ngx_create_temp_buf(r->pool, new_len);
    if (b == NULL) {
        return NGX_ERROR;
    }

    off = 0;

    for (i = 0; i < n; i++) {
        chunk = edits[i].pos - off;
        b->last = ngx_cpymem(b->last, body->data + off, chunk);

        b->last = ngx_cpymem(b->last, edits[i].data, edits[i].len);

        off = edits[i].pos + edits[i].old_len;
    }

    b->last = ngx_cpymem(b->last, body->data + off, body->len - off);

    b->last_buf = 1;
    b->last_in_chain = 1;

    cl = ngx_alloc_chain_link(r->pool);
    if (cl == NULL) {
        return NGX_ERROR;
    }

    cl->buf = b;
    cl->next = NULL;

    /* core 在 init_request 里会从 r->request_body->bufs 取 request_bufs */
    r->request_body->bufs = cl;

    return NGX_OK;
}


/*
 * 发送固定内容响应。
 *
 * 这里直接构造响应头和内存 buffer，不经过 upstream；适用于内建端点和
 * 模块自己生成的错误。返回内容下发的结果。
 */
static ngx_int_t
ngx_ai_send(ngx_http_request_t *r, ngx_uint_t status, ngx_str_t *content_type,
    const char *body, size_t len)
{
    ngx_buf_t  *b;  /* 响应体 buffer */

    b = ngx_create_temp_buf(r->pool, len);
    if (b == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    b->last = ngx_cpymem(b->last, body, len);
    b->last_buf = (r == r->main);
    b->last_in_chain = 1;

    return ngx_ai_send_buf(r, status, content_type, b);
}


/*
 * 发送已经构造好的 buffer 给客户端。
 *
 * 与 ngx_ai_send 共用头部逻辑，但不再复制 body；调用方负责填好
 * b->pos/b->last 以及 last_buf/last_in_chain。
 */
static ngx_int_t
ngx_ai_send_buf(ngx_http_request_t *r, ngx_uint_t status,
    ngx_str_t *content_type, ngx_buf_t *b)
{
    ngx_chain_t                   out; /* 单节点输出链 */
    ngx_int_t                     rc;  /* ngx_http_send_header 的返回值 */
    ngx_ai_aggregator_ctx_t      *ctx; /* 请求上下文：取 provider/stream */

    /* 模块直接生成的响应在这里计数；代理请求在上游 finalize 计数 */
    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);

    if (ctx != NULL) {
        ctx->status_code = status;  /* $ai_status：最终返回给客户端的状态码 */
    }

    ngx_ai_metrics_request(ctx ? ctx->provider : NULL, status,
                           ctx ? ctx->streaming : 0);

    r->headers_out.status = status;

    r->headers_out.content_type = *content_type;
    r->headers_out.content_type_len = content_type->len;
    r->headers_out.content_type_lowcase = NULL;

    r->headers_out.content_length_n = b ? (off_t) (b->last - b->pos) : 0;

    rc = ngx_http_send_header(r);

    /* HEAD 请求、无 body 或发送头失败时不再走 output_filter */
    if (rc == NGX_ERROR || rc > NGX_OK || r->header_only || b == NULL) {
        return rc;
    }

    out.buf = b;
    out.next = NULL;

    return ngx_http_output_filter(r, &out);
}


/*
 * 发送并 finalize。
 * 用于 body 异步回调里已经无法把 rc 返回给 content phase 的场景。
 */
static void
ngx_ai_finish(ngx_http_request_t *r, ngx_uint_t status, const char *body,
    size_t len)
{
    ngx_int_t  rc;  /* send 的返回值 */

    rc = ngx_ai_send(r, status, &ngx_ai_json_type, body, len);
    ngx_http_finalize_request(r, rc);
}


/*
 * 比较 uri 与 C 字符串 s 是否完全相等。
 * 返回非 0 表示相等，0 表示不相等。
 */
static ngx_int_t
ngx_ai_uri_eq(ngx_str_t *uri, const char *s)
{
    size_t  len;  /* 字面量的长度，避免每次调用 strlen */

    len = ngx_strlen(s);

    return (uri->len == len
            && ngx_strncmp(uri->data, s, len) == 0);
}


/*
 * 判断 uri 是否以 prefix 开头。
 * 返回非 0 表示匹配，0 表示不匹配。
 */
static ngx_int_t
ngx_ai_uri_starts(ngx_str_t *uri, ngx_str_t *prefix)
{
    return (uri->len >= prefix->len
            && ngx_strncmp(uri->data, prefix->data, prefix->len) == 0);
}


/*
 * 客户端鉴权：从 Authorization: Bearer 取 key，在 clients 表里查找。
 *
 * 找到后继续扫描完整个表，避免用匹配位置泄露 key 信息。
 * 未带合法头或没有匹配项时返回 NULL。
 */
static ngx_ai_client_t *
ngx_ai_client_auth(ngx_http_request_t *r, ngx_ai_aggregator_main_conf_t *amcf)
{
    ngx_ai_client_t  *clients;  /* 客户端数组 */
    ngx_ai_client_t  *found;    /* 命中的客户端 */
    ngx_str_t         token;    /* 请求里的 key */
    ngx_uint_t        i;        /* 遍历下标 */

    if (ngx_ai_client_token(r, &token) != NGX_OK) {
        return NULL;
    }

    clients = amcf->clients->elts;
    found = NULL;

    for (i = 0; i < amcf->clients->nelts; i++) {
        if (ngx_ai_key_eq(&clients[i].key, &token) && found == NULL) {
            found = &clients[i];
        }
    }

    return found;
}


/*
 * 取 Authorization 头里的 Bearer token 的token部分
 * 没有头或不是 Bearer 方案时返回 NGX_DECLINED。
 */
static ngx_int_t
ngx_ai_client_token(ngx_http_request_t *r, ngx_str_t *token)
{
    static const char  bearer[] = "Bearer ";  /* sizeof - 1 = 7 */

    ngx_table_elt_t  *h;  /* Authorization 头 */

    h = r->headers_in.authorization;

    if (h == NULL || h->value.len <= sizeof(bearer) - 1) {
        return NGX_DECLINED;
    }

    if (ngx_strncasecmp(h->value.data, (u_char *) bearer,
                        sizeof(bearer) - 1) != 0)
    {
        return NGX_DECLINED;
    }

    token->data = h->value.data + sizeof(bearer) - 1;
    token->len = h->value.len - (sizeof(bearer) - 1);

    return NGX_OK;
}


/*
 * 长度无关的 key 比较，避免计时侧信道。
 */
static ngx_int_t
ngx_ai_key_eq(ngx_str_t *a, ngx_str_t *b)
{
    size_t  i;     /* 字节下标 */
    u_char  diff;  /* 长度相同时的逐字节差异 */

    if (a->len != b->len) {
        return 0;
    }

    diff = 0;

    for (i = 0; i < a->len; i++) {
        diff |= a->data[i] ^ b->data[i];
    }

    return diff == 0;
}


/*
 * 客户端是否允许使用该 provider。client 为 NULL 或没有 allow_upstreams
 * 时不做限制。
 */
static ngx_int_t
ngx_ai_client_allows_provider(ngx_ai_client_t *c, ngx_ai_provider_t *p)
{
    ngx_str_t  *names;  /* allow_upstreams 数组 */
    ngx_uint_t  i;      /* 遍历下标 */

    if (c == NULL || c->allow_upstreams == NULL) {
        return 1;
    }

    names = c->allow_upstreams->elts;

    for (i = 0; i < c->allow_upstreams->nelts; i++) {
        if (names[i].len == p->name.len
            && ngx_strncmp(names[i].data, p->name.data, p->name.len) == 0)
        {
            return 1;
        }
    }

    return 0;
}


/*
 * 客户端是否允许请求该模型名。client 为 NULL 或没有 allow_models
 * 时不做限制。
 */
static ngx_int_t
ngx_ai_client_allows_model(ngx_ai_client_t *c, ngx_str_t *model)
{
    ngx_str_t  *names;  /* allow_models 数组 */
    ngx_uint_t  i;      /* 遍历下标 */

    if (c == NULL || c->allow_models == NULL) {
        return 1;
    }

    names = c->allow_models->elts;

    for (i = 0; i < c->allow_models->nelts; i++) {
        if (names[i].len == model->len
            && ngx_strncmp(names[i].data, model->data, model->len) == 0)
        {
            return 1;
        }
    }

    return 0;
}


/*
 * 401 响应，带 WWW-Authenticate: Bearer(告知客户端需要使用 Bearer Token来重新发起认证)
 */
static ngx_int_t
ngx_ai_unauthorized(ngx_http_request_t *r)
{
    ngx_table_elt_t  *h;  /* WWW-Authenticate 头 */

    h = ngx_list_push(&r->headers_out.headers);
    if (h == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    h->hash = 1;
    ngx_str_set(&h->key, "WWW-Authenticate");
    ngx_str_set(&h->value, "Bearer");
    h->lowcase_key = (u_char *) "www-authenticate";
    h->next = NULL;

    return ngx_ai_send(r, NGX_HTTP_UNAUTHORIZED, &ngx_ai_json_type,
                       ngx_ai_unauthorized_body,
                       sizeof(ngx_ai_unauthorized_body) - 1);
}


/*
 * 405 响应，带 Allow 头；allow 是逗号分隔的方法列表。
 */
static ngx_int_t
ngx_ai_method_not_allowed(ngx_http_request_t *r, const char *allow)
{
    ngx_table_elt_t  *h;  /* Allow 头 */

    h = ngx_list_push(&r->headers_out.headers);
    if (h == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    h->hash = 1;
    ngx_str_set(&h->key, "Allow");
    h->value.data = (u_char *) allow;
    h->value.len = ngx_strlen(allow);
    h->lowcase_key = (u_char *) "allow";
    h->next = NULL;

    return ngx_ai_send(r, NGX_HTTP_NOT_ALLOWED, &ngx_ai_json_type,
                       ngx_ai_method_body, sizeof(ngx_ai_method_body) - 1);
}


/*
 * 记录候选 provider 的最短剩余摘除时长（ms），用于 503 的 Retry-After。
 */
static void
ngx_ai_retry_track(ngx_ai_provider_t *p, ngx_msec_t *best)
{
    ngx_msec_t  now;        /* 当前单调时间 */
    ngx_msec_t  until;      /* 摘除截止时间 */
    ngx_msec_t  remaining;  /* 剩余时长 */

    if (p->eject == NULL) {
        return;
    }

    now = ngx_current_msec;
    until = (ngx_msec_t) p->eject->until;

    if (until <= now) {
        return;
    }

    remaining = until - now;

    if (*best == 0 || remaining < *best) {
        *best = remaining;
    }
}


/*
 * 全部候选被摘除时的 503 JSON。
 * retry_ms > 0 时带 Retry-After（秒，向上取整，至少 1）。
 */
static void
ngx_ai_finish_unavailable(ngx_http_request_t *r, ngx_msec_t retry_ms)
{
    ngx_table_elt_t  *h;    /* Retry-After 头 */
    ngx_uint_t        sec;  /* 秒数 */
    u_char           *p;    /* 数值缓冲区 */

    if (retry_ms > 0) {
        sec = (ngx_uint_t) ((retry_ms + 999) / 1000);

        if (sec == 0) {
            sec = 1;
        }

        p = ngx_pnalloc(r->pool, NGX_INT_T_LEN);

        if (p != NULL) {
            h = ngx_list_push(&r->headers_out.headers);

            if (h != NULL) {
                h->hash = 1;
                ngx_str_set(&h->key, "Retry-After");
                h->value.data = p;
                h->value.len = ngx_sprintf(p, "%ui", sec) - p;
                h->lowcase_key = (u_char *) "retry-after";
                h->next = NULL;
            }
        }
    }

    ngx_ai_finish(r, NGX_HTTP_SERVICE_UNAVAILABLE, ngx_ai_unavailable_body,
                  sizeof(ngx_ai_unavailable_body) - 1);
}
