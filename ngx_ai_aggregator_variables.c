/*
 * $ai_* 变量（可观测性，见 docs/ai聚合模块设计.md §8.1）。
 *
 * 取值全部来自请求 ctx，get handler 不做解析：
 *   $ai_provider        选中的逻辑上游名
 *   $ai_model           客户端请求的模型别名
 *   $ai_upstream_model  实际转发给上游的模型名
 *   $ai_stream          0/1
 *   $ai_status          最终返回给客户端的状态码
 *   $ai_ttfb            上游首块数据耗时（ms）
 *   $ai_client          通过鉴权的客户端标识（client_id）
 *
 * 非 AI 请求（或字段还没写）返回 not_found，access_log 里显示 "-"。
 * $ai_usage_* 依赖 usage 解析，留给 usage 里程碑。
 */


#include "ngx_ai_aggregator.h"


/* get handler 的 data：区分取哪个字段。 */
typedef enum {
  NGX_AI_VAR_PROVIDER = 0, //选中的逻辑上游名
  NGX_AI_VAR_MODEL, //客户端请求的模型别名
  NGX_AI_VAR_UPSTREAM_MODEL, //实际转发给上游的模型名
  NGX_AI_VAR_STREAM, //是否流式请求
  NGX_AI_VAR_STATUS, //最终返回给客户端的状态码
  NGX_AI_VAR_TTFB, //上游首块数据耗时（ms）
  NGX_AI_VAR_CLIENT, //通过鉴权的客户端标识
  NGX_AI_VAR_USAGE_INPUT, //usage input tokens（prompt/input）
  NGX_AI_VAR_USAGE_OUTPUT, //usage output tokens（completion/output）
  NGX_AI_VAR_USAGE_SOURCE, //usage 来源：upstream|missing
  NGX_AI_VAR_REQUEST_BYTES, //客户端请求体字节数
  NGX_AI_VAR_RESPONSE_BYTES, //上游响应体字节数
} ngx_ai_var_t;


/* 所有 $ai_* 变量的 get handler。 */
static ngx_int_t ngx_ai_variable(ngx_http_request_t *r,
    ngx_http_variable_value_t *v, uintptr_t data);

/* 写一个字符串值；空串按 not_found 处理。 */
static void ngx_ai_var_str(ngx_http_variable_value_t *v, ngx_str_t *s);

/* 写一个无符号整数值；数据从 r->pool 分配。 */
static ngx_int_t ngx_ai_var_num(ngx_http_request_t *r,
    ngx_http_variable_value_t *v, ngx_uint_t n);


/* 变量定义表；以全零项结尾。 */
static ngx_http_variable_t  ngx_ai_variables[] = {

    { ngx_string("ai_provider"), NULL,
      ngx_ai_variable, NGX_AI_VAR_PROVIDER,
      NGX_HTTP_VAR_NOCACHEABLE, 0 },

    { ngx_string("ai_model"), NULL,
      ngx_ai_variable, NGX_AI_VAR_MODEL,
      NGX_HTTP_VAR_NOCACHEABLE, 0 },

    { ngx_string("ai_upstream_model"), NULL,
      ngx_ai_variable, NGX_AI_VAR_UPSTREAM_MODEL,
      NGX_HTTP_VAR_NOCACHEABLE, 0 },

    { ngx_string("ai_stream"), NULL,
      ngx_ai_variable, NGX_AI_VAR_STREAM,
      NGX_HTTP_VAR_NOCACHEABLE, 0 },

    { ngx_string("ai_status"), NULL,
      ngx_ai_variable, NGX_AI_VAR_STATUS,
      NGX_HTTP_VAR_NOCACHEABLE, 0 },

    { ngx_string("ai_ttfb"), NULL,
      ngx_ai_variable, NGX_AI_VAR_TTFB,
      NGX_HTTP_VAR_NOCACHEABLE, 0 },

    { ngx_string("ai_client"), NULL,
      ngx_ai_variable, NGX_AI_VAR_CLIENT,
      NGX_HTTP_VAR_NOCACHEABLE, 0 },

    { ngx_string("ai_usage_input_tokens"), NULL,
      ngx_ai_variable, NGX_AI_VAR_USAGE_INPUT,
      NGX_HTTP_VAR_NOCACHEABLE, 0 },

    { ngx_string("ai_usage_output_tokens"), NULL,
      ngx_ai_variable, NGX_AI_VAR_USAGE_OUTPUT,
      NGX_HTTP_VAR_NOCACHEABLE, 0 },

    { ngx_string("ai_usage_source"), NULL,
      ngx_ai_variable, NGX_AI_VAR_USAGE_SOURCE,
      NGX_HTTP_VAR_NOCACHEABLE, 0 },

    { ngx_string("ai_request_bytes"), NULL,
      ngx_ai_variable, NGX_AI_VAR_REQUEST_BYTES,
      NGX_HTTP_VAR_NOCACHEABLE, 0 },

    { ngx_string("ai_response_bytes"), NULL,
      ngx_ai_variable, NGX_AI_VAR_RESPONSE_BYTES,
      NGX_HTTP_VAR_NOCACHEABLE, 0 },

      ngx_http_null_variable
};


/*
 * preconfiguration：把 $ai_* 变量注册进变量表。
 */
ngx_int_t
ngx_ai_aggregator_add_variables(ngx_conf_t *cf)
{
    ngx_http_variable_t  *var;  /* 注册后的变量表项 */
    ngx_http_variable_t  *v;    /* 定义表中的当前项 */

    for (v = ngx_ai_variables; v->name.len; v++) {
        var = ngx_http_add_variable(cf, &v->name, v->flags);
        if (var == NULL) {
            return NGX_ERROR;
        }

        var->get_handler = v->get_handler;
        var->data = v->data;
    }

    return NGX_OK;
}


/*
 * 变量取值入口。ctx 不存在（非本模块处理的请求）时全部 not_found。
 */
static ngx_int_t
ngx_ai_variable(ngx_http_request_t *r, ngx_http_variable_value_t *v,
    uintptr_t data)
{
    ngx_ai_aggregator_ctx_t  *ctx;  /* 请求上下文 */
    ngx_int_t                 n;    /* usage 归一化数值 */

    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);

    if (ctx == NULL) {
        v->not_found = 1;
        return NGX_OK;
    }

    switch (data) {

    case NGX_AI_VAR_PROVIDER:
        if (ctx->provider == NULL) {
            v->not_found = 1;
            return NGX_OK;
        }

        ngx_ai_var_str(v, &ctx->provider->name);
        return NGX_OK;

    case NGX_AI_VAR_MODEL:
        ngx_ai_var_str(v, &ctx->alias);
        return NGX_OK;

    case NGX_AI_VAR_UPSTREAM_MODEL:
        ngx_ai_var_str(v, &ctx->real);
        return NGX_OK;

    case NGX_AI_VAR_STREAM:
        v->valid = 1;
        v->no_cacheable = 0;
        v->not_found = 0;
        v->len = 1;
        v->data = (u_char *) (ctx->streaming ? "1" : "0");
        return NGX_OK;

    case NGX_AI_VAR_STATUS:
        if (ctx->status_code == 0) {
            v->not_found = 1;
            return NGX_OK;
        }

        return ngx_ai_var_num(r, v, ctx->status_code);

    case NGX_AI_VAR_TTFB:
        if (!ctx->ttfb_set) {
            v->not_found = 1;
            return NGX_OK;
        }

        return ngx_ai_var_num(r, v, (ngx_uint_t) ctx->ttfb);

    case NGX_AI_VAR_CLIENT:
        if (ctx->client == NULL) {
            v->not_found = 1;
            return NGX_OK;
        }

        ngx_ai_var_str(v, &ctx->client->client_id);
        return NGX_OK;

    case NGX_AI_VAR_USAGE_INPUT:
        if (!ctx->usage_set
            || ngx_ai_usage_input(&ctx->usage, &n) != NGX_OK)
        {
            v->not_found = 1;
            return NGX_OK;
        }

        return ngx_ai_var_num(r, v, (ngx_uint_t) n);

    case NGX_AI_VAR_USAGE_OUTPUT:
        if (!ctx->usage_set
            || ngx_ai_usage_output(&ctx->usage, &n) != NGX_OK)
        {
            v->not_found = 1;
            return NGX_OK;
        }

        return ngx_ai_var_num(r, v, (ngx_uint_t) n);

    case NGX_AI_VAR_USAGE_SOURCE:
        if (!ctx->usage_tracking || ctx->provider == NULL) {
            v->not_found = 1;
            return NGX_OK;
        }

        v->valid = 1;
        v->no_cacheable = 0;
        v->not_found = 0;

        if (ctx->usage_set) {
            v->data = (u_char *) "upstream";
            v->len = sizeof("upstream") - 1;

        } else {
            v->data = (u_char *) "missing";
            v->len = sizeof("missing") - 1;
        }

        return NGX_OK;

    case NGX_AI_VAR_REQUEST_BYTES:
        return ngx_ai_var_num(r, v, (ngx_uint_t) ctx->request_bytes);

    case NGX_AI_VAR_RESPONSE_BYTES:
        return ngx_ai_var_num(r, v, (ngx_uint_t) ctx->response_bytes);
    }

    return NGX_ERROR;
}


/*
 * 写字符串值。len 为 0 视为“还没写”，返回 not_found。
 */
static void
ngx_ai_var_str(ngx_http_variable_value_t *v, ngx_str_t *s)
{
    if (s->len == 0) {
        v->not_found = 1;
        return;
    }

    v->valid = 1;
    v->no_cacheable = 0;
    v->not_found = 0;
    v->len = s->len;
    v->data = s->data;
}


/*
 * 写无符号整数；%ui 最多 NGX_INT_T_LEN 字节。
 */
static ngx_int_t
ngx_ai_var_num(ngx_http_request_t *r, ngx_http_variable_value_t *v,
    ngx_uint_t n)
{
    u_char  *p;  /* 格式化写指针 */

    p = ngx_pnalloc(r->pool, NGX_INT_T_LEN);
    if (p == NULL) {
        return NGX_ERROR;
    }

    v->data = p;
    v->len = ngx_sprintf(p, "%ui", n) - p;
    v->valid = 1;
    v->no_cacheable = 0;
    v->not_found = 0;

    return NGX_OK;
}
