/*
 * 指标子系统：每 worker 私有计数器 + /metrics 文本渲染。
 *
 * 计数在请求路径上原子累加；/metrics 只读本 worker 的计数器，不做聚合。
 * 计数类指标带 worker 标签，由 Prometheus 侧 sum 聚合；发现相关的 gauge
 * 直接读共享快照，不带 worker 标签。
 */


#include "ngx_ai_aggregator.h"

#include <ngx_process_cycle.h>


/* HTTP 状态码上限；更大的值不会出现，防御性截断到最后一档。 */
#define NGX_AI_METRIC_CODES   600

/* histogram 桶数量；与 ngx_ai_hist_labels 一一对应。 */
#define NGX_AI_HIST_BUCKETS   11


/* histogram 上界（毫秒）。 */
static const ngx_msec_t  ngx_ai_hist_bounds[NGX_AI_HIST_BUCKETS] = {
    5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000
};

/* le 标签（秒）。 */
static const char *ngx_ai_hist_labels[NGX_AI_HIST_BUCKETS] = {
    "0.005", "0.01", "0.025", "0.05", "0.1", "0.25",
    "0.5", "1", "2.5", "5", "10"
};


/* 单个 provider 的计数；额外留一个 slot 给"无 provider"的请求。 */
typedef struct {
    ngx_atomic_t  requests[2][NGX_AI_METRIC_CODES]; /* [stream][code],该 provider 产出的响应数 */
    ngx_atomic_t  upstream[NGX_AI_METRIC_CODES];    /* [code],provider实际转发到上游的请求数 */
    ngx_atomic_t  usage[2];                         /* [input/output],上游 usage token 总数 */
    ngx_atomic_t  usage_missing[2];                 /* [stream],成功响应但没拿到 usage 的次数 */
    ngx_atomic_t  hist[NGX_AI_HIST_BUCKETS];        /* 非累积桶计数 */
    ngx_atomic_t  hist_count;                       /* 观测总数 */
    ngx_atomic_t  hist_sum_ms;                      /* 耗时总和（ms） */
} ngx_ai_metric_slot_t;


typedef struct {
    ngx_uint_t            nproviders; /* providers 数量；slot 比它多一个 */
    ngx_ai_metric_slot_t *slots;
} ngx_ai_metrics_t;


/* worker 私有；init_process 里初始化。 */
static ngx_ai_metrics_t  *ngx_ai_metric_state;


static ngx_ai_metric_slot_t *ngx_ai_metric_slot(ngx_ai_provider_t *p);
static void ngx_ai_metric_push(ngx_array_t *out, const char *s);
static void ngx_ai_metric_append(ngx_array_t *out, u_char *scratch, size_t cap,
    const char *fmt, ...);
static void ngx_ai_metric_escape(u_char *dst, ngx_str_t *src, size_t *out_len);


/*
 * 分配本 worker 的计数区。每个 worker（含 reload 后的新 worker）各一份；
 * 分配失败只影响 /metrics，不影响请求处理，所以记 EMERG 后继续。
 */
void
ngx_ai_metrics_init(ngx_cycle_t *cycle)
{
    ngx_ai_aggregator_main_conf_t  *amcf;
    ngx_ai_metrics_t               *state;
    ngx_ai_metric_slot_t           *slots;
    ngx_pool_t                     *pool;
    ngx_uint_t                      n;

    if (ngx_ai_metric_state != NULL) {
        return;
    }

    amcf = ngx_http_cycle_get_module_main_conf(cycle,
                                               ngx_ai_aggregator_module);

    n = (amcf != NULL && amcf->providers != NULL)
        ? amcf->providers->nelts : 0;

    pool = ngx_create_pool(4096, cycle->log);
    if (pool == NULL) {
        return;
    }

    state = ngx_pcalloc(pool, sizeof(ngx_ai_metrics_t));
    slots = ngx_pcalloc(pool, sizeof(ngx_ai_metric_slot_t) * (n + 1));

    if (state == NULL || slots == NULL) {
        ngx_destroy_pool(pool);
        ngx_log_error(NGX_LOG_EMERG, cycle->log, 0,
                      "ai_aggregator: failed to allocate metrics state");
        return;
    }

    state->nproviders = n;
    state->slots = slots;

    ngx_ai_metric_state = state;
}


/*
 * 取 provider 的计数 slot；p == NULL 时取"无 provider"slot。
 * 状态未初始化（非 worker 进程）时返回 NULL，调用方直接丢弃。
 */
static ngx_ai_metric_slot_t *
ngx_ai_metric_slot(ngx_ai_provider_t *p)
{
    ngx_uint_t  idx;  /* slot 下标 */

    if (ngx_ai_metric_state == NULL) {
        return NULL;
    }

    if (p == NULL) {
        idx = ngx_ai_metric_state->nproviders;

    } else {
        idx = p->index;

        if (idx >= ngx_ai_metric_state->nproviders) {
            idx = ngx_ai_metric_state->nproviders;
        }
    }

    return &ngx_ai_metric_state->slots[idx];
}


/* 记录一次交给客户端的响应；provider 为 NULL 表示模块直接生成。 */
void
ngx_ai_metrics_request(ngx_ai_provider_t *p, ngx_uint_t code,
    ngx_uint_t stream)
{
    ngx_ai_metric_slot_t  *slot;

    slot = ngx_ai_metric_slot(p);
    if (slot == NULL) {
        return;
    }

    if (code >= NGX_AI_METRIC_CODES) {
        code = NGX_AI_METRIC_CODES - 1;
    }

    ngx_atomic_fetch_add(&slot->requests[stream ? 1 : 0][code], 1);
}


/* 记录一次实际发往上游的请求。 */
void
ngx_ai_metrics_upstream(ngx_ai_provider_t *p, ngx_uint_t code)
{
    ngx_ai_metric_slot_t  *slot;

    slot = ngx_ai_metric_slot(p);
    if (slot == NULL) {
        return;
    }

    if (code >= NGX_AI_METRIC_CODES) {
        code = NGX_AI_METRIC_CODES - 1;
    }

    ngx_atomic_fetch_add(&slot->upstream[code], 1);
}


/* 记录一次代理请求的耗时（毫秒）。 */
void
ngx_ai_metrics_duration(ngx_ai_provider_t *p, ngx_msec_t ms)
{
    ngx_ai_metric_slot_t  *slot;
    ngx_uint_t             i;  /* 桶下标 */

    slot = ngx_ai_metric_slot(p);
    if (slot == NULL) {
        return;
    }

    for (i = 0; i < NGX_AI_HIST_BUCKETS; i++) {
        if (ms <= ngx_ai_hist_bounds[i]) {
            ngx_atomic_fetch_add(&slot->hist[i], 1);
            break;
        }
    }

    ngx_atomic_fetch_add(&slot->hist_count, 1);
    ngx_atomic_fetch_add(&slot->hist_sum_ms, (ngx_atomic_t) ms);
}


/* 记录一次上游 usage；缺失的 token 字段跳过。 */
void
ngx_ai_metrics_usage(ngx_ai_provider_t *p, ngx_ai_usage_t *u)
{
    ngx_ai_metric_slot_t  *slot;
    ngx_int_t              in;   /* 归一化后的 input tokens */
    ngx_int_t              out;  /* 归一化后的 output tokens */

    slot = ngx_ai_metric_slot(p);
    if (slot == NULL) {
        return;
    }

    if (ngx_ai_usage_input(u, &in) == NGX_OK && in > 0) {
        ngx_atomic_fetch_add(&slot->usage[0], (ngx_atomic_t) in);
    }

    if (ngx_ai_usage_output(u, &out) == NGX_OK && out > 0) {
        ngx_atomic_fetch_add(&slot->usage[1], (ngx_atomic_t) out);
    }
}


/* 记录一次"成功响应但没有 usage"；供计费侧兜底/告警。 */
void
ngx_ai_metrics_usage_missing(ngx_ai_provider_t *p, ngx_uint_t stream)
{
    ngx_ai_metric_slot_t  *slot;

    slot = ngx_ai_metric_slot(p);
    if (slot == NULL) {
        return;
    }

    ngx_atomic_fetch_add(&slot->usage_missing[stream ? 1 : 0], 1);
}


/* 追加一段字面量。 */
static void
ngx_ai_metric_push(ngx_array_t *out, const char *s)
{
    size_t   len;
    u_char  *dst;

    len = ngx_strlen(s);
    dst = ngx_array_push_n(out, len);

    if (dst != NULL) {
        ngx_memcpy(dst, s, len);
    }
}


/* 按 ngx_sprintf 格式追加一行；scratch 由调用方按最大名字长度准备。 */
static void
ngx_ai_metric_append(ngx_array_t *out, u_char *scratch, size_t cap,
    const char *fmt, ...)
{
    u_char   *end;
    u_char   *dst;
    size_t    len;
    va_list   args;

    va_start(args, fmt);
    end = ngx_vslprintf(scratch, scratch + cap, fmt, args);
    va_end(args);

    len = (size_t) (end - scratch);
    dst = ngx_array_push_n(out, len);

    if (dst != NULL) {
        ngx_memcpy(dst, scratch, len);
    }
}


/* 把 provider 名转义成 Prometheus label 值（转义 \ 和 "）。 */
static void
ngx_ai_metric_escape(u_char *dst, ngx_str_t *src, size_t *out_len)
{
    u_char  *p;
    size_t   i;

    p = dst;

    for (i = 0; i < src->len; i++) {
        if (src->data[i] == '"' || src->data[i] == '\\') {
            *p++ = '\\';
        }

        *p++ = src->data[i];
    }

    *out_len = (size_t) (p - dst);
}


/*
 * 渲染 /metrics 文本。返回预拼好的 buffer；调用方负责发送。
 * 只读本 worker 计数与共享快照，不做任何聚合计算。
 */
ngx_buf_t *
ngx_ai_metrics_render(ngx_http_request_t *r)
{
    ngx_ai_aggregator_main_conf_t  *amcf;      /* 取 provider 表 */
    ngx_ai_provider_t             **providers; /* provider 数组 */
    ngx_ai_provider_t              *p;         /* 当前 provider */
    ngx_ai_metrics_t               *state;     /* worker 计数区 */
    ngx_ai_metric_slot_t           *slot;      /* 当前计数 slot */
    ngx_ai_models_slot_t           *mslot;     /* 发现快照 slot */
    ngx_str_t                      *names;     /* 转义后的 label 值 */
    ngx_array_t                    *out;       /* 字节输出缓冲 */
    ngx_buf_t                      *b;         /* 最终响应 buffer */
    u_char                         *esc;       /* 转义名字池 */
    u_char                         *scratch;   /* 单行格式化缓冲 */
    size_t                          esc_len;   /* 名字池长度 */
    size_t                          esc_off;   /* 名字池写偏移 */
    size_t                          max_name;  /* 最长 provider 名 */
    size_t                          name_len;  /* 转义后长度 */
    size_t                          cap;       /* scratch 容量 */
    ngx_uint_t                      n;         /* provider 数 */
    ngx_uint_t                      i, s, code, bkt; /* 遍历下标 */
    uint64_t                        v;         /* 计数快照 */
    uint64_t                        cumulative;/* 累积桶计数 */
    uint64_t                        sum_ms;    /* 耗时总和 */
    ngx_uint_t                      worker;    /* worker 编号 */
    ngx_uint_t                      disc_state;/* 发现派生状态 */
    time_t                          epoch;     /* last_success 的 epoch 秒 */

    state = ngx_ai_metric_state;

    b = ngx_create_temp_buf(r->pool, 1);
    if (b == NULL) {
        return NULL;
    }

    amcf = ngx_http_get_module_main_conf(r, ngx_ai_aggregator_module);

    if (state == NULL || amcf == NULL || amcf->providers == NULL) {
        b->last = b->pos;
        b->last_buf = 1;
        b->last_in_chain = 1;
        return b;
    }

    n = state->nproviders;
    providers = amcf->providers->elts;
    worker = (ngx_uint_t) ngx_worker;

    /* 预备转义后的 provider 名；末位是空 provider（模块直接生成的响应） */
    names = ngx_pcalloc(r->pool, sizeof(ngx_str_t) * (n + 1));
    if (names == NULL) {
        return NULL;
    }

    max_name = 0;
    esc_len = 0;

    for (i = 0; i < n; i++) {
        if (providers[i]->name.len > max_name) {
            max_name = providers[i]->name.len;
        }

        esc_len += providers[i]->name.len * 2;
    }

    esc = ngx_pnalloc(r->pool, esc_len ? esc_len : 1);
    if (esc == NULL) {
        return NULL;
    }

    esc_off = 0;

    for (i = 0; i < n; i++) {
        names[i].data = esc + esc_off;
        ngx_ai_metric_escape(esc + esc_off, &providers[i]->name, &name_len);
        names[i].len = name_len;
        esc_off += name_len;
    }

    cap = max_name * 2 + 256;
    scratch = ngx_pnalloc(r->pool, cap);
    if (scratch == NULL) {
        return NULL;
    }

    out = ngx_array_create(r->pool, 8192, 1);
    if (out == NULL) {
        return NULL;
    }

    //该 provider 产出的响应数，按 HTTP 状态码、是否流式拆分；provider="" 表示模块自己生成的响应（如 404/健康检查）
    /* ai_requests_total{provider,code,stream,worker} */
    ngx_ai_metric_push(out,
        "# HELP ai_requests_total Responses produced by ai_aggregator.\n"
        "# TYPE ai_requests_total counter\n");

    for (i = 0; i <= n; i++) {
        slot = &state->slots[i];

        for (s = 0; s < 2; s++) {
            for (code = 0; code < NGX_AI_METRIC_CODES; code++) {
                v = (uint64_t) slot->requests[s][code];

                if (v == 0) {
                    continue;
                }

                ngx_ai_metric_append(out, scratch, cap,
                    "ai_requests_total{provider=\"%V\",code=\"%ui\","
                    "stream=\"%ui\",worker=\"%ui\"} %uL\n",
                    &names[i], code, s, worker, v);
            }
        }
    }

    //实际转发到上游的请求数，按上游返回码拆分
    /* ai_upstream_requests_total{provider,code,worker} */
    ngx_ai_metric_push(out,
        "# HELP ai_upstream_requests_total Requests forwarded upstream.\n"
        "# TYPE ai_upstream_requests_total counter\n");

    for (i = 0; i < n; i++) {
        slot = &state->slots[i];

        for (code = 0; code < NGX_AI_METRIC_CODES; code++) {
            v = (uint64_t) slot->upstream[code];

            if (v == 0) {
                continue;
            }

            ngx_ai_metric_append(out, scratch, cap,
                "ai_upstream_requests_total{provider=\"%V\",code=\"%ui\","
                "worker=\"%ui\"} %uL\n", &names[i], code, worker, v);
        }
    }

    /* ai_usage_tokens_total{provider,type,worker}：仅 ai_usage_tracking on 且有 usage 时累加 */
    ngx_ai_metric_push(out,
        "# HELP ai_usage_tokens_total Upstream-reported usage tokens.\n"
        "# TYPE ai_usage_tokens_total counter\n");

    for (i = 0; i < n; i++) {
        static const char  *types[2] = { "input", "output" };
        ngx_uint_t          t;  /* input/output 下标 */

        slot = &state->slots[i];

        for (t = 0; t < 2; t++) {
            v = (uint64_t) slot->usage[t];

            if (v == 0) {
                continue;
            }

            ngx_ai_metric_append(out, scratch, cap,
                "ai_usage_tokens_total{provider=\"%V\",type=\"%s\","
                "worker=\"%ui\"} %uL\n", &names[i], types[t], worker, v);
        }
    }

    /* ai_usage_missing_total{provider,stream,worker}：开了 tracking 但成功响应没给 usage */
    ngx_ai_metric_push(out,
        "# HELP ai_usage_missing_total Successful responses without upstream "
        "usage while ai_usage_tracking is on.\n"
        "# TYPE ai_usage_missing_total counter\n");

    for (i = 0; i < n; i++) {
        ngx_uint_t  s;  /* stream 下标 */

        slot = &state->slots[i];

        for (s = 0; s < 2; s++) {
            v = (uint64_t) slot->usage_missing[s];

            if (v == 0) {
                continue;
            }

            ngx_ai_metric_append(out, scratch, cap,
                "ai_usage_missing_total{provider=\"%V\",stream=\"%ui\","
                "worker=\"%ui\"} %uL\n", &names[i], s, worker, v);
        }
    }

    //代理请求耗时直方图，11 个桶（5ms ~ 10s），_sum 以秒带毫秒小数输出
    /* ai_request_duration_seconds 直方图（仅代理请求） */
    ngx_ai_metric_push(out,
        "# HELP ai_request_duration_seconds Upstream request duration.\n"
        "# TYPE ai_request_duration_seconds histogram\n");

    for (i = 0; i < n; i++) {
        slot = &state->slots[i];

        v = (uint64_t) slot->hist_count;

        if (v == 0) {
            continue;
        }

        cumulative = 0;

        for (bkt = 0; bkt < NGX_AI_HIST_BUCKETS; bkt++) {
            cumulative += (uint64_t) slot->hist[bkt];

            ngx_ai_metric_append(out, scratch, cap,
                "ai_request_duration_seconds_bucket{provider=\"%V\","
                "le=\"%s\",worker=\"%ui\"} %uL\n",
                &names[i], ngx_ai_hist_labels[bkt], worker, cumulative);
        }

        ngx_ai_metric_append(out, scratch, cap,
            "ai_request_duration_seconds_bucket{provider=\"%V\",le=\"+Inf\","
            "worker=\"%ui\"} %uL\n", &names[i], worker, v);

        sum_ms = (uint64_t) slot->hist_sum_ms;

        ngx_ai_metric_append(out, scratch, cap,
            "ai_request_duration_seconds_sum{provider=\"%V\",worker=\"%ui\"} "
            "%uL.%03uL\n", &names[i], worker, sum_ms / 1000, sum_ms % 1000);

        ngx_ai_metric_append(out, scratch, cap,
            "ai_request_duration_seconds_count{provider=\"%V\",worker=\"%ui\"} "
            "%uL\n", &names[i], worker, v);
    }

    //provider 当前是否可用
    /* ai_upstream_up{provider}：被动的"不在摘除期" */
    ngx_ai_metric_push(out,
        "# HELP ai_upstream_up 0 if provider is currently ejected.\n"
        "# TYPE ai_upstream_up gauge\n");

    for (i = 0; i < n; i++) {
        ngx_ai_metric_append(out, scratch, cap,
            "ai_upstream_up{provider=\"%V\"} %d\n", &names[i],
            ngx_ai_provider_available(providers[i]) ? 1 : 0);
    }

    //自动发现快照里当前的模型数量
    /* 发现相关 gauge：直接读共享快照 */
    ngx_ai_metric_push(out,
        "# HELP ai_models_discovered Models currently in the discovery snapshot.\n"
        "# TYPE ai_models_discovered gauge\n");

    for (i = 0; i < n; i++) {
        p = providers[i];

        if (!p->discovery || p->models_slot == NULL) {
            continue;
        }

        ngx_ai_metric_append(out, scratch, cap,
            "ai_models_discovered{provider=\"%V\"} %uL\n",
            &names[i], (uint64_t) p->models_slot->count);
    }

    //快照是否超过 stale_ttl 已过期
    ngx_ai_metric_push(out,
        "# HELP ai_models_stale 1 if the snapshot is older than stale_ttl.\n"
        "# TYPE ai_models_stale gauge\n");

    for (i = 0; i < n; i++) {
        p = providers[i];

        if (!p->discovery || p->models_slot == NULL) {
            continue;
        }

        disc_state = ngx_ai_discovery_state(p);

        ngx_ai_metric_append(out, scratch, cap,
            "ai_models_stale{provider=\"%V\"} %d\n", &names[i],
            disc_state == NGX_AI_MODELS_STALE ? 1 : 0);
    }

    //最近一次成功发现的时间
    ngx_ai_metric_push(out,
        "# HELP ai_models_last_success_timestamp_seconds Last successful "
        "discovery time.\n"
        "# TYPE ai_models_last_success_timestamp_seconds gauge\n");

    for (i = 0; i < n; i++) {
        p = providers[i];
        mslot = p->models_slot;

        if (!p->discovery || mslot == NULL || mslot->last_success == 0) {
            continue;
        }

        /* ngx_current_msec 是单调时钟；用当前墙上时间反推 epoch 秒 */
        epoch = ngx_time()
                - (time_t) ((ngx_current_msec
                             - (ngx_msec_t) mslot->last_success) / 1000);

        ngx_ai_metric_append(out, scratch, cap,
            "ai_models_last_success_timestamp_seconds{provider=\"%V\"} %T\n",
            &names[i], epoch);
    }

    /* 拷进最终响应 buffer */
    b = ngx_create_temp_buf(r->pool, out->nelts);
    if (b == NULL) {
        return NULL;
    }

    b->last = ngx_cpymem(b->pos, out->elts, out->nelts);
    b->last_buf = 1;
    b->last_in_chain = 1;

    return b;
}
