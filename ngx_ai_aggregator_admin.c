/*
 * /admin 只读管理端点（v1）。
 *
 *   GET /admin/upstreams  provider 列表、地址、格式、模型数、摘除状态
 *   GET /admin/models     每个 provider 的静态/发现模型、最近成功时间
 *   GET /admin/status     版本、worker 数、共享区使用量、配置加载时间
 *
 * 响应只包含配置与运行状态，绝不输出 key。写操作留给 v3。
 */


#include "ngx_ai_aggregator.h"


/*
 * 每个 provider 项除名字/模型名之外的固定开销上限（字面量 + 数字字段）。
 * 数字用 NGX_INT_T_LEN 预留，宁可多分配也不越界。
 */
#define NGX_AI_ADMIN_UP_OVERHEAD       320
#define NGX_AI_ADMIN_MODEL_OVERHEAD    192
#define NGX_AI_ADMIN_STATUS_OVERHEAD   512

/* 每个模型名在 JSON 数组里的额外字节："..." 加逗号。 */
#define NGX_AI_ADMIN_NAME_EXTRA        3


/* 比较 suffix 是否等于字面量。 */
static ngx_int_t ngx_ai_admin_eq(ngx_str_t *s, const char *lit);

/* 发现状态枚举 → 字符串。 */
static const char *ngx_ai_admin_state_name(ngx_uint_t state);

/* last_success（单调 ms）→ epoch 秒；0 表示从未成功。 */
static time_t ngx_ai_admin_last_success(ngx_ai_models_slot_t *slot);

/* 渲染 /admin/upstreams。 */
static ngx_buf_t *ngx_ai_admin_upstreams(ngx_http_request_t *r,
    ngx_ai_aggregator_main_conf_t *amcf);

/* 渲染 /admin/models。 */
static ngx_buf_t *ngx_ai_admin_models(ngx_http_request_t *r,
    ngx_ai_aggregator_main_conf_t *amcf);

/* 渲染 /admin/status。 */
static ngx_buf_t *ngx_ai_admin_status(ngx_http_request_t *r,
    ngx_ai_aggregator_main_conf_t *amcf);


/*
 * /admin 端点分发。suffix 是 "/admin/" 之后的部分。
 * NGX_OK：*out 为响应体；NGX_DECLINED：未知路径；NGX_ERROR：内存不足。
 */
ngx_int_t
ngx_ai_admin_render(ngx_http_request_t *r, ngx_str_t *suffix, ngx_buf_t **out)
{
    ngx_ai_aggregator_main_conf_t  *amcf; /* http 级配置 */
    ngx_buf_t                      *b;    /* 渲染结果 */

    amcf = ngx_http_get_module_main_conf(r, ngx_ai_aggregator_module);

    if (ngx_ai_admin_eq(suffix, "upstreams")) {
        b = ngx_ai_admin_upstreams(r, amcf);

    } else if (ngx_ai_admin_eq(suffix, "models")) {
        b = ngx_ai_admin_models(r, amcf);

    } else if (ngx_ai_admin_eq(suffix, "status")) {
        b = ngx_ai_admin_status(r, amcf);

    } else {
        return NGX_DECLINED;
    }

    if (b == NULL) {
        return NGX_ERROR;
    }

    *out = b;

    return NGX_OK;
}


/*
 * GET /admin/upstreams
 *
 * ejects_for_ms 是摘除剩余时长（单调时钟差值），consecutive_fails 是
 * 共享槽里的连续失败计数；不包含 key。
 */
static ngx_buf_t *
ngx_ai_admin_upstreams(ngx_http_request_t *r,
    ngx_ai_aggregator_main_conf_t *amcf)
{
    ngx_ai_provider_t  **pp;    /* provider 数组 */
    ngx_ai_provider_t   *p;     /* 当前 provider */
    ngx_uint_t           i, n;  /* 下标与总数 */
    ngx_msec_t           now;   /* 当前单调时间 */
    ngx_msec_t           until; /* 摘除截止时间 */
    ngx_uint_t           fails; /* 连续失败次数 */
    ngx_uint_t           discovered; /* 发现快照里的模型数 */
    size_t               len;   /* 响应体总长度 */
    ngx_buf_t           *b;     /* 响应 buffer */

    pp = amcf->providers->elts;
    n = amcf->providers->nelts;

    len = sizeof("{\"upstreams\":[") - 1 + sizeof("]}\n") - 1;

    for (i = 0; i < n; i++) {
        len += NGX_AI_ADMIN_UP_OVERHEAD
               + pp[i]->name.len + pp[i]->addr.len;
    }

    b = ngx_create_temp_buf(r->pool, len);
    if (b == NULL) {
        return NULL;
    }

    b->last = ngx_sprintf(b->last, "{\"upstreams\":[");

    now = ngx_current_msec;

    for (i = 0; i < n; i++) {
        p = pp[i];

        until = 0;
        fails = 0;

        if (p->eject != NULL) {
            until = (ngx_msec_t) p->eject->until;
            fails = (ngx_uint_t) p->eject->fails;
        }

        discovered = 0;
        if (p->discovery && p->models_slot != NULL) {
            discovered = (ngx_uint_t) p->models_slot->count;
        }

        b->last = ngx_sprintf(b->last,
            "%s{\"name\":\"%V\",\"index\":%ui,\"addr\":\"%V\","
            "\"format\":\"%s\",\"weight\":%i,\"models\":%ui,"
            "\"discovered_models\":%ui,\"discovery\":%s,"
            "\"available\":%s,\"ejected_for_ms\":%ui,"
            "\"consecutive_fails\":%ui}",
            (i ? "," : ""),
            &p->name, p->index, &p->addr,
            (p->format == NGX_AI_FORMAT_OLLAMA) ? "ollama" : "openai",
            p->weight,
            (p->model_list != NULL) ? p->model_list->nelts : 0,
            discovered,
            p->discovery ? "true" : "false",
            ngx_ai_provider_available(p) ? "true" : "false",
            (until > now) ? (ngx_uint_t) (until - now) : 0,
            fails);
    }

    b->last = ngx_sprintf(b->last, "]}\n");
    b->last_buf = (r == r->main);
    b->last_in_chain = 1;

    return b;
}


/*
 * GET /admin/models
 *
 * 静态列为对外 alias；发现列为快照里的真实模型名（不受 auto_expose 影响，
 * auto_expose 只控制 /v1/models 是否对外列出）。
 */
static ngx_buf_t *
ngx_ai_admin_models(ngx_http_request_t *r,
    ngx_ai_aggregator_main_conf_t *amcf)
{
    ngx_ai_provider_t  **pp;      /* provider 数组 */
    ngx_ai_provider_t   *p;       /* 当前 provider */
    ngx_array_t        **disc;    /* 每个 provider 的发现模型名 */
    ngx_array_t         *names;   /* 当前 provider 的发现模型名 */
    ngx_ai_model_t      *models;  /* 静态模型数组 */
    ngx_str_t           *name;    /* 发现模型名 */
    ngx_uint_t           i, j;    /* 遍历下标 */
    ngx_uint_t           n;       /* provider 总数 */
    ngx_uint_t           state;   /* 发现状态 */
    time_t               last;    /* 最近成功 epoch 秒 */
    ngx_uint_t           first;   /* 是否数组首项 */
    size_t               len;     /* 响应体总长度 */
    ngx_buf_t           *b;       /* 响应 buffer */

    pp = amcf->providers->elts;
    n = amcf->providers->nelts;

    disc = ngx_pcalloc(r->pool, n * sizeof(ngx_array_t *));
    if (disc == NULL) {
        return NULL;
    }

    len = sizeof("{\"upstreams\":[") - 1 + sizeof("]}\n") - 1;

    for (i = 0; i < n; i++) {
        p = pp[i];

        len += NGX_AI_ADMIN_MODEL_OVERHEAD + p->name.len;

        if (p->model_list != NULL) {
            models = p->model_list->elts;
            for (j = 0; j < p->model_list->nelts; j++) {
                len += models[j].alias.len + NGX_AI_ADMIN_NAME_EXTRA;
            }
        }

        if (!p->discovery) {
            continue;
        }

        names = ngx_array_create(r->pool, 8, sizeof(ngx_str_t));
        if (names == NULL) {
            return NULL;
        }

        if (ngx_ai_discovery_names(r->pool, p, names) != NGX_OK) {
            return NULL;
        }

        disc[i] = names;

        name = names->elts;
        for (j = 0; j < names->nelts; j++) {
            len += name[j].len + NGX_AI_ADMIN_NAME_EXTRA;
        }
    }

    b = ngx_create_temp_buf(r->pool, len);
    if (b == NULL) {
        return NULL;
    }

    b->last = ngx_sprintf(b->last, "{\"upstreams\":[");

    for (i = 0; i < n; i++) {
        p = pp[i];

        state = ngx_ai_discovery_state(p);
        last = ngx_ai_admin_last_success(p->models_slot);

        b->last = ngx_sprintf(b->last,
            "%s{\"name\":\"%V\",\"discovered_state\":\"%s\","
            "\"last_success\":%T,\"stale\":%s,\"static\":[",
            (i ? "," : ""), &p->name,
            ngx_ai_admin_state_name(state), last,
            (state == NGX_AI_MODELS_STALE) ? "true" : "false");

        first = 1;

        if (p->model_list != NULL) {
            models = p->model_list->elts;
            for (j = 0; j < p->model_list->nelts; j++) {
                b->last = ngx_sprintf(b->last, "%s\"%V\"",
                                      first ? "" : ",", &models[j].alias);
                first = 0;
            }
        }

        b->last = ngx_sprintf(b->last, "],\"discovered\":[");

        first = 1;
        names = disc[i];

        if (names != NULL) {
            name = names->elts;
            for (j = 0; j < names->nelts; j++) {
                b->last = ngx_sprintf(b->last, "%s\"%V\"",
                                      first ? "" : ",", &name[j]);
                first = 0;
            }
        }

        b->last = ngx_sprintf(b->last, "]}");
    }

    b->last = ngx_sprintf(b->last, "]}\n");
    b->last_buf = (r == r->main);
    b->last_in_chain = 1;

    return b;
}


/*
 * GET /admin/status
 *
 * 共享区 used 只统计固定元数据（slab 头 + 头部 + slot 元数据）；
 * 名字池的实际用量由各 slot 的 data_len 决定，这里不聚合。
 */
static ngx_buf_t *
ngx_ai_admin_status(ngx_http_request_t *r,
    ngx_ai_aggregator_main_conf_t *amcf)
{
    ngx_core_conf_t       *ccf;     /* core 配置，取 worker_processes */
    ngx_ai_models_hdr_t   *hdr;     /* 发现区头部 */
    ngx_shm_zone_t        *mzone;   /* 发现区 */
    ngx_shm_zone_t        *ezone;   /* 摘除区 */
    size_t                 pool_hdr;/* slab pool 头大小 */
    size_t                 m_used;  /* 发现区已用元数据 */
    size_t                 e_used;  /* 摘除区已用元数据 */
    size_t                 len;     /* 响应体总长度 */
    ngx_buf_t             *b;       /* 响应 buffer */

    ccf = (ngx_core_conf_t *) ngx_get_conf(ngx_cycle->conf_ctx,
                                           ngx_core_module);

    mzone = amcf->models_shm;
    ezone = amcf->eject_shm;
    pool_hdr = ngx_align(sizeof(ngx_slab_pool_t), 16);

    hdr = amcf->models_state;
    m_used = 0;
    if (hdr != NULL) {
        m_used = pool_hdr + sizeof(ngx_ai_models_hdr_t)
                 + (size_t) hdr->nproviders * hdr->slot_size;
    }

    e_used = pool_hdr + sizeof(ngx_ai_eject_sh_t);

    len = NGX_AI_ADMIN_STATUS_OVERHEAD + amcf->zone_name.len;

    b = ngx_create_temp_buf(r->pool, len);
    if (b == NULL) {
        return NULL;
    }

    b->last = ngx_sprintf(b->last,
        "{\"module\":\"ngx_ai_aggregator\",\"nginx_version\":\"%s\","
        "\"config_loaded\":%T,\"worker_processes\":%i,\"zones\":{",
        NGINX_VERSION, amcf->created,
        (ccf != NULL) ? ccf->worker_processes : 0);

    b->last = ngx_sprintf(b->last,
        "\"models\":{\"name\":\"%V\",\"size\":%uz,\"used\":%uz,"
        "\"nproviders\":%ui,\"slot_size\":%ui}",
        &amcf->zone_name,
        (mzone != NULL) ? mzone->shm.size : (size_t) 0,
        m_used,
        (hdr != NULL) ? (ngx_uint_t) hdr->nproviders : 0,
        (hdr != NULL) ? (ngx_uint_t) hdr->slot_size : 0);

    b->last = ngx_sprintf(b->last,
        ",\"eject\":{\"size\":%uz,\"used\":%uz,\"nproviders\":%ui}}}",
        (ezone != NULL) ? ezone->shm.size : (size_t) 0,
        e_used,
        (amcf->eject_state != NULL)
            ? (ngx_uint_t) amcf->eject_state->nproviders : 0);

    b->last = ngx_sprintf(b->last, "\n");
    b->last_buf = (r == r->main);
    b->last_in_chain = 1;

    return b;
}


static ngx_int_t
ngx_ai_admin_eq(ngx_str_t *s, const char *lit)
{
    size_t  len;  /* 字面量长度 */

    len = ngx_strlen(lit);

    return s->len == len && ngx_strncmp(s->data, lit, len) == 0;
}


static const char *
ngx_ai_admin_state_name(ngx_uint_t state)
{
    switch (state) {

    case NGX_AI_MODELS_OK:
        return "ok";

    case NGX_AI_MODELS_STALE:
        return "stale";

    case NGX_AI_MODELS_FAIL:
        return "fail";
    }

    return "init";
}


static time_t
ngx_ai_admin_last_success(ngx_ai_models_slot_t *slot)
{
    ngx_msec_t  now;  /* 当前单调时间 */

    if (slot == NULL || slot->last_success == 0) {
        return 0;
    }

    now = ngx_current_msec;

    /* 单调时钟差值反推墙上时间，与 /metrics 的 gauge 一致 */
    return ngx_time() - (time_t) ((now - (ngx_msec_t) slot->last_success)
                                  / 1000);
}
