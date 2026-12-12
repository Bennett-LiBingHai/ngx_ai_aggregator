/*
 * 统一 JSON 扫描器 + 回调式解析。
 *
 * ngx_ai_json_scan() 遍历整个文档，对每个值触发回调（key / depth / 类型 /
 * 原始内容），业务解析（请求体的 model/stream、响应体的 usage）各自注册
 * 回调实现；不做完整反序列化。
 *
 * 限制：
 *   - 字符串按原始字节处理，不反转义（模型名通常不含转义）；
 *   - 嵌套深度上限 NGX_AI_JSON_MAX_DEPTH，防止恶意输入。
 */


#include "ngx_ai_aggregator.h"


#define NGX_AI_JSON_MAX_DEPTH  64


/* 扫描器状态：原始 buffer + 当前偏移。 */
typedef struct {
    u_char *data; /* 原始 JSON 数据 */
    size_t  len;  /* 数据长度 */
    size_t  pos;  /* 当前解析位置 */
} ngx_ai_json_parser_t;


/* 跳过空白字符。 */
static void ngx_ai_json_skip_ws(ngx_ai_json_parser_t *p);

/* 解析一个 JSON 字符串，返回不含引号的原始区间。 */
static ngx_int_t ngx_ai_json_parse_string(ngx_ai_json_parser_t *p,
    ngx_str_t *value);

/* 匹配一个固定字面量并前进。 */
static ngx_int_t ngx_ai_json_match(ngx_ai_json_parser_t *p, const char *s,
    size_t len);

/* 解析一个数字值（记录原始区间与整数值）。 */
static ngx_int_t ngx_ai_json_parse_number(ngx_ai_json_parser_t *p,
    ngx_ai_json_value_t *v);

/* 触发回调并处理提前结束。 */
static ngx_int_t ngx_ai_json_emit(ngx_ai_json_handler_pt handler, void *ctx,
    ngx_ai_json_value_t *v, ngx_uint_t *stop);

/* 递归遍历一个值。key 为成员名（顶层/数组元素为 NULL）。 */
static ngx_int_t ngx_ai_json_walk(ngx_ai_json_parser_t *p, ngx_str_t *key,
    ngx_uint_t depth, ngx_ai_json_handler_pt handler, void *ctx,
    ngx_uint_t *stop);

/* 判断 key 是否等于字面量。 */
static ngx_int_t ngx_ai_json_key_eq(ngx_str_t *key, const char *s);

/* 请求体 model/stream 回调。 */
static ngx_int_t ngx_ai_json_request_handler(void *ctx,
    ngx_ai_json_value_t *v);

/* 响应 usage 回调（传入的 data 是抓取到的 usage 对象本身）。 */
static ngx_int_t ngx_ai_json_usage_handler(void *ctx,
    ngx_ai_json_value_t *v);

/* 请求体解析回调上下文。 */
typedef struct {
    ngx_ai_json_req_t *out;  /* 解析结果 */
    u_char            *base; /* 原始 buffer 起点，用于计算 model 偏移 */
} ngx_ai_json_req_ctx_t;

/* 响应 usage 解析回调上下文。 */
typedef struct {
    ngx_ai_usage_t *out; /* 解析结果 */
    ngx_uint_t      any; /* 是否识别出 token 字段 */
} ngx_ai_json_usage_ctx_t;


static void
ngx_ai_json_skip_ws(ngx_ai_json_parser_t *p)
{
    u_char c; /* 当前字符 */

    while (p->pos < p->len) {
        c = p->data[p->pos];

        if (c != ' ' && c != '\t' && c != '\r' && c != '\n') {
            break;
        }

        p->pos++;
    }
}


/*
 * 解析一个字符串值。
 * 进入时 p->pos 必须指向开头的双引号；返回时指向结尾双引号之后。
 * value 指向引号之间的原始字节（不反转义）。
 */
static ngx_int_t
ngx_ai_json_parse_string(ngx_ai_json_parser_t *p, ngx_str_t *value)
{
    size_t  start; /* 字符串内容起点 */
    u_char  c;     /* 当前字符 */

    if (p->pos >= p->len || p->data[p->pos] != '"') {
        return NGX_ERROR;
    }

    p->pos++;
    start = p->pos;

    while (p->pos < p->len) {
        c = p->data[p->pos];

        if (c == '"') {
            value->data = p->data + start;
            value->len = p->pos - start;
            p->pos++;
            return NGX_OK;
        }

        if (c == '\\') {
            p->pos++;

            if (p->pos >= p->len) {
                return NGX_ERROR;
            }

            if (p->data[p->pos] == 'u') {
                /* 跳过 \uXXXX 的 4 个十六进制字符 */
                if (p->pos + 4 >= p->len) {
                    return NGX_ERROR;
                }

                p->pos += 5;

            } else {
                p->pos++;
            }

            continue;
        }

        if (c < 0x20) {
            /* JSON 不允许未转义的控制字符 */
            return NGX_ERROR;
        }

        p->pos++;
    }

    return NGX_ERROR;
}


static ngx_int_t
ngx_ai_json_match(ngx_ai_json_parser_t *p, const char *s, size_t len)
{
    if (p->pos + len > p->len) {
        return NGX_ERROR;
    }

    if (ngx_strncmp(p->data + p->pos, s, len) != 0) {
        return NGX_ERROR;
    }

    p->pos += len;

    return NGX_OK;
}


/*
 * 解析一个数字。只对"纯整数"给出数值（token 计数场景够用）；
 * 带小数点/指数的只跳过并标记 has_num = 0。
 */
static ngx_int_t
ngx_ai_json_parse_number(ngx_ai_json_parser_t *p, ngx_ai_json_value_t *v)
{
    size_t      start;    /* 数字（不含负号）起点 */
    size_t      i;        /* 数字字符下标 */
    ngx_int_t   num;      /* 累加结果 */
    ngx_uint_t  digits;   /* 已累加位数，防止溢出 */
    ngx_uint_t  neg;      /* 是否负数 */
    ngx_uint_t  integral; /* 是否纯整数 */
    u_char      c;        /* 当前字符 */

    v->type = NGX_AI_JSON_NUMBER;
    v->has_num = 0;

    neg = 0;

    if (p->data[p->pos] == '-') {
        neg = 1;
        p->pos++;
    }

    start = p->pos;

    if (p->pos >= p->len
        || p->data[p->pos] < '0' || p->data[p->pos] > '9')
    {
        return NGX_ERROR;
    }

    integral = 1;

    while (p->pos < p->len) {
        c = p->data[p->pos];

        if (c >= '0' && c <= '9') {
            p->pos++;
            continue;
        }

        if (c == '.' || c == 'e' || c == 'E' || c == '+' || c == '-') {
            integral = 0;
            p->pos++;
            continue;
        }

        break;
    }

    if (!integral || neg) {
        return NGX_OK;
    }

    num = 0;
    digits = 0;

    for (i = start; i < p->pos; i++) {
        if (++digits > 18) {
            return NGX_OK;
        }

        num = num * 10 + (p->data[i] - '0');
    }

    v->num = num;
    v->has_num = 1;

    return NGX_OK;
}


static ngx_int_t
ngx_ai_json_emit(ngx_ai_json_handler_pt handler, void *ctx,
    ngx_ai_json_value_t *v, ngx_uint_t *stop)
{
    ngx_int_t  rc;  /* 回调结果 */

    rc = handler(ctx, v);

    if (rc == NGX_OK) {
        return NGX_OK;
    }

    if (rc == NGX_DONE) {
        *stop = 1;
        return NGX_OK;
    }

    return NGX_ERROR;
}


/*
 * 递归遍历一个值并触发回调。
 * depth 为值所在嵌套深度，顶层对象的成员为 1；key 为成员名。
 */
static ngx_int_t
ngx_ai_json_walk(ngx_ai_json_parser_t *p, ngx_str_t *key, ngx_uint_t depth,
    ngx_ai_json_handler_pt handler, void *ctx, ngx_uint_t *stop)
{
    ngx_ai_json_value_t  v;       /* 当前值的事件 */
    ngx_str_t            member;  /* 对象成员名 */
    size_t               start;   /* 值的原始起点 */
    u_char               c;       /* 当前字符 */

    if (depth > NGX_AI_JSON_MAX_DEPTH) {
        return NGX_ERROR;
    }

    ngx_ai_json_skip_ws(p);

    if (p->pos >= p->len) {
        return NGX_ERROR;
    }

    start = p->pos;
    c = p->data[p->pos];

    if (c == '{') {
        ngx_memzero(&v, sizeof(v));
        if (key != NULL) {
            v.key = *key;
        }
        v.type = NGX_AI_JSON_OBJECT;
        v.depth = depth;
        v.raw_start = start;
        v.raw_end = start;

        if (ngx_ai_json_emit(handler, ctx, &v, stop) != NGX_OK) {
            return NGX_ERROR;
        }

        if (*stop) {
            return NGX_OK;
        }

        p->pos++;
        ngx_ai_json_skip_ws(p);

        if (p->pos < p->len && p->data[p->pos] == '}') {
            p->pos++;

        } else {
            for ( ;; ) {
                ngx_ai_json_skip_ws(p);

                if (ngx_ai_json_parse_string(p, &member) != NGX_OK) {
                    return NGX_ERROR;
                }

                ngx_ai_json_skip_ws(p);

                if (p->pos >= p->len || p->data[p->pos] != ':') {
                    return NGX_ERROR;
                }

                p->pos++;

                if (ngx_ai_json_walk(p, &member, depth + 1, handler, ctx,
                                     stop) != NGX_OK)
                {
                    return NGX_ERROR;
                }

                if (*stop) {
                    return NGX_OK;
                }

                ngx_ai_json_skip_ws(p);

                if (p->pos >= p->len) {
                    return NGX_ERROR;
                }

                if (p->data[p->pos] == ',') {
                    p->pos++;
                    continue;
                }

                if (p->data[p->pos] == '}') {
                    p->pos++;
                    break;
                }

                return NGX_ERROR;
            }
        }

        ngx_memzero(&v, sizeof(v));
        v.type = NGX_AI_JSON_OBJECT_END;
        v.depth = depth;
        v.raw_start = start;
        v.raw_end = p->pos;

        return ngx_ai_json_emit(handler, ctx, &v, stop);
    }

    if (c == '[') {
        ngx_memzero(&v, sizeof(v));
        if (key != NULL) {
            v.key = *key;
        }
        v.type = NGX_AI_JSON_ARRAY;
        v.depth = depth;
        v.raw_start = start;
        v.raw_end = start;

        if (ngx_ai_json_emit(handler, ctx, &v, stop) != NGX_OK) {
            return NGX_ERROR;
        }

        if (*stop) {
            return NGX_OK;
        }

        p->pos++;
        ngx_ai_json_skip_ws(p);

        if (p->pos < p->len && p->data[p->pos] == ']') {
            p->pos++;

        } else {
            for ( ;; ) {
                if (ngx_ai_json_walk(p, NULL, depth + 1, handler, ctx,
                                     stop) != NGX_OK)
                {
                    return NGX_ERROR;
                }

                if (*stop) {
                    return NGX_OK;
                }

                ngx_ai_json_skip_ws(p);

                if (p->pos >= p->len) {
                    return NGX_ERROR;
                }

                if (p->data[p->pos] == ',') {
                    p->pos++;
                    continue;
                }

                if (p->data[p->pos] == ']') {
                    p->pos++;
                    break;
                }

                return NGX_ERROR;
            }
        }

        ngx_memzero(&v, sizeof(v));
        v.type = NGX_AI_JSON_ARRAY_END;
        v.depth = depth;
        v.raw_start = start;
        v.raw_end = p->pos;

        return ngx_ai_json_emit(handler, ctx, &v, stop);
    }

    ngx_memzero(&v, sizeof(v));
    if (key != NULL) {
        v.key = *key;
    }
    v.depth = depth;
    v.raw_start = start;
    v.raw_end = start;

    if (c == '"') {
        v.type = NGX_AI_JSON_STRING;

        if (ngx_ai_json_parse_string(p, &v.str) != NGX_OK) {
            return NGX_ERROR;
        }

        v.raw_end = p->pos;
        return ngx_ai_json_emit(handler, ctx, &v, stop);
    }

    if (ngx_ai_json_match(p, "true", 4) == NGX_OK) {
        v.type = NGX_AI_JSON_TRUE;
        v.raw_end = p->pos;
        return ngx_ai_json_emit(handler, ctx, &v, stop);
    }

    if (ngx_ai_json_match(p, "false", 5) == NGX_OK) {
        v.type = NGX_AI_JSON_FALSE;
        v.raw_end = p->pos;
        return ngx_ai_json_emit(handler, ctx, &v, stop);
    }

    if (ngx_ai_json_match(p, "null", 4) == NGX_OK) {
        v.type = NGX_AI_JSON_NULL;
        v.raw_end = p->pos;
        return ngx_ai_json_emit(handler, ctx, &v, stop);
    }

    if (c == '-' || (c >= '0' && c <= '9')) {
        if (ngx_ai_json_parse_number(p, &v) != NGX_OK) {
            return NGX_ERROR;
        }

        v.raw_end = p->pos;
        return ngx_ai_json_emit(handler, ctx, &v, stop);
    }

    return NGX_ERROR;
}


/*
 * 扫描一个完整 JSON 文档。
 * 回调返回 NGX_DONE 时提前结束，但仍视为成功。
 */
ngx_int_t
ngx_ai_json_scan(u_char *data, size_t len, ngx_ai_json_handler_pt handler,
    void *ctx)
{
    ngx_ai_json_parser_t  p;     /* 扫描器状态 */
    ngx_uint_t            stop;  /* 回调要求提前结束 */

    p.data = data;
    p.len = len;
    p.pos = 0;
    stop = 0;

    if (ngx_ai_json_walk(&p, NULL, 0, handler, ctx, &stop) != NGX_OK) {
        return NGX_ERROR;
    }

    ngx_ai_json_skip_ws(&p);

    if (p.pos != p.len) {
        return NGX_ERROR;
    }

    return NGX_OK;
}


static ngx_int_t
ngx_ai_json_key_eq(ngx_str_t *key, const char *s)
{
    size_t  len;  /* 字面量长度 */

    len = ngx_strlen(s);

    return key->len == len && ngx_strncmp(key->data, s, len) == 0;
}


/*
 * 请求体解析回调：只关心顶层对象的 model（字符串）和 stream（布尔）。
 */
static ngx_int_t
ngx_ai_json_request_handler(void *ctx, ngx_ai_json_value_t *v)
{
    ngx_ai_json_req_ctx_t  *c;  /* 回调上下文 */

    c = ctx;

    if (v->depth != 1 || v->key.len == 0) {
        return NGX_OK;
    }

    if (ngx_ai_json_key_eq(&v->key, "model")) {
        if (v->type != NGX_AI_JSON_STRING) {
            return NGX_ERROR;
        }

        c->out->model = v->str;
        c->out->model_start = (size_t) (v->str.data - c->base);
        c->out->model_end = c->out->model_start + v->str.len;
        c->out->has_model = 1;

        return NGX_OK;
    }

    if (ngx_ai_json_key_eq(&v->key, "stream")) {
        if (v->type == NGX_AI_JSON_TRUE) {
            c->out->stream = 1;
            c->out->has_stream = 1;

        } else if (v->type == NGX_AI_JSON_FALSE) {
            c->out->stream = 0;
            c->out->has_stream = 1;

        } else {
            return NGX_ERROR;
        }
    }

    return NGX_OK;
}


/*
 * 解析请求体，提取 model/stream。
 * 成功返回 NGX_OK；JSON 非法返回 NGX_ERROR。
 */
ngx_int_t
ngx_ai_json_parse_request(u_char *data, size_t len, ngx_ai_json_req_t *out)
{
    ngx_ai_json_parser_t   p;  /* 仅用于顶层对象检查 */
    ngx_ai_json_req_ctx_t  c;  /* 回调上下文 */

    ngx_memzero(out, sizeof(ngx_ai_json_req_t));

    p.data = data;
    p.len = len;
    p.pos = 0;

    ngx_ai_json_skip_ws(&p);

    if (p.pos >= p.len || p.data[p.pos] != '{') {
        return NGX_ERROR;
    }

    c.out = out;
    c.base = data;

    return ngx_ai_json_scan(data, len, ngx_ai_json_request_handler, &c);
}


/*
 * usage 对象回调：传入的 data 是抓取器给出的 {...}，token 字段在 depth 1。
 */
static ngx_int_t
ngx_ai_json_usage_handler(void *ctx, ngx_ai_json_value_t *v)
{
    ngx_ai_json_usage_ctx_t  *c;  /* 回调上下文 */

    c = ctx;

    if (v->depth != 1 || v->key.len == 0
        || v->type != NGX_AI_JSON_NUMBER || !v->has_num)
    {
        return NGX_OK;
    }

    if (ngx_ai_json_key_eq(&v->key, "prompt_tokens")) {
        c->out->prompt_tokens = v->num;
        c->out->has_prompt = 1;
        c->any = 1;

    } else if (ngx_ai_json_key_eq(&v->key, "completion_tokens")) {
        c->out->completion_tokens = v->num;
        c->out->has_completion = 1;
        c->any = 1;

    } else if (ngx_ai_json_key_eq(&v->key, "total_tokens")) {
        c->out->total_tokens = v->num;
        c->out->has_total = 1;
        c->any = 1;

    } else if (ngx_ai_json_key_eq(&v->key, "input_tokens")) {
        c->out->input_tokens = v->num;
        c->out->has_input = 1;
        c->any = 1;

    } else if (ngx_ai_json_key_eq(&v->key, "output_tokens")) {
        c->out->output_tokens = v->num;
        c->out->has_output = 1;
        c->any = 1;
    }

    return NGX_OK;
}


/*
 * 解析一个独立的 usage 对象（抓取器交给我们的 {...}）。
 * 找到任一 token 字段返回 NGX_OK；没有则 NGX_DECLINED。
 */
ngx_int_t
ngx_ai_json_parse_usage_object(u_char *data, size_t len, ngx_ai_usage_t *out)
{
    ngx_ai_json_usage_ctx_t  c;  /* 回调上下文 */

    ngx_memzero(out, sizeof(ngx_ai_usage_t));
    ngx_memzero(&c, sizeof(c));
    c.out = out;

    if (ngx_ai_json_scan(data, len, ngx_ai_json_usage_handler, &c)
        != NGX_OK)
    {
        return NGX_DECLINED;
    }

    return c.any ? NGX_OK : NGX_DECLINED;
}
