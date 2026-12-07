/*
 * 最小 JSON 扫描器。
 *
 * 只做一件事：在请求体顶层对象里找到 "model"（字符串）和
 * "stream"（布尔），并记录 model 内容在原始 buffer 中的字节区间，
 * 供后续别名改写使用。不做完整 JSON 解码、不反序列化。
 *
 * 限制：
 *   - model 若含转义序列，按原始字节比较（模型名通常不含转义）；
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

/* 跳过任意 JSON 值（对象/数组/字符串/数字/字面量）。 */
static ngx_int_t ngx_ai_json_skip_value(ngx_ai_json_parser_t *p,
    ngx_uint_t depth);

/* 匹配一个固定字面量并前进。 */
static ngx_int_t ngx_ai_json_match(ngx_ai_json_parser_t *p, const char *s,
    size_t len);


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
 * 跳过一个 JSON 值。
 * 对对象/数组只做括号平衡和字符串识别，不校验类型是否匹配；
 * 对我们的用途（找顶层 key）足够了。
 */
static ngx_int_t
ngx_ai_json_skip_value(ngx_ai_json_parser_t *p, ngx_uint_t depth)
{
    u_char     c;     /* 当前字符 */
    ngx_uint_t level; /* 容器嵌套层数 */
    ngx_str_t  tmp;   /* 跳过的字符串值 */

    if (depth > NGX_AI_JSON_MAX_DEPTH) {
        return NGX_ERROR;
    }

    ngx_ai_json_skip_ws(p);

    if (p->pos >= p->len) {
        return NGX_ERROR;
    }

    c = p->data[p->pos];

    if (c == '"') {
        return ngx_ai_json_parse_string(p, &tmp);
    }

    if (c == '{' || c == '[') {
        level = 1;
        p->pos++;

        while (p->pos < p->len) {
            c = p->data[p->pos];

            if (c == '"') {
                if (ngx_ai_json_parse_string(p, &tmp) != NGX_OK) {
                    return NGX_ERROR;
                }

                continue;
            }

            if (c == '{' || c == '[') {
                level++;

                if (level > NGX_AI_JSON_MAX_DEPTH) {
                    return NGX_ERROR;
                }

                p->pos++;
                continue;
            }

            if (c == '}' || c == ']') {
                level--;
                p->pos++;

                if (level == 0) {
                    return NGX_OK;
                }

                continue;
            }

            p->pos++;
        }

        return NGX_ERROR;
    }

    if (ngx_ai_json_match(p, "true", 4) == NGX_OK
        || ngx_ai_json_match(p, "false", 5) == NGX_OK
        || ngx_ai_json_match(p, "null", 4) == NGX_OK)
    {
        return NGX_OK;
    }

    if (c == '-' || (c >= '0' && c <= '9')) {
        p->pos++;

        while (p->pos < p->len) {
            c = p->data[p->pos];

            if ((c >= '0' && c <= '9')
                || c == '.' || c == 'e' || c == 'E' || c == '+' || c == '-')
            {
                p->pos++;
                continue;
            }

            break;
        }

        return NGX_OK;
    }

    return NGX_ERROR;
}


/*
 * 解析请求体顶层对象，提取 model/stream。
 *
 * 成功返回 NGX_OK；JSON 非法返回 NGX_ERROR。
 * out 在函数开头被清零。
 */
ngx_int_t
ngx_ai_json_parse_request(u_char *data, size_t len, ngx_ai_json_req_t *out)
{
    ngx_ai_json_parser_t  p;     /* 扫描器状态 */
    ngx_str_t             key;   /* 当前 key */
    ngx_str_t             value; /* model 的原始值 */

    ngx_memzero(out, sizeof(ngx_ai_json_req_t));

    p.data = data;
    p.len = len;
    p.pos = 0;

    ngx_ai_json_skip_ws(&p);

    if (p.pos >= p.len || p.data[p.pos] != '{') {
        return NGX_ERROR;
    }

    p.pos++;
    ngx_ai_json_skip_ws(&p);

    if (p.pos < p.len && p.data[p.pos] == '}') {
        p.pos++;
        goto done;
    }

    for ( ;; ) {
        ngx_ai_json_skip_ws(&p);

        if (ngx_ai_json_parse_string(&p, &key) != NGX_OK) {
            return NGX_ERROR;
        }

        ngx_ai_json_skip_ws(&p);

        if (p.pos >= p.len || p.data[p.pos] != ':') {
            return NGX_ERROR;
        }

        p.pos++;
        ngx_ai_json_skip_ws(&p);

        if (key.len == 5 && ngx_strncmp(key.data, "model", 5) == 0) {

            if (p.pos >= p.len || p.data[p.pos] != '"') {
                return NGX_ERROR;
            }

            /* 引号之后就是值内容的起点 */
            out->model_start = p.pos + 1;

            if (ngx_ai_json_parse_string(&p, &value) != NGX_OK) {
                return NGX_ERROR;
            }

            out->model = value;
            out->model_end = out->model_start + value.len;
            out->has_model = 1;

        } else if (key.len == 6 && ngx_strncmp(key.data, "stream", 6) == 0) {

            if (ngx_ai_json_match(&p, "true", 4) == NGX_OK) {
                out->stream = 1;
                out->has_stream = 1;

            } else if (ngx_ai_json_match(&p, "false", 5) == NGX_OK) {
                out->stream = 0;
                out->has_stream = 1;

            } else {
                return NGX_ERROR;
            }

        } else {
            if (ngx_ai_json_skip_value(&p, 0) != NGX_OK) {
                return NGX_ERROR;
            }
        }

        ngx_ai_json_skip_ws(&p);

        if (p.pos >= p.len) {
            return NGX_ERROR;
        }

        if (p.data[p.pos] == ',') {
            p.pos++;
            continue;
        }

        if (p.data[p.pos] == '}') {
            p.pos++;
            break;
        }

        return NGX_ERROR;
    }

done:

    ngx_ai_json_skip_ws(&p);

    if (p.pos != p.len) {
        return NGX_ERROR;
    }

    return NGX_OK;
}
