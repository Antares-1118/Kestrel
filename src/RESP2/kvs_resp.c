#include "kvstore.h"
#include <string.h>
#include <stdio.h>
#include "kvs_resp.h"
#include <stdlib.h>

#define RESP_MAX_ARGS       1024
#define RESP_MAX_BULK_SIZE  (1024 * 1024)
#define RESP_MAX_MESSAGE    (4 * 1024 * 1024)

extern resp_request_t state;

typedef struct {
    char *value;
    size_t len;
    int quoted;
} parsed_token_t;
/*协议解析示例
  SSET "my key" "hello world"
  *3\r\n$4\r\nSSET\r\n$6\r\nmy key\r\n$11\r\nhello world\r\n
*/


char* substr_ptr(const char *start, const char *end)
{
    if (start == NULL || end == NULL || end < start) {
        return NULL;
    }
    // 计算字节长度
    size_t len = (size_t)(end - start);

    char *res = (char*)mem_alloc(len + 1); // +1存'\0'
    if (res == NULL) {
        return NULL;
    }

    memcpy(res, start, len);
    res[len] = '\0'; // 补字符串结束符
    return res;
}

int resp_encode_request(const char *cmd, resp_request_t *request)
{
    const char *starts[RESP_MAX_ARGS];
    const char *ends[RESP_MAX_ARGS];
    size_t lengths[RESP_MAX_ARGS];
    const char *p;
    int argc = 0;

    if (cmd == NULL || request == NULL)
        return -1;

    request->argc = 0;
    request->argv = NULL;
    request->argv_len = NULL;
    request->argv_inplace = 0;
    request->argv_owned = 0;
    request->command_id = -1;
    request->raw = NULL;
    request->raw_len = 0;

    p = cmd;

    //记录参数范围，并计算转义后的实际长度。

    while (*p != '\0') {
        const char *start;
        const char *end;
        size_t decoded_len = 0;

        while (*p == ' ' || *p == '\t')
            p++;

        if (*p == '\0')
            break;

        if (argc >= RESP_MAX_ARGS)
            return -1;

        if (*p == '"') {
            p++;
            start = p;

            while (*p != '\0') {
                // \" 在最终参数中只占一个字符。

                if (*p == '\\' && p[1] == '"') {
                    decoded_len++;
                    p += 2;
                    continue;
                }

                if (*p == '"')
                    break;

                decoded_len++;
                p++;
            }

            if (*p != '"')
                return -1; // 引号未闭合

            end = p;
            p++; // 跳过结束引号

            //引号结束后只允许空格或字符串结束。

            if (*p != '\0' &&
                *p != ' ' &&
                *p != '\t') {
                return -1;
            }
        } else {
            start = p;

            while (*p != '\0' &&
                    *p != ' ' &&
                    *p != '\t') {
                decoded_len++;
                p++;
            }

            end = p;
        }

        starts[argc] = start;
        ends[argc] = end;
        lengths[argc] = decoded_len;
        argc++;
    }

    if (argc == 0)
        return -1;

    request->argv =
        mem_alloc(sizeof(char *) * (size_t)argc);

    if (request->argv == NULL)
        return -2;

    request->argv_len =
        mem_alloc(sizeof(size_t) * (size_t)argc);

    if (request->argv_len == NULL) {
        mem_free(request->argv);
        request->argv = NULL;
        return -2;
    }

    request->argc = argc;
    request->argv_owned = 1;

    for (int i = 0; i < argc; i++) {
        request->argv[i] = NULL;
        request->argv_len[i] = lengths[i];
    }

    //第二遍：复制参数，同时把 \" 转换成 "。

    for (int i = 0; i < argc; i++) {
        const char *src = starts[i];
        char *dst;

        request->argv[i] = mem_alloc(request->argv_len[i] + 1);

        if (request->argv[i] == NULL) {
            resp_request_free(request);
            return -2;
        }

        dst = request->argv[i];

        while (src < ends[i]) {
            if (*src == '\\' &&
                src + 1 < ends[i] &&
                src[1] == '"') {
                *dst++ = '"';
                src += 2;
            } else {
                *dst++ = *src++;
            }
        }

        *dst = '\0';
    }


    return 0;
}

static int resp_parse_decimal_line(const char *buf, size_t buf_len,
                                   size_t *position, size_t limit,
                                   size_t *value)//从当前位置读取一行非负十进制整数，以 \r\n 结束
{
    size_t p = *position;
    size_t parsed = 0;
    int has_digit = 0;

    while (p < buf_len) {
        unsigned char ch = (unsigned char)buf[p];

        if (ch == '\r') {                                       // 遇到 \r，检查这一行是否完整
            if (p + 1 >= buf_len)
                return RESP_INCOMPLETE;                         //后面还没有字节：返回 RESP_INCOMPLETE
            if (buf[p + 1] != '\n' || !has_digit)               //后面不是 \n：返回 RESP_INVALID
                return RESP_INVALID;
            *position = p + 2;
            *value = parsed;
            return RESP_COMPLETE;
        }
        if (ch < '0' || ch > '9')                               //一个数字也没读到：返回 RESP_INVALID
            return RESP_INVALID;
        has_digit = 1;
        if (parsed > (limit - (size_t)(ch - '0')) / 10)         //缓冲区读完仍没遇到行尾
            return RESP_INVALID;
        parsed = parsed * 10 + (size_t)(ch - '0');
        p++;
    }

    return RESP_INCOMPLETE;
}

int resp_decode_request_inplace(char *buf, size_t buf_len,
                                resp_request_t *request, size_t *consumed)
{
    size_t p = 0;
    size_t argc;
    int status;

    if (buf == NULL || request == NULL || consumed == NULL)
        return RESP_INVALID;
    request->argc = 0;
    request->argv = NULL;
    request->argv_len = NULL;
    request->argv_inplace = 0;
    request->argv_owned = 0;
    request->command_id = -1;
    request->raw = NULL;
    request->raw_len = 0;
    *consumed = 0;

    if (buf_len == 0)
        return RESP_INCOMPLETE;
    if (buf[p++] != '*')
        return RESP_INVALID;
    status = resp_parse_decimal_line(buf, buf_len, &p,
                                     RESP_MAX_ARGS, &argc);
    if (status != RESP_COMPLETE)
        return status;
    if (argc == 0)
        return RESP_INVALID;

    if (argc <= RESP_INLINE_ARGS) {                                         //RESP_INLINE_ARGS 是请求结构体内预留的参数槽位数量，当前定义为 8, 为了减少常见短命令的内存分配开销
        request->argv = request->inline_argv;                               //让 argv 和 argv_len 指向请求结构体内部预留的数组，之后就可以通过统一的名字访问它们
        request->argv_len = request->inline_argv_len;
    } else {
        request->argv = mem_alloc(sizeof(*request->argv) * argc);
        request->argv_len = mem_alloc(sizeof(*request->argv_len) * argc);
        if (request->argv == NULL || request->argv_len == NULL) {
            if (request->argv != NULL) mem_free(request->argv);
            if (request->argv_len != NULL) mem_free(request->argv_len);
            request->argv = NULL;
            request->argv_len = NULL;
            return RESP_INVALID;
        }
        request->argv_owned = 1;
    }
    request->argc = (int)argc;
    request->argv_inplace = 1;
    memset(request->argv, 0, sizeof(*request->argv) * argc);

    for (size_t i = 0; i < argc; i++) {
        size_t bulk_len;

        if (p >= buf_len) {
            status = RESP_INCOMPLETE;
            goto fail;
        }
        if (buf[p++] != '$') {
            status = RESP_INVALID;
            goto fail;
        }
        status = resp_parse_decimal_line(buf, buf_len, &p,
                                         RESP_MAX_BULK_SIZE, &bulk_len);    //解析当前参数字符串大小到bulk_len
        if (status != RESP_COMPLETE)
            goto fail;
        if (bulk_len > buf_len - p || buf_len - p - bulk_len < 2) {
            status = RESP_INCOMPLETE;
            goto fail;
        }
        if (buf[p + bulk_len] != '\r' || buf[p + bulk_len + 1] != '\n') {
            status = RESP_INVALID;
            goto fail;
        }

        request->argv[i] = buf + p;                                          //解析完成某个参数后, 填充请求结构体
        request->argv_len[i] = bulk_len;
        buf[p + bulk_len] = '\0';
        p += bulk_len + 2;
        if (p > RESP_MAX_MESSAGE) {
            status = RESP_INVALID;
            goto fail;
        }
    }

    *consumed = p;
    return RESP_COMPLETE;                                                      //全部解析完成返回RESP_COMPLETE, 不完整时, 等待下一次接受继续判断

fail:
    resp_request_free(request);
    return status;
}

int resp_decode_request(const char *buf, size_t buf_len, resp_request_t *request, size_t *consumed){//接收缓冲区, buf中有效字节, 数解析后的resp_request_t, resp_request_t占用字节数
    
    size_t p = 0;
    request->argv = NULL;
    request->argv_len = NULL;
    request->argv_inplace = 0;
    request->argv_owned = 0;
    request->command_id = -1;
    request->raw = NULL;
    request->raw_len = 0;

    if(buf_len >= 2 && buf[p] == '*' && p + 1 < buf_len){//解析到数组
        size_t start = p;
        while(!(buf[p] == '\r' && buf[p + 1] == '\n')){//扫描最近的\r\n
            if (p + 1 >= buf_len)
                return -1;

            if (buf[p] == '\r' && buf[p + 1] == '\n')
                break;

            p++;
        }
        size_t len = p - start - 1;//记录数组长度
        char tmp_buf[len+1];
        memcpy(tmp_buf, buf+1, len);
        tmp_buf[len] = '\0';
        char *endptr;
        unsigned long ul_val = strtoul(tmp_buf, &endptr, 10);
        request->argc = (size_t)ul_val;//数组长度赋值
        if(request->argc > RESP_MAX_ARGS){
            return 2;
        }
        if((p+2)<=buf_len){//跳过\r\n继续扫描
            p+=2;
        }else{
            return -1;
        }
        
    }else{
        return -1;
    }
    
    request->argv = (char**)mem_alloc(sizeof(char*) * request->argc);//初始化参数数组,参数长度数组
    if (request->argv == NULL) {
        return 1;
    }
    for(int i = 0; i < request->argc; i++){
        request->argv[i] = NULL;
    }

    request->argv_len = mem_alloc(sizeof(size_t) * request->argc);
    if (request->argv_len == 0) {
        mem_free(request->argv);
        request->argv = NULL;
        return -2;
    }
    request->argv_owned = 1;
    for(int i = 0; i < request->argc; i++){
        request->argv_len[i] = 0;
    }

    for(int i = 0; i < request->argc; i++){//扫描所有参数
        if(p < buf_len && buf[p] == '$' && p + 1 < buf_len){
            size_t start = p;
            while(!(buf[p] == '\r' && buf[p + 1] == '\n')){//扫描到最近的\r\n
                if (p + 1 >= buf_len)
                    return -1;

                if (buf[p] == '\r' && buf[p + 1] == '\n')
                    break;

                p++;
            }
            size_t len = p - start - 1;//记录参数长度
            char tmp_buf[len+1];
            memcpy(tmp_buf, buf + start + 1, len);
            tmp_buf[len] = '\0';
            char *endptr;
            unsigned long ul_val = strtoul(tmp_buf, &endptr, 10);
            request->argv_len[i] = (size_t)ul_val;//参数长度数组赋值
            if (request->argv_len[i] > RESP_MAX_BULK_SIZE)
                return RESP_INVALID;
            if((p+2)<buf_len){
                p+=2;
            }else{
                return RESP_INCOMPLETE;
            }
            if (buf_len - p < request->argv_len[i] + 2)
                return RESP_INCOMPLETE;
            request->argv[i] = mem_alloc(request->argv_len[i] + 1);//为参数分配空间,并为参数数组赋值
            if (request->argv[i] == NULL) return -2;
            memcpy(request->argv[i], buf + p, request->argv_len[i]);
            request->argv[i][request->argv_len[i]] = '\0';
            p += request->argv_len[i];
            if (p + 2 > buf_len || buf[p] != '\r' || buf[p + 1] != '\n')//判断是否以\r\n结尾(完整性)
                return -1;
            p += 2;
        }else{
            return -1;
        }        
    }
    *consumed = p;//记录p的位置,消费缓冲区
    return 0;
}

void resp_request_free(resp_request_t *request)
{
    if (request == NULL)
        return;

    if (request->argv != NULL) {//逐项释放参数,再释放参数指针数组
        for (int i = 0; i < request->argc; i++) {
            if (request->argv[i] != NULL) {
                if (request->argv_inplace)
                    request->argv[i][request->argv_len[i]] = '\r';
                else
                    mem_free(request->argv[i]);
            }
        }
        if (request->argv_owned)
            mem_free(request->argv);
    }

    if (request->argv_len != NULL && request->argv_owned)
        mem_free(request->argv_len);

    request->argc = 0;//重置请求,避免调用方继续使用已释放的数据
    request->argv = NULL;
    request->argv_len = NULL;
    request->argv_inplace = 0;
    request->argv_owned = 0;
    request->command_id = -1;
    request->raw = NULL;
    request->raw_len = 0;
}
/*
int execute_request(resp_request_t *request, char **response){

	if(request==NULL||response==NULL) return -1;
    char *tokens[request->argc];
	size_t request_len=0;
	for(size_t i=0;i<request->argc;i++){
		tokens[i] = request->argv[i];
		request_len += request->argv_len[i]+1;
	}
	size_t capacity = kvs_response_capacity(tokens, request->argc, request_len);
	*response = mem_alloc(capacity);
    if (*response == NULL) {
        return -1;
    }
	memset(*response, 0, capacity);
	int ret = kvs_filter_protocol(tokens, request->argc, *response, request);
	return ret;
}*/

int resp_encode_stream(const resp_request_t *request, char **out_buf, size_t *out_len)
{
    size_t total_len;
    char number_buf[32];
    char *encoded;
    char *p;
    int header_len;

    if (request == NULL || out_buf == NULL || out_len == NULL ||
        request->argc < 0 ||
        (request->argc > 0 &&
         (request->argv == NULL || request->argv_len == NULL))) {
        return -1;
    }

    *out_buf = NULL;
    *out_len = 0;

    //第一遍计算数组头和所有参数编码后的总长度。
    header_len = snprintf(number_buf, sizeof(number_buf),
                          "*%d\r\n", request->argc);
    if (header_len < 0 || (size_t)header_len >= sizeof(number_buf)) {
        return -1;
    }
    total_len = (size_t)header_len;

    for (int i = 0; i < request->argc; i++) {
        size_t arg_len = request->argv_len[i];
        int bulk_header_len;

        if (request->argv[i] == NULL && arg_len != 0) {
            return -1;
        }

        bulk_header_len = snprintf(number_buf, sizeof(number_buf),
                                   "$%zu\r\n", arg_len);
        if (bulk_header_len < 0 ||
            (size_t)bulk_header_len >= sizeof(number_buf)) {
            return -1;
        }

        //累加前检查size_t溢出,确保后续分配长度可信。
        if (total_len > (size_t)-1 - (size_t)bulk_header_len ||
            total_len + (size_t)bulk_header_len > (size_t)-1 - arg_len ||
            total_len + (size_t)bulk_header_len + arg_len > (size_t)-1 - 2) {
            return -1;
        }
        total_len += (size_t)bulk_header_len + arg_len + 2;
    }

    if (total_len == (size_t)-1) {
        return -1;
    }

    encoded = mem_alloc(total_len + 1);
    if (encoded == NULL) {
        return -2;
    }

    //第二遍按RESP数组格式连续写入头部、参数和结尾\r\n。
    p = encoded;
    p += snprintf(p, total_len + 1, "*%d\r\n", request->argc);

    for (int i = 0; i < request->argc; i++) {
        size_t arg_len = request->argv_len[i];
        size_t remaining = total_len - (size_t)(p - encoded) + 1;

        p += snprintf(p, remaining, "$%zu\r\n", arg_len);
        if (arg_len > 0) {
            memcpy(p, request->argv[i], arg_len);
            p += arg_len;
        }
        memcpy(p, "\r\n", 2);
        p += 2;
    }

    encoded[total_len] = '\0';
    *out_buf = encoded;
    *out_len = total_len;
    return 0;
}
