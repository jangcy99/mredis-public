#include <fnmatch.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <stdio.h>
#include "cmd_help.h"

static int equals(const string_t *arg, const char *name)
{
    return arg && arg->ptr && arg->len == strlen(name) && !strncasecmp(arg->ptr, name, arg->len);
}

static int append_text(MRedisHandle *h, s_replyObject *array, const char *text)
{
    s_replyObject *item = reply_string(h, text, strlen(text));
    if (!item) return SHM_ERR_NOMEM;
    int rc = reply_array_append(array, item);
    if (rc != SHM_OK) reply_free(item);
    return rc;
}

s_replyObject *cmd_help(MRedisHandle *h, string_t *args[], uint32_t argc)
{
    const char *usage = "usage: HELPX [command | MATCH pattern]";
    int match = argc >= 2 && equals(args[1], "MATCH");
    if (argc < 1 || argc > 3 || (match && argc != 3) || (!match && argc > 2)) return reply_error(h, SHM_ERR_ARGC, usage);
    size_t count;
    const CmdEntry *table = cmd_table_get(&count);
    const CmdEntry *selected = NULL;
    char *pattern = NULL;
    if (match)
    {
        const string_t *arg = args[2];
        if (!arg || !arg->ptr || memchr(arg->ptr, 0, arg->len)) return reply_error(h, SHM_ERR_INVAL, "HELPX pattern must not contain NUL");
        size_t capacity = (size_t)arg->len + 1;
        if (!capacity) return reply_error(h, SHM_ERR_OVERFLOW, "HELPX pattern too long");
        pattern = malloc(capacity);
        if (!pattern) return reply_error(h, SHM_ERR_NOMEM, "out of memory");
        for (size_t i = 0; i < arg->len; i++)
        {
            unsigned char c = (unsigned char)arg->ptr[i];
            pattern[i] = c >= 'a' && c <= 'z' ? c - 'a' + 'A' : c;
        }
        pattern[arg->len] = 0;
    }
    else if (argc == 2)
    {
        for (size_t i = 0; i < count; i++)
        {
            if (equals(args[1], table[i].name))
            {
                selected = &table[i];
                break;
            }
        }
        if (!selected) return reply_error(h, SHM_ERR_INVAL, "unknown command; use HELPX or HELPX MATCH pattern");
    }
    s_replyObject *result = reply_array(h, selected ? 2 : count + 1);
    if (!result)
    {
        free(pattern);
        return reply_error(h, SHM_ERR_NOMEM, "out of memory");
    }
    int rc = SHM_OK;
    if (selected)
    {
        char minimum[80];
        snprintf(minimum, sizeof(minimum), "Minimum arguments (including command): %u", selected->min_argc);
        rc = append_text(h, result, selected->usage);
        if (rc == SHM_OK) rc = append_text(h, result, minimum);
    }
    else
    {
        if (!match) rc = append_text(h, result, usage);
        for (size_t i = 0; i < count && rc == SHM_OK; i++)
        {
            if (!match || fnmatch(pattern, table[i].name, 0) == 0) rc = append_text(h, result, table[i].usage);
        }
    }
    free(pattern);
    if (rc != SHM_OK)
    {
        reply_free(result);
        return reply_error(h, rc, "cannot allocate HELPX reply");
    }
    return result;
}
