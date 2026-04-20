#include "mb_tcp_config_parser.h"
#include <glib/gstdio.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include "common.h"

ModbusTCPDevice g_modbus_tcp_devices[MAX_MODBUS_TCP_DEVICES];
int g_slave_count = 0;

static DataType parse_data_type(const char* type_str)
{
    if (g_strcmp0(type_str, "DT_8_BIT_UINT") == 0) return DT_8_BIT_UINT;
    if (g_strcmp0(type_str, "DT_16_BIT_UINT_AB") == 0) return DT_16_BIT_UINT_AB;
    if (g_strcmp0(type_str, "DT_16_BIT_UINT_BA") == 0) return DT_16_BIT_UINT_BA;
    if (g_strcmp0(type_str, "DT_32_BIT_UINT_ABCD") == 0) return DT_32_BIT_UINT_ABCD;
    if (g_strcmp0(type_str, "DT_32_BIT_UINT_CDAB") == 0) return DT_32_BIT_UINT_CDAB;
    if (g_strcmp0(type_str, "DT_32_BIT_UINT_BADC") == 0) return DT_32_BIT_UINT_BADC;
    if (g_strcmp0(type_str, "DT_32_BIT_UINT_DCBA") == 0) return DT_32_BIT_UINT_DCBA;
    if (g_strcmp0(type_str, "DT_32_BIT_FLOAT_ABCD_BIG_ENDIAN") == 0) return DT_32_BIT_FLOAT_ABCD_BIG_ENDIAN;
	if (g_strcmp0(type_str, "DT_32_BIT_FLOAT_CDAB_MID_LITTLE_ENDIAN") == 0) return DT_32_BIT_FLOAT_CDAB_MID_LITTLE_ENDIAN;
    if (g_strcmp0(type_str, "DT_32_BIT_FLOAT_BADC_MID_BIG_ENDIAN") == 0) return DT_32_BIT_FLOAT_BADC_MID_BIG_ENDIAN;
    if (g_strcmp0(type_str, "DT_32_BIT_FLOAT_DCBA_LITTLE_ENDIAN") == 0) return DT_32_BIT_FLOAT_DCBA_LITTLE_ENDIAN;
    
    return DT_16_BIT_UINT; // default fallback
}

void parse_slave_config(GKeyFile* key_file, const char* section, ModbusTCPDevice* dev)
{
    for (int i = 1; i <= MAX_MODBUS_PARAMS; ++i)
    {
        char key_prefix[32];
        snprintf(key_prefix, sizeof(key_prefix), "param%d_", i);

        char key_name[64];
        snprintf(key_name, sizeof(key_name), "%saddress", key_prefix);
        if (!g_key_file_has_key(key_file, section, key_name, NULL)) break;

        ModbusParam* param = &dev->params[dev->param_count];

        param->address = g_key_file_get_integer(key_file, section, key_name, NULL);

        snprintf(key_name, sizeof(key_name), "%sfunctioncode", key_prefix);
        param->function_code = g_key_file_get_integer(key_file, section, key_name, NULL);

        snprintf(key_name, sizeof(key_name), "%sdatatype", key_prefix);
        char* dtype_str = g_key_file_get_string(key_file, section, key_name, NULL);
        param->datatype = parse_data_type(dtype_str);
        g_free(dtype_str);

        snprintf(key_name, sizeof(key_name), "%sendianness", key_prefix);
        char* endianness = g_key_file_get_string(key_file, section, key_name, NULL);
        strncpy(param->endianness, endianness, sizeof(param->endianness));
        g_free(endianness);

        snprintf(key_name, sizeof(key_name), "%sioa", key_prefix);
        param->ioa = g_key_file_get_integer(key_file, section, key_name, NULL);

        snprintf(key_name, sizeof(key_name), "%sfieldname", key_prefix);
        char* fieldname = g_key_file_get_string(key_file, section, key_name, NULL);
        strncpy(param->fieldname, fieldname, sizeof(param->fieldname));
        g_free(fieldname);

        dev->param_count++;
    }
}

void load_modbus_tcp_devices(const char* ini_file_path)
{
    GKeyFile* key_file = g_key_file_new();
    GError* error = NULL;

    if (!g_key_file_load_from_file(key_file, ini_file_path, G_KEY_FILE_NONE, &error)) {
        fprintf(stderr, "[ERROR] Failed to load INI file: %s\n", error->message);
        g_error_free(error);
        return;
    }

    gsize length;
    gchar** groups = g_key_file_get_groups(key_file, &length);

    for (gsize i = 0; i < length; ++i)
    {
        if (g_slave_count >= MAX_MODBUS_TCP_DEVICES) break;

        const char* section = groups[i];
        if (!g_str_has_prefix(section, "SLAVE_")) continue;

        ModbusTCPDevice* dev = &g_modbus_tcp_devices[g_slave_count];

        dev->enabled = g_key_file_get_integer(key_file, section, "enabled", NULL);
        if (dev->enabled != 1) continue;

        dev->ip = g_key_file_get_string(key_file, section, "ip", NULL);
        dev->port = g_key_file_get_integer(key_file, section, "port", NULL);
        dev->unit_id = g_key_file_get_integer(key_file, section, "unit_id", NULL);
        dev->accesstoken = g_key_file_get_string(key_file, section, "accesstoken", NULL);
        dev->section = g_strdup(section);

        parse_slave_config(key_file, section, dev);

        g_slave_count++;
    }

    g_strfreev(groups);
    g_key_file_free(key_file);
}
