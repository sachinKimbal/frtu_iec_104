#ifndef MB_TCP_CONFIG_PARSER_H
#define MB_TCP_CONFIG_PARSER_H

#include <glib.h>
#include <stdbool.h>
#include "common.h"

#define MAX_MODBUS_PARAMS 15
#define MAX_MODBUS_TCP_DEVICES 32

/*typedef enum {
    DT_8_BIT_UINT,
    DT_8_BIT_INT,
    DT_16_BIT_UINT,
    DT_16_BIT_INT,
    DT_32_BIT_UINT,
    DT_32_BIT_INT,
    DT_32_BIT_FLOAT,
    DT_64_BIT_DOUBLE
} DataType;*/

typedef struct {
    int address;
    int function_code;
    DataType datatype;
    char endianness[8];
    int ioa;
    char fieldname[64];
} ModbusParam;

typedef struct {
    char* section;
    char* ip;
    int port;
    int unit_id;
    char* accesstoken;
    int enabled;
    ModbusParam params[MAX_MODBUS_PARAMS];
    int param_count;
} ModbusTCPDevice;

extern ModbusTCPDevice g_modbus_tcp_devices[MAX_MODBUS_TCP_DEVICES];
extern int g_slave_count;

// Function declarations
void load_modbus_tcp_devices(const char* ini_file_path);
void parse_slave_config(GKeyFile* key_file, const char* section, ModbusTCPDevice* dev);

#endif // MB_TCP_CONFIG_PARSER_H
