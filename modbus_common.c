#include <modbus.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <stdbool.h>

// Helper: Convert big-endian uint16 array to float (for AB CD float representation)
float bigEndianUInt16ArrayToFloat(uint16_t *values)
{
    uint32_t combined = ((uint32_t)values[0] << 16) | values[1];
    float result;
    memcpy(&result, &combined, sizeof(result));
    return result;
}

// Binary read (Coils or Discrete Inputs)
bool readBit(modbus_t *ctx, int address, int functionCode, uint8_t *bitValue, const char *slaveSectionName)
{
    int rc = -1;

    if (functionCode == 1)
        rc = modbus_read_bits(ctx, address, 1, bitValue);
    else if (functionCode == 2)
        rc = modbus_read_input_bits(ctx, address, 1, bitValue);
    else {
        fprintf(stderr, "Unsupported function code %d for binary read in %s\n", functionCode, slaveSectionName);
        return false;
    }

    if (rc == -1) {
        fprintf(stderr, "Failed to read binary value from %s using function code %d\n", slaveSectionName, functionCode);
        return false;
    }

    return true;
}

// 16-bit Unsigned Integer (AB)
bool read16BitUintAB(modbus_t *ctx, int address, int functionCode, uint16_t *value, const char *slaveSectionName)
{
    int rc = -1;

    if (functionCode == 3)
        rc = modbus_read_registers(ctx, address, 1, value);
    else if (functionCode == 4)
        rc = modbus_read_input_registers(ctx, address, 1, value);
    else {
        fprintf(stderr, "Unsupported function code %d for 16-bit read in %s\n", functionCode, slaveSectionName);
        return false;
    }

    if (rc != 1) {
        fprintf(stderr, "Failed to read 16-bit Uint (AB) from %s using function code %d\n", slaveSectionName, functionCode);
        return false;
    }

    return true;
}

// 16-bit Unsigned Integer (BA)
bool read16BitUintBA(modbus_t *ctx, int address, uint16_t *value, const char *slaveSectionName)
{
    int rc = modbus_read_registers(ctx, address, 1, value);
    if (rc != 1) {
        fprintf(stderr, "Failed to read 16-bit Uint (BA) from %s\n", slaveSectionName);
        return false;
    }
    return true;
}

// Generic helper for 32-bit value read
static bool readModbusRegisters(modbus_t *ctx, int address, int functionCode, uint16_t *dest, int count, const char *slaveSectionName)
{
    int rc = -1;

    if (functionCode == 3)
        rc = modbus_read_registers(ctx, address, count, dest);
    else if (functionCode == 4)
        rc = modbus_read_input_registers(ctx, address, count, dest);
    else {
        fprintf(stderr, "Unsupported function code %d for 32-bit read in %s\n", functionCode, slaveSectionName);
        return false;
    }

    if (rc != count) {
        fprintf(stderr, "Failed to read %d registers from %s using function code %d\n", count, slaveSectionName, functionCode);
        return false;
    }

    return true;
}

// 32-bit Uint (AB CD) Big Endian
bool read32BitUintABCD(modbus_t *ctx, int address, int functionCode, uint32_t *result, const char *slaveSectionName)
{
    uint16_t values[2];
    if (!readModbusRegisters(ctx, address, functionCode, values, 2, slaveSectionName)) return false;
    *result = ((uint32_t)values[0] << 16) | values[1];
    return true;
}

// 32-bit Uint (CD AB) Mid Little Endian
bool read32BitUintCDAB(modbus_t *ctx, int address, int functionCode, uint32_t *result, const char *slaveSectionName)
{
    uint16_t values[2];
    if (!readModbusRegisters(ctx, address, functionCode, values, 2, slaveSectionName)) return false;
    *result = ((uint32_t)values[1] << 16) | values[0];
    return true;
}

// 32-bit Uint (BA DC) Mid Big Endian
bool read32BitUintBADC(modbus_t *ctx, int address, int functionCode, uint32_t *result, const char *slaveSectionName)
{
    uint16_t values[2];
    if (!readModbusRegisters(ctx, address, functionCode, values, 2, slaveSectionName)) return false;
    uint32_t combined = ((uint32_t)values[0] << 16) | values[1];
    *result = ((combined & 0xFF00FF00) >> 8) | ((combined & 0x00FF00FF) << 8);
    return true;
}

// 32-bit Uint (DC BA) Little Endian
bool read32BitUintDCBA(modbus_t *ctx, int address, int functionCode, uint32_t *result, const char *slaveSectionName)
{
    uint16_t values[2];
    if (!readModbusRegisters(ctx, address, functionCode, values, 2, slaveSectionName)) return false;
    uint32_t combined = ((uint32_t)values[0] << 16) | values[1];
    *result = ((combined & 0xFF000000) >> 24) |
              ((combined & 0x00FF0000) >> 8) |
              ((combined & 0x0000FF00) << 8) |
              ((combined & 0x000000FF) << 24);
    return true;
}

// 32-bit Float (AB CD) Big Endian
bool read32BitFloatABCD(modbus_t *ctx, int address, int functionCode, float *result, const char *slaveSectionName)
{
    uint16_t values[2];
    if (!readModbusRegisters(ctx, address - 1, functionCode, values, 2, slaveSectionName)) return false;
    *result = bigEndianUInt16ArrayToFloat(values);
    return true;
}

// 32-bit Float (CD AB) Mid Little Endian
bool read32BitFloatCDAB(modbus_t *ctx, int address, int functionCode, float *result, const char *slaveSectionName)
{
    uint16_t values[2];
    if (!readModbusRegisters(ctx, address - 1, functionCode, values, 2, slaveSectionName)) return false;
    uint32_t combined = ((uint32_t)values[1] << 16) | values[0];
    memcpy(result, &combined, sizeof(combined));
    return true;
}

// 32-bit Float (BA DC) Mid Big Endian
bool read32BitFloatBADC(modbus_t *ctx, int address, int functionCode, float *result, const char *slaveSectionName)
{
    uint16_t values[2];
    if (!readModbusRegisters(ctx, address - 1, functionCode, values, 2, slaveSectionName)) return false;
    uint32_t combined = ((uint32_t)values[0] << 16) | values[1];
    uint32_t swapped = ((combined & 0xFF00FF00) >> 8) | ((combined & 0x00FF00FF) << 8);
    memcpy(result, &swapped, sizeof(swapped));
    return true;
}

// 32-bit Float (DC BA) Little Endian
bool read32BitFloatDCBA(modbus_t *ctx, int address, int functionCode, float *result, const char *slaveSectionName)
{
    uint16_t values[2];
    if (!readModbusRegisters(ctx, address - 1, functionCode, values, 2, slaveSectionName)) return false;
    uint32_t combined = ((uint32_t)values[0] << 16) | values[1];
    uint32_t swapped = ((combined & 0xFF000000) >> 24) |
                       ((combined & 0x00FF0000) >> 8) |
                       ((combined & 0x0000FF00) << 8) |
                       ((combined & 0x000000FF) << 24);
    memcpy(result, &swapped, sizeof(swapped));
    return true;
}
