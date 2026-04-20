#ifndef MODBUS_COMMON_H
#define MODBUS_COMMON_H

#include <modbus.h>
#include <stdint.h>
#include <stdbool.h>

// Bit-level read
bool readBit(modbus_t *ctx, int address, int functionCode, uint8_t *bitValue, const char *slaveSectionName);

// 16-bit unsigned integer reads
bool read16BitUintAB(modbus_t *ctx, int address, int functionCode, uint16_t *value, const char *slaveSectionName);
bool read16BitUintBA(modbus_t *ctx, int address, uint16_t *value, const char *slaveSectionName);

// 32-bit unsigned integer reads (all endian variants)
bool read32BitUintABCD(modbus_t *ctx, int address, int functionCode, uint32_t *result, const char *slaveSectionName);
bool read32BitUintCDAB(modbus_t *ctx, int address, int functionCode, uint32_t *result, const char *slaveSectionName);
bool read32BitUintBADC(modbus_t *ctx, int address, int functionCode, uint32_t *result, const char *slaveSectionName);
bool read32BitUintDCBA(modbus_t *ctx, int address, int functionCode, uint32_t *result, const char *slaveSectionName);

// 32-bit float reads (all endian variants)
bool read32BitFloatABCD(modbus_t *ctx, int address, int functionCode, float *result, const char *slaveSectionName);
bool read32BitFloatCDAB(modbus_t *ctx, int address, int functionCode, float *result, const char *slaveSectionName);
bool read32BitFloatBADC(modbus_t *ctx, int address, int functionCode, float *result, const char *slaveSectionName);
bool read32BitFloatDCBA(modbus_t *ctx, int address, int functionCode, float *result, const char *slaveSectionName);

#endif
