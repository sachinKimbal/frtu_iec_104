#include "mb_tcp.h"
#include <stdio.h>
#include <errno.h>

// Implementations of the functions
intptr_t twtm_tcp_connect(const char* ip_address, int port, int slave_id)
{
    modbus_t *ctx = modbus_new_tcp(ip_address, port);
    if (ctx == NULL) {
        fprintf(stderr, "Failed to create Modbus TCP context\n");
        return -1;
    }

    if (modbus_set_slave(ctx, slave_id) != 0) {
        fprintf(stderr, "Failed to set slave ID: %s\n", modbus_strerror(errno));
        modbus_free(ctx);
        return -1;
    }

    if (modbus_connect(ctx) != 0) {
        fprintf(stderr, "Failed to connect to Modbus TCP server: %s\n", modbus_strerror(errno));
        modbus_free(ctx);
        return -1;
    }

    return (intptr_t)ctx;
}

void twtm_tcp_disconnect(intptr_t ctx_ptr)
{
    if (ctx_ptr == 0)
        return;

    modbus_t *ctx = (modbus_t *)ctx_ptr;
    modbus_close(ctx);
    modbus_free(ctx);
}