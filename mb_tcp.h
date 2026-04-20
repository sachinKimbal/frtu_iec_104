#ifndef MB_TCP_H
#define MB_TCP_H

#include <modbus.h>
#include <stdint.h>

// Function declarations
// Connects to a Modbus TCP server and returns context pointer as intptr_t
intptr_t twtm_tcp_connect(const char* ip_address, int port, int slave_id);

// Gracefully disconnects and frees Modbus TCP context
void twtm_tcp_disconnect(intptr_t ctx_ptr);

#endif // MB_TCP_H
