LIB60870_HOME=../..

MODBUS_LIB_DIR=/usr/local/lib
MODBUS_INC_DIR=/usr/include/modbus

PROJECT_BINARY_NAME = multi_client_server
PROJECT_SOURCES = multi_client_server.c modbus_common.c mb_tcp.c

# Enable GLib compiler and linker flags using pkg-config
CFLAGS += $(shell pkg-config --cflags glib-2.0)
LDFLAGS += $(shell pkg-config --libs glib-2.0) -lm

include $(LIB60870_HOME)/make/target_system.mk
include $(LIB60870_HOME)/make/stack_includes.mk

# Add Modbus, Mosquitto, cJSON libs
LDFLAGS += -L$(MODBUS_LIB_DIR)
LDLIBS += -lmodbus -lmosquitto -lcjson -lcurl
INCLUDES += -I$(MODBUS_INC_DIR) -I.

all: $(PROJECT_BINARY_NAME)

include $(LIB60870_HOME)/make/common_targets.mk

$(PROJECT_BINARY_NAME): $(PROJECT_SOURCES) $(LIB_NAME)
	$(CC) $(CFLAGS) $(INCLUDES) $(LDFLAGS) -g -o $(PROJECT_BINARY_NAME) $(PROJECT_SOURCES) $(LIB_NAME) $(LDLIBS)

clean:
	rm -f $(PROJECT_BINARY_NAME)
