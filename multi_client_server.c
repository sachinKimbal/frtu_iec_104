#include <stdlib.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include <signal.h>
#include "cs104_slave.h"

#include "hal_thread.h"
#include "hal_time.h"
#include <time.h>
#include <sys/time.h>
#include <unistd.h>
#include <fcntl.h>
#include <stdint.h>
#include <errno.h>
#include <modbus.h> 
#include <glib.h>
#include <math.h>
#include <stdarg.h>
#include <pthread.h>
#include <sys/ioctl.h>
#include <mosquitto.h>
#include <cjson/cJSON.h>
#include <termios.h>
#include <poll.h>//

#include "modbus_common.h"
#include "mb_tcp.h"
#include <netinet/in.h>      // For struct sockaddr_in, IPPROTO_*
#include <sys/socket.h>      // For socket(), setsockopt(), etc.
#include <netinet/tcp.h>     // ✅ For IPPROTO_TCP, TCP_KEEPIDLE, TCP_KEEPCNT, TCP_KEEPINTVL

#define MAX_IO_COUNT 2000
#define MAX_ASDU_SIZE 240

#define EXCEPTION_THRESHOLD_PERCENT 1.0 // 1% of the current value deviation
#define POLLING_DELAY 10000 			// Delay in microseconds (10 ms)


#define DEBUG

#ifdef DEBUG
// General debug logs - Blue
#define DBG_PRINTF(fmt, ...) printf("\033[1;34m[DEBUG]\033[0m " fmt, ##__VA_ARGS__)

// DO debug logs - Orange (256-color code 208)
#define DBG_DO(fmt, ...)     printf("\033[38;5;208m[debug_DO]\033[0m " fmt, ##__VA_ARGS__)

// DI debug logs - Pink (256-color code 213)
#define DBG_DI(fmt, ...)     printf("\033[38;5;213m[debug_DI]\033[0m " fmt, ##__VA_ARGS__)

// MB TCP debug logs - Sky blue (256-color code 117)
#define DBG_MB_TCP(fmt, ...) printf("\033[38;5;117m[debug_MB_TCP]\033[0m " fmt, ##__VA_ARGS__)

#define INFO_LOG(fmt, ...)    printf("\033[38;5;46m[INFO]\033[0m " fmt, ##__VA_ARGS__)            // Green
#define ERROR_LOG(fmt, ...)   fprintf(stderr, "\033[38;5;196m[ERROR]\033[0m " fmt, ##__VA_ARGS__) // Red


#else
#define DBG_PRINTF(fmt, ...)
#define DBG_DO(fmt, ...)
#define DBG_DI(fmt, ...)
#define DBG_MB_TCP(fmt, ...)
#define INFO_LOG(fmt, ...)
#define ERROR_LOG(fmt, ...)
#endif

// 
#define DEV_COUNT   8
#define CONFIG_FILE "/home/root/test/gpio/devids.conf"
#define START_BYTE   0xAA
#define END_BYTE     0x55  //NOT done
#define CMD_SCAN     0x10
#define CMD_WRITE    0x01
#define CMD_READ     0x03
#define BROADCAST_ID 0xFF
#define BAUD B115200
#define UART_PORT "/dev/ttySC1"

typedef struct {
	int uart_index;         // e.g. 1 for SERIAL_CH01
    char uart_port[20];
    int dev_id;
    char gpio_name[10];
    int dev_type;
	char section_name[32];  // NEW: used to index INI section and hash table
	int io_uart_fd;         // 👈 Add this to hold the shared UART fd
} DeviceConfig;

DeviceConfig devices[DEV_COUNT] = {
    {1, UART_PORT, 0x00, "P2_1"},
	{2, UART_PORT, 0x08, "P2_2"},
	{3, UART_PORT, 0x02, "P2_3"},
	{4, UART_PORT, 0x0A, "P4_2"},
	{5, UART_PORT, 0x04, "P8_1"},
	{6, UART_PORT, 0x0C, "P8_2"},
	{7, UART_PORT, 0x06, "P8_3"},
	{8, UART_PORT, 0x0E, "P10_1"}
};

int DI_module_count = 0;
int DO_module_count = 0;

int io_uart_fd = -1;

CS104_Slave slave;

// Define the APCIParameters structure
typedef struct
{
    uint16_t t0;
    uint16_t t1;
    uint16_t t2;
    uint16_t t3;
    uint16_t k;
    uint16_t w;
} APCIParameters;

static bool running = true;
int new_client_flag = 0;
static CS101_AppLayerParameters appLayerParameters;
//
unsigned long previousTime = 0;
unsigned long session_timeout_ms = 5000; // User-defined timeout in milliseconds (adjust as needed)
bool SBO_session_active = false;
bool select_flag;

// MB
// Define a mutex to protect shared data
pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;

pthread_mutex_t io_uart_mutex = PTHREAD_MUTEX_INITIALIZER;

unsigned long mb1_event_interval = 120000;
unsigned long mb1_previousTime = 0;
unsigned long thread_sleep_in_micro_sec = 0;

// Enum to represent data types
enum DataType
{
    DT_8_BIT_UINT,
    DT_16_BIT_UINT_AB,
    DT_16_BIT_UINT_BA,
    DT_16_BIT_UINT_DA,
    DT_32_BIT_UINT_ABCD,
    DT_32_BIT_UINT_CDAB,
    DT_32_BIT_UINT_BADC,
    DT_32_BIT_UINT_DCBA,
    DT_32_BIT_FLOAT_ABCD_BIG_ENDIAN,
    DT_32_BIT_FLOAT_CDAB_MID_LITTLE_ENDIAN,
    DT_32_BIT_FLOAT_BADC_MID_BIG_ENDIAN,
    DT_32_BIT_FLOAT_DCBA_LITTLE_ENDIAN,
};

// Define a struct to store Modbus data
typedef struct
{
    int address;      // Address of the data
    int functionCode; // Modbus function code used
    union
    {
        float float_value;     // To store 32-bit float values
        uint8_t uint8_value;   // To store binary values (e.g., coils or discrete inputs)
        uint16_t uint16_value; // To store 16-bit integer values
        uint32_t uint32_value; // To store 32-bit integer values
    } data;                    // Union to store different data types
    enum DataType data_type;   // Data type, referencing the global enum
    char *fieldName;
} ModbusData;

///////////////////
#define MAX_MODBUS_PARAMS 15
#define MAX_MODBUS_TCP_DEVICES 32

typedef struct {
    int address;
    int function_code;
    enum DataType data_type;   // Data type, referencing the global enum
    char endianness[16];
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
	int port_index;         // 
    GKeyFile* key_file;     // 
    ModbusParam params[MAX_MODBUS_PARAMS];
    int param_count;
} ModbusTCPDevice;

static enum DataType parse_data_type(const char* type_str)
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
    
    return DT_16_BIT_UINT_AB; // default fallback
}

ModbusTCPDevice g_modbus_tcp_devices[MAX_MODBUS_TCP_DEVICES];
int g_slave_count = 0;

// MB Ready to read flag
int mb_ready = 1;
int arr[2] = {0, 0}; // Flags for channel 1 and channel 2

//
static uint64_t startMillis;
char buffer[64];
char aux_int[8];
char *s;
int f;
char value;
bool verbose = false;
uint16_t ca = 4;
int do_pulse = 1;
uint16_t DO_pulse_duration = 500;

/* DAC2.0 CONFIG VARIABLES */
GKeyFile *key_file = NULL;
GKeyFile *keyfile_di = NULL;
GKeyFile *keyfile_do = NULL;
GKeyFile* g_tcp_key_file = NULL;

const char *l_p_config_file_name = "dac2_0_config.ini";
GHashTable *APP_CONFIG_PARAMS_hash = NULL;
GHashTable *SOCKET_IP_PARAMS_hash = NULL;

const char *l_p_APP_CONFIG_PARAMS = "APP_CONFIG_PARAMS";
const char *l_p_SOCKET_IP_PARAMS = "SOCKET_IP_PARAMS";

/* CONTAINER FOR DAC 2.0 DI & DO SNAPSHOT STATUS */
GHashTable *g_m_DI_SP_SNAPSHOT_hash = NULL;
GHashTable *g_m_DI_DP_SNAPSHOT_hash = NULL;
// Define a GHashTable to store Modbus data
GHashTable *g_m_M1_SNAPSHOT_hash = NULL;
GHashTable *g_m_M2_SNAPSHOT_hash = NULL;
///MB_TCP
GHashTable *g_m_M_TCP_SNAPSHOT_hash = NULL;
//MAX_MODBUS_TCP_DEVICES
GHashTable *MB_TCP_SNAPSHOT_hash[MAX_MODBUS_TCP_DEVICES] = {NULL};

#ifdef WIN32
#include <windows.h>
#elif _POSIX_C_SOURCE >= 199309L
#include <time.h> // for nanosleep
#else
#include <unistd.h> // for usleep
#endif
// pkr
void sleep_ms(int milliseconds)
{ // cross-platform sleep function
#ifdef WIN32
    Sleep(milliseconds);
#elif _POSIX_C_SOURCE >= 199309L
    struct timespec ts;
    ts.tv_sec = milliseconds / 1000;
    ts.tv_nsec = (milliseconds % 1000) * 1000000;
    nanosleep(&ts, NULL);
#else
    if (milliseconds >= 1000)
        sleep(milliseconds / 1000);
    usleep((milliseconds % 1000) * 1000);
#endif
}
// pkr

bool str_to_uint16(const char *str, uint16_t *res)
{
    char *end;
    errno = 0;
    long val = strtol(str, &end, 10);
    if (errno || end == str || *end != '\0' || val < 0 || val >= 0x10000)
    {
        return false;
    }
    *res = (uint16_t)val;
    return true;
}

bool str_to_uint32(const char *str, uint32_t *res)
{
    char *end;
    errno = 0;
    long long val = strtoll(str, &end, 10); // Use strtoll to convert to long long.
    if (errno || end == str || *end != '\0' || val < 0 || val >= 0x100000000)
    {
        return false;
    }
    *res = (uint32_t)val;
    return true;
}

void tostring(char str[], int num)
{
    int i, rem, len = 0, n;

    n = num;
    while (n != 0)
    {
        len++;
        n /= 10;
    }
    for (i = 0; i < len; i++)
    {
        rem = num % 10;
        num = num / 10;
        str[len - (i + 1)] = rem + '0';
    }
    str[len] = '\0';
}

int toint(char str[])
{
    int len = strlen(str);
    int i, num = 0;

    for (i = 0; i < len; i++)
    {
        num = num + ((str[len - (i + 1)] - '0') * pow(10, i));
    }
    return num;
}

////MQTT
struct mosquitto *mosq;
int rc;
bool pub;

typedef struct
{
    int mqtt_pub_flag;
    char mqtt_pub_topic[100];
    char mqtt_client_id[50];
    char mqtt_host[100];
    int mqtt_port;
    char tb_url[1024];
} MqttConfig;

MqttConfig config; // Global instance of the struct

/* Callback for when the client receives a CONNACK message from the broker. */
void on_connect(struct mosquitto *mosq, void *obj, int reason_code)
{
    printf("on_connect: %s\n", mosquitto_connack_string(reason_code));
    if (reason_code != 0)
    {
        mosquitto_disconnect(mosq);
    }
}

/* Callback for when a PUBLISH is successfully sent. */
void on_publish(struct mosquitto *mosq, void *obj, int mid)
{
    printf("Message with mid %d has been published.\n", mid);
}

// Function to publish float data
void publish_float_data(struct mosquitto *mosq, int address, float value, char *a_fieldName)
{
    char payload[100];
    int rc;

    // Create JSON payload with dynamic key
    // snprintf(payload, sizeof(payload), "{\"%s_MB_%d\": %.2f}", a_fieldName, address, value);
    snprintf(payload, sizeof(payload), "{\"%s\": %.2f}", a_fieldName, value);

    // Publish the message
    rc = mosquitto_publish(mosq, NULL, config.mqtt_pub_topic, strlen(payload), payload, 1, false);
    if (rc != MOSQ_ERR_SUCCESS)
    {
        fprintf(stderr, "Error publishing: %s\n", mosquitto_strerror(rc));
    }
    else
    {
        printf("Published FLOAT data: %s\n", payload);
    }
}

void publish_boolean_data(struct mosquitto *mosq, int address, bool value, char *a_fieldName)
{
    char payload[100];
    int rc;

    // Create JSON payload with dynamic key
    snprintf(payload, sizeof(payload), "{\"%i\": %s}", address, value ? "1" : "0");

    // Publish the message
    rc = mosquitto_publish(mosq, NULL, config.mqtt_pub_topic, strlen(payload), payload, 1, false);
    if (rc != MOSQ_ERR_SUCCESS)
    {
        fprintf(stderr, "Error publishing: %s\n", mosquitto_strerror(rc));
    }
    else
    {
        printf("Published BOOLEAN data: %s\n", payload);
    }
}

void publish_json_snapshot(struct mosquitto *mosq, cJSON *jsonSnapshot)
{
    char *jsonString = cJSON_PrintUnformatted(jsonSnapshot);
    if (!jsonString)
    {
        fprintf(stderr, "Failed to create JSON string\n");
        return;
    }

    int rc = mosquitto_publish(mosq, NULL, config.mqtt_pub_topic, strlen(jsonString), jsonString, 1, false);
    if (rc != MOSQ_ERR_SUCCESS)
    {
        fprintf(stderr, "Error publishing JSON snapshot: %s\n", mosquitto_strerror(rc));
    }
    else
    {
        printf("Published JSON Snapshot: %s\n", jsonString);
    }

    free(jsonString);
}

/*LOG*/
// Mapping log level flags to their corresponding strings
const char *log_level_strings[] = {
    "ERROR",
    "CRITICAL",
    "WARNING",
    "MESSAGE",
    "INFO",
    "DEBUG"};

int isOutsideDeadband(float currentValue, float previousValue, float exceptionThreshold)
{
    float delta = fabs(currentValue - previousValue);
    float threshold = (previousValue * exceptionThreshold) / 100.0;
    return delta > threshold;
}

// Function to write log messages with timestamp to a file
void log_to_file(FILE *log_file, const char *log_level, const char *message)
{
    time_t now;
    struct tm *time_info;
    char timestamp[20];

    // Get the current time
    time(&now);
    time_info = localtime(&now);

    // Format the timestamp string
    strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", time_info);

    // Write the log message with timestamp to the file
    fprintf(log_file, "[%s] [%s] %s\n", timestamp, log_level, message);
}

// Custom logging function to log messages
void my_log(const char *log_level, const char *format, va_list args)
{
    // Determine the required size for the message buffer
    int size = vsnprintf(NULL, 0, format, args) + 1;

    // Allocate memory for the message buffer
    char *message = (char *)malloc(size);

    // Format the log message into the dynamically allocated buffer
    vsnprintf(message, size, format, args);

    // Forward to console output
    printf("[%s] %s\n", log_level, message);

    // Write to log file
    FILE *log_file = fopen("log_file.txt", "a");
    if (log_file)
    {
        log_to_file(log_file, log_level, message);
        fclose(log_file);
    }

    // Free the allocated memory for the message buffer
    free(message);
}

// Custom g_debug function to log debug messages
void my_g_debug(const char *format, ...)
{
    va_list args;
    va_start(args, format);
    my_log("DEBUG", format, args);
    va_end(args);
}

// Custom g_info function to log info messages
void my_g_info(const char *format, ...)
{
    va_list args;
    va_start(args, format);
    my_log("INFO", format, args);
    va_end(args);
}

// Custom g_warning function to log warning messages
void my_g_warning(const char *format, ...)
{
    va_list args;
    va_start(args, format);
    my_log("WARNING", format, args);
    va_end(args);
}

// Custom g_error function to log error messages
void my_g_error(const char *format, ...)
{
    va_list args;
    va_start(args, format);
    my_log("ERROR", format, args);
    va_end(args);
}
//
gchar *get_CONFIG_PARAMS_value(const char *a_p_group, const char *a_p_key)
{
    gchar *l_p_value = NULL;
    if (strcmp(a_p_group, "APP_CONFIG_PARAMS") == 0)
    {
        l_p_value = g_hash_table_lookup(APP_CONFIG_PARAMS_hash, a_p_key);
        if (l_p_value != NULL)
        {
            // printf("Value of Key: %s:", l_p_value);
            // g_free(l_p_iec104_server_ip);
        }
    }
    else if (strcmp(a_p_group, "SOCKET_IP_PARAMS") == 0)
    {
        l_p_value = g_hash_table_lookup(SOCKET_IP_PARAMS_hash, a_p_key);
        if (l_p_value != NULL)
        {
            // printf("Value of Key: %s:", l_p_value);
            // g_free(l_p_iec104_server_ip);
        }
    }

    return l_p_value;
}
////FOR DI>>>>>

//extern GKeyFile *keyfile_di;

gchar *get_CONFIG_PARAMS_value_di(const gchar *section, const gchar *key) {
    GError *error = NULL;
    gchar *value = NULL;

    if (g_key_file_has_key(keyfile_di, section, key, NULL)) {
        value = g_key_file_get_string(keyfile_di, section, key, &error);
        if (error) {
            g_error_free(error);
            return NULL;
        }
    }

    return value;
}

uint32_t millis()
{
    struct timeval currentTime;

    gettimeofday(&currentTime, NULL);

    return ((uint32_t)(((uint64_t)currentTime.tv_sec * (uint64_t)1000 + (uint64_t)(currentTime.tv_usec / 1000)) - startMillis));
}

static CS101_AppLayerParameters appLayerParameters;

// ---------- GPIO helper functions ----------

char* path_rz(const char* gpio_name, const char* file) {
    snprintf(buffer, sizeof(buffer), "/sys/class/gpio/%s/%s", gpio_name, file);
    return buffer;
}

int simpleRZ_GPIOexport(int gpio_num) {
    FILE *fp = fopen("/sys/class/gpio/export", "w");
    if (fp == NULL) {
        perror("Failed to open /sys/class/gpio/export");
        return -1;
    }

    fprintf(fp, "%d", gpio_num);
    fclose(fp);
    return 0;
}

void simpleRZ_GPIOset(const char* gpio_name, int dir) {
    char path[128];
    snprintf(path, sizeof(path), "/sys/class/gpio/%s/direction", gpio_name);

    int f = open(path, O_RDWR);
    if (f < 0) {
        fprintf(stderr, "[GPIO SET ERROR] Failed to open %s: %s\n", path, strerror(errno));
        return;
    }

    if (dir == 0)
        write(f, "out", 3);
    else if (dir == 1)
        write(f, "in", 2);
    else
        fprintf(stderr, "[GPIO SET ERROR] Invalid direction for %s\n", gpio_name);

    close(f);
}

void simpleRZ_GPIOwrite(const char* gpio_name, bool value) {
    char path[128];
    snprintf(path, sizeof(path), "/sys/class/gpio/%s/value", gpio_name);

    int f = open(path, O_RDWR);
    if (f < 0) {
        fprintf(stderr, "[GPIO WRITE ERROR] Failed to open %s: %s\n", path, strerror(errno));
        return;
    }

    write(f, value ? "1" : "0", 1);
    close(f);
}

int simpleRZ_GPIOread(const char* gpio_name) {
    char path[128];
    snprintf(path, sizeof(path), "/sys/class/gpio/%s/value", gpio_name);

    int f = open(path, O_RDONLY);
    if (f < 0) {
        fprintf(stderr, "[GPIO READ ERROR] Failed to open %s: %s\n", path, strerror(errno));
        return -1;
    }

    char val;
    read(f, &val, 1);
    close(f);
    return val - '0';
}

//___________--test use---
void test_gpio() {

    int result = simpleRZ_GPIOexport(410);
    if (result == 0) {
        printf("GPIO 410 exported successfully.\n");
    } else {
        printf("Failed to export GPIO 410.\n");
    }

    simpleRZ_GPIOset("P6_2", 0);        // Set P6_2 as output
    simpleRZ_GPIOwrite("P6_2", true);       // Set HIGH
    int val = simpleRZ_GPIOread("P6_2");    // Read value
    DBG_PRINTF("GPIO P6_2 state: %d\n", val);
}
// ------------------------------------------------

uint8_t calculate_crc(uint8_t *data, uint8_t len) {
    uint8_t crc = 0x00;
    for (uint8_t i = 0; i < len; i++) {
        crc ^= data[i];
    }
    return crc;
}

double time_diff_ms(struct timespec start, struct timespec end) {
    return (end.tv_sec - start.tv_sec) * 1000.0 +
           (end.tv_nsec - start.tv_nsec) / 1e6;
}

int open_uart(const char *device) {
    int fd = open(device, O_RDWR | O_NOCTTY);
    if (fd < 0) {
        perror("UART open failed");
        return -1;
    }

    struct termios options;
    tcgetattr(fd, &options);
    cfsetispeed(&options, BAUD);
    cfsetospeed(&options, BAUD);
	
    options.c_cflag |= (CLOCAL | CREAD);
    options.c_cflag &= ~PARENB;
    options.c_cflag &= ~CSTOPB;
    options.c_cflag &= ~CSIZE;
    options.c_cflag |= CS8;
    options.c_lflag &= ~(ICANON | ECHO | ECHOE | ISIG);
    options.c_iflag &= ~(IXON | IXOFF | IXANY);
    options.c_oflag &= ~OPOST;

    options.c_cc[VMIN] = 0;
    options.c_cc[VTIME] = 5; // Timeout = 0.5 seconds

	tcflush(fd, TCIFLUSH);
    tcsetattr(fd, TCSANOW, &options);

	DBG_PRINTF("UART %s configured\n", device);
    return fd;
}

void send_cmd(int fd, uint8_t id, uint8_t cmd) {
    uint8_t packet[4];
    packet[0] = START_BYTE;
    packet[1] = id;
    packet[2] = cmd;
    packet[3] = calculate_crc(packet, 3);
    write(fd, packet, 4);
    DBG_PRINTF("Sent CMD=0x%02X to ID=0x%02X\n", cmd, id);
}

int read_response_poll(int fd, uint8_t* buffer, int expected_len, int timeout_ms) {
    struct pollfd pfd = {.fd = fd, .events = POLLIN};
    int total_read = 0;
    while (total_read < expected_len) {
        int ret = poll(&pfd, 1, timeout_ms);
        if (ret > 0 && (pfd.revents & POLLIN)) {
            int n = read(fd, buffer + total_read, expected_len - total_read);
            if (n > 0) total_read += n;
        } else {
            break;
        }
    }
    DBG_PRINTF("Polled and read %d bytes\n", total_read);
    return total_read;
}

void save_config() {
    FILE *fp = fopen(CONFIG_FILE, "w");
    if (!fp) {
        DBG_PRINTF("Failed to open config file for writing\n"); 
        return;
    }
	
	fprintf(fp, "#DI_module_count=%d\n", DI_module_count);
    fprintf(fp, "#DO_module_count=%d\n", DO_module_count);
	
    for (int i = 0; i < DEV_COUNT; i++) {
        //fprintf(fp, "%s %d %s %d\n", devices[i].uart_port, devices[i].dev_id, devices[i].gpio_name, devices[i].dev_type);
	    fprintf(fp, "%d %s 0x%02X %s %d\n", 
			devices[i].uart_index, 
			devices[i].uart_port, 
			devices[i].dev_id, 
			devices[i].gpio_name, 
			devices[i].dev_type);
	}		
    fclose(fp);
    DBG_PRINTF("Config saved to %s\n", CONFIG_FILE);
}

int load_config() {
    FILE *fp = fopen(CONFIG_FILE, "r");
    if (!fp) {
        DBG_PRINTF("No existing config file found\n");
        return -1;
    }

    char line[128];
    int device_idx = 0;
    while (fgets(line, sizeof(line), fp)) {
        if (line[0] == '#') {
            if (sscanf(line, "#DI_module_count=%d", &DI_module_count) == 1) continue;
            if (sscanf(line, "#DO_module_count=%d", &DO_module_count) == 1) continue;
        } else {
            sscanf(line, "%d %s %x %s %d",
				   &devices[device_idx].uart_index,
                   devices[device_idx].uart_port,
                   &devices[device_idx].dev_id,
                   devices[device_idx].gpio_name,
                   &devices[device_idx].dev_type);
            device_idx++;
        }
    }

    fclose(fp);
    DBG_PRINTF("Config loaded from %s with DI=%d, DO=%d\n", CONFIG_FILE, DI_module_count, DO_module_count);
    return 0;
}

uint64_t get_current_time_ms() {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)(ts.tv_sec * 1000LL + ts.tv_nsec / 1000000);
}

void scan_devices() {
    int fd = open_uart("/dev/ttySC1");
    if (fd < 0) {
        DBG_PRINTF("UART open failed\n");
        return;
    }

    DBG_PRINTF("🚀 Starting scan of %d known devices...\n", DEV_COUNT);

    for (int i = 0; i < DEV_COUNT; i++) {
        uint8_t dev_id = (uint8_t)(devices[i].dev_id);
        uint8_t cmd[4] = {START_BYTE, CMD_SCAN, dev_id, 0};
        cmd[3] = calculate_crc(cmd, 3);
		
		// Print TX frame
        DBG_PRINTF("[DEBUG] [SCAN] TX Packet → ");
        for (int k = 0; k < 4; k++)
            printf("%02X ", cmd[k]);
        printf("\n");
		
		DBG_PRINTF("[SCAN] Sent CMD_SCAN to DevID=0x%02X\n", dev_id);

        tcflush(fd, TCIFLUSH);  // Clear input buffer before sending
        write(fd, cmd, 4);
		usleep(200);//usleep(20000);

        uint8_t resp[6] = {0};
        int total_read = 0;
        int attempts = 5;

        for (int a = 0; a < attempts && total_read < 6; a++) {
            int n = read(fd, &resp[total_read], 6 - total_read);
            if (n > 0) total_read += n;
            else usleep(1000 * 50); // 100 ms wait
        }

        if (total_read == 6 &&
            resp[0] == START_BYTE &&
            resp[1] == CMD_SCAN &&
            resp[2] == 0x02 &&
            resp[3] == dev_id &&
            calculate_crc(resp, 5) == resp[5]) {

            devices[i].dev_type = resp[4];
			
			if (resp[4] == 0x01) DI_module_count++;
			else if (resp[4] == 0x02) DO_module_count++;

            DBG_PRINTF("[SCAN] ✅ Found DevID=0x%02X, Type=0x%02X\n",
                       dev_id, resp[4]);
        } else {
            DBG_PRINTF("[SCAN] ❌ No valid reply from DevID=0x%02X\n", dev_id);
        }

        usleep(1000 * 100); // 5 ms delay between device scans
    }

    close(fd);
    save_config();
    DBG_PRINTF("✅ Scan complete.\n");
}

int readConfigFile()
{
    key_file = g_key_file_new();

    // Load the INI file
    GError *error = NULL;
    gboolean success = g_key_file_load_from_file(key_file, "dac2_0_config.ini", G_KEY_FILE_NONE, &error);
    if (!success)
    {
        printf("Failed to load config.ini: %s\n", error->message);
        g_error_free(error);
        g_key_file_free(key_file);
        return 1;
    }

    // Read and print all keys and values from the INI file
    gsize num_groups;
    gchar **groups = g_key_file_get_groups(key_file, &num_groups);

    APP_CONFIG_PARAMS_hash = g_hash_table_new(g_str_hash, g_str_equal);
    SOCKET_IP_PARAMS_hash = g_hash_table_new(g_str_hash, g_str_equal);
    
    l_p_APP_CONFIG_PARAMS = "APP_CONFIG_PARAMS";
    l_p_SOCKET_IP_PARAMS = "SOCKET_IP_PARAMS";

    for (gsize i = 0; i < num_groups; i++)
    {
        const gchar *group = groups[i];
        printf("[%s]\n", group);
        // If APP_CONFIG_PARAMS Group
        // int strcmp (const char* str1, const char* str2);
        // if((strcmp(group, l_p_APP_CONFIG_PARAMS) == 0)) {
        gsize num_keys;
        gchar **keys = g_key_file_get_keys(key_file, group, &num_keys, NULL);
        for (gsize j = 0; j < num_keys; j++)
        {
            gchar *key = keys[j];
            gchar *value = g_key_file_get_value(key_file, group, key, NULL);

            // Insert key-value pair into respective hash tables
            if ((strcmp(group, l_p_APP_CONFIG_PARAMS) == 0))
            {
                g_hash_table_insert(APP_CONFIG_PARAMS_hash, key, value);
            }
            else if ((strcmp(group, l_p_SOCKET_IP_PARAMS) == 0))
            {
                g_hash_table_insert(SOCKET_IP_PARAMS_hash, key, value);
            }

            printf("%s=%s\n", key, value);
            // g_free(value);
        }
        printf("\n");
    }
    printf("There are %d keys in the APP_CONFIG_PARAMS hash\n", g_hash_table_size(APP_CONFIG_PARAMS_hash));
    printf("There are %d keys in the SOCKET_IP_PARAMS hash\n", g_hash_table_size(SOCKET_IP_PARAMS_hash));
    g_strfreev(groups);
    g_key_file_free(key_file);

    return 1;
}

void load_mqtt_config(const char *filename, MqttConfig *config)
{
    GKeyFile *key_file = g_key_file_new();
    GError *error = NULL;

    // Load the INI file
    if (!g_key_file_load_from_file(key_file, filename, G_KEY_FILE_NONE, &error))
    {
        g_printerr("Error loading INI file: %s\n", error->message);
        g_error_free(error);
        g_key_file_free(key_file);
        return;
    }

    // Read MQTT_PUB_ON_CHANGE
    config->mqtt_pub_flag = g_key_file_get_integer(key_file, "MQTT_CONFIG_PARAMS", "MQTT_PUB_ON_CHANGE", &error);
    if (error)
    {
        g_printerr("Error reading MQTT_PUB_ON_CHANGE: %s\n", error->message);
        g_error_free(error);
    }

    // Read MQTT_PUB_TOPIC
    gchar *pub_topic = g_key_file_get_string(key_file, "MQTT_CONFIG_PARAMS", "MQTT_PUB_TOPIC", &error);
    if (!error && pub_topic)
    {
        strncpy(config->mqtt_pub_topic, pub_topic, sizeof(config->mqtt_pub_topic) - 1);
        g_free(pub_topic);
    }
    else if (error)
    {
        g_printerr("Error reading MQTT_PUB_TOPIC: %s\n", error->message);
        g_error_free(error);
    }

    // Read MQTT_CLIENT_ID
    gchar *client_id = g_key_file_get_string(key_file, "MQTT_CONFIG_PARAMS", "MQTT_CLIENT_ID", &error);
    if (!error && client_id)
    {
        strncpy(config->mqtt_client_id, client_id, sizeof(config->mqtt_client_id) - 1);
        g_free(client_id);
    }
    else if (error)
    {
        g_printerr("Error reading MQTT_CLIENT_ID: %s\n", error->message);
        g_error_free(error);
    }

    // Read MQTT_HOST
    gchar *host = g_key_file_get_string(key_file, "MQTT_CONFIG_PARAMS", "MQTT_HOST", &error);
    if (!error && host)
    {
        strncpy(config->mqtt_host, host, sizeof(config->mqtt_host) - 1);
        g_free(host);
    }
    else if (error)
    {
        g_printerr("Error reading MQTT_HOST: %s\n", error->message);
        g_error_free(error);
    }

    // Read MQTT_PORT
    config->mqtt_port = g_key_file_get_integer(key_file, "MQTT_CONFIG_PARAMS", "MQTT_PORT", &error);
    if (error)
    {
        g_printerr("Error reading MQTT_PORT: %s\n", error->message);
        g_error_free(error);
    }

    // Read TB_URL //pkr
    gchar *l_tb_url = g_key_file_get_string(key_file, "MQTT_CONFIG_PARAMS", "TB_URL", &error);
    if (!error && l_tb_url)
    {
        strncpy(config->tb_url, l_tb_url, sizeof(config->tb_url) - 1);
        g_free(l_tb_url);
    }
    else if (error)
    {
        g_printerr("Error reading TB_URL: %s\n", error->message);
        g_error_free(error);
    }

    g_key_file_free(key_file);
}

void rest_all_DI_and_DI()
{
    /* RESET ALL Led's */
    // M1
    // M2
    // M3
    // M4

    return;
}

void m1_connected()
{
}

void m1_disconnected()
{
}

void m2_connected()
{
}

void m2_disconnected()
{
}

void m3_connected()
{
}

void m3_disconnected()
{
}

void m4_connected()
{
}

void m4_disconnected()
{
}

void sigint_handler(int signalId)
{
    running = false;
}

void printCP56Time2a(CP56Time2a time)
{
    printf("%02i:%02i:%02i %02i/%02i/%04i", CP56Time2a_getHour(time),
           CP56Time2a_getMinute(time),
           CP56Time2a_getSecond(time),
           CP56Time2a_getDayOfMonth(time),
           CP56Time2a_getMonth(time) + 1,
           CP56Time2a_getYear(time) + 2000);
}

static bool
clockSyncHandler(void *parameter, IMasterConnection connection, CS101_ASDU asdu, CP56Time2a newTime)
{
    CS101_ASDU_setCA(asdu, ca);
    char inputTimeString[100];
    // Extract time information
    printf("CoT: %i\n", CS101_ASDU_getCOT(asdu));
    printf("Process time sync command with time "); // printCP56Time2a(newTime); printf("\n");
                                                    /* Set time for ACT_CON message */
                                                    // CP56Time2a_setFromMsTimestamp(newTime, Hal_getTimeInMs());
    /* update system time here */
    sprintf(inputTimeString, "%04i-%02i-%02i %02i:%02i:%02i",
            CP56Time2a_getYear(newTime) + 2000,
            CP56Time2a_getMonth(newTime),
            CP56Time2a_getDayOfMonth(newTime),
            CP56Time2a_getHour(newTime),
            CP56Time2a_getMinute(newTime),
            CP56Time2a_getSecond(newTime));
    printf(inputTimeString);
    printf("\n");

    // Sync the hardware clock with the new system time
    struct timeval tv;
    struct tm tm;

    // Parse the input time string
    sscanf(inputTimeString, "%d-%d-%d %d:%d:%d", &tm.tm_year, &tm.tm_mon, &tm.tm_mday,
           &tm.tm_hour, &tm.tm_min, &tm.tm_sec);

    // Adjust the year and month values
    tm.tm_year -= 1900;
    tm.tm_mon -= 1;

    // Convert the parsed time to seconds since the Unix epoch
    tv.tv_sec = mktime(&tm);
    tv.tv_usec = 0;

    if (settimeofday(&tv, NULL) == -1)
    {
        perror("Error setting system time");
        return 1;
    }
    printf("Time updated successfully.\n");

    return true;
}

// Helper function to handle session timeout
void checkSessionTimeout()
{
    unsigned long currentTime = Hal_getTimeInMs();
    if (SBO_session_active && (currentTime - previousTime >= session_timeout_ms))
    {
        // printf("SBO session timeout. Resetting the session.\n");
        SBO_session_active = false;
        select_flag = false;
    }
}

void processHashTable(const char* label, GHashTable *hashTable, IMasterConnection connection)
{
	// NULL check to prevent GLib critical error
    if (hashTable == NULL) {
		ERROR_LOG("processHashTable: hashTable '%s' is NULL!\n", label);
        return;
    }
	
    // Measured value SNAP_SHOT hash
    GHashTableIter iter3;
    gpointer key3, value3;
    g_hash_table_iter_init(&iter3, hashTable);

    // Initialize separate ASDUs for each data type
    CS101_ASDU asdu8BitUint = CS101_ASDU_create(appLayerParameters, false, CS101_COT_INTERROGATED_BY_STATION, 0, ca, false, false);
    CS101_ASDU asdu16BitUint = CS101_ASDU_create(appLayerParameters, false, CS101_COT_INTERROGATED_BY_STATION, 0, ca, false, false);
    CS101_ASDU asdu32BitUint = CS101_ASDU_create(appLayerParameters, false, CS101_COT_INTERROGATED_BY_STATION, 0, ca, false, false);
    CS101_ASDU asdu32BitFloat = CS101_ASDU_create(appLayerParameters, false, CS101_COT_INTERROGATED_BY_STATION, 0, ca, false, false);

    // Initialize separate arrays for each data type
    InformationObject ioArray8BitUint[MAX_IO_COUNT];
    InformationObject ioArray16BitUint[MAX_IO_COUNT];
    InformationObject ioArray32BitUint[MAX_IO_COUNT];
    InformationObject ioArray32BitFloat[MAX_IO_COUNT];

    // Separate counters for each data type
    int ioCount8BitUint = 0;
    int ioCount16BitUint = 0;
    int ioCount32BitUint = 0;
    int ioCount32BitFloat = 0;

    while (g_hash_table_iter_next(&iter3, &key3, &value3))
    {
        // Retrieve the Modbus address and parameter value from the hash table
        ModbusData *modbusData = (ModbusData *)value3;
        int modbus_address = modbusData->address;
        InformationObject io;

        switch (modbusData->data_type)
        {
        case DT_8_BIT_UINT:
            io = (InformationObject)
                SinglePointInformation_create(NULL, modbus_address, modbusData->data.uint8_value, IEC60870_QUALITY_GOOD);
            ioArray8BitUint[ioCount8BitUint] = io;
            ioCount8BitUint++;
            break;
        case DT_16_BIT_UINT_AB:
            io = (InformationObject)
                MeasuredValueScaled_create(NULL, modbus_address, modbusData->data.uint16_value, IEC60870_QUALITY_GOOD);
            ioArray16BitUint[ioCount16BitUint] = io;
            ioCount16BitUint++;
            break;
        case DT_16_BIT_UINT_BA:
            io = (InformationObject)MeasuredValueScaled_create(NULL, modbus_address, modbusData->data.uint16_value, IEC60870_QUALITY_GOOD);
            ioArray16BitUint[ioCount16BitUint] = io;
            ioCount16BitUint++;
            break;
        case DT_16_BIT_UINT_DA:
            io = (InformationObject)
                SinglePointInformation_create(NULL, modbus_address, modbusData->data.uint16_value, IEC60870_QUALITY_GOOD);
            ioArray16BitUint[ioCount16BitUint] = io;
            ioCount16BitUint++;
            break;
        case DT_32_BIT_UINT_ABCD:
            io = (InformationObject)
                MeasuredValueScaled_create(NULL, modbus_address, modbusData->data.uint32_value, IEC60870_QUALITY_GOOD);
            ioArray32BitUint[ioCount32BitUint] = io;
            ioCount32BitUint++;
            break;
        case DT_32_BIT_UINT_CDAB:
            io = (InformationObject)BitString32_createEx(NULL, modbus_address, modbusData->data.uint32_value, IEC60870_QUALITY_GOOD);
            ioArray32BitUint[ioCount32BitUint] = io;
            ioCount32BitUint++;
            break;
        case DT_32_BIT_UINT_BADC:
            io = (InformationObject)BitString32_createEx(NULL, modbus_address, modbusData->data.uint32_value, IEC60870_QUALITY_GOOD);
            ioArray32BitUint[ioCount32BitUint] = io;
            ioCount32BitUint++;
            break;
        case DT_32_BIT_UINT_DCBA:
            io = (InformationObject)BitString32_createEx(NULL, modbus_address, modbusData->data.uint32_value, IEC60870_QUALITY_GOOD);
            ioArray32BitUint[ioCount32BitUint] = io;
            ioCount32BitUint++;
            break;
        case DT_32_BIT_FLOAT_ABCD_BIG_ENDIAN:
            io = (InformationObject)MeasuredValueShort_create(NULL, modbus_address, modbusData->data.float_value, IEC60870_QUALITY_GOOD);
            ioArray32BitFloat[ioCount32BitFloat] = io;
            ioCount32BitFloat++;
            break;
        case DT_32_BIT_FLOAT_CDAB_MID_LITTLE_ENDIAN:
            io = (InformationObject)MeasuredValueShort_create(NULL, modbus_address, modbusData->data.float_value, IEC60870_QUALITY_GOOD);
            ioArray32BitFloat[ioCount32BitFloat] = io;
            ioCount32BitFloat++;
            break;
        case DT_32_BIT_FLOAT_BADC_MID_BIG_ENDIAN:
            io = (InformationObject)MeasuredValueShort_create(NULL, modbus_address, modbusData->data.float_value, IEC60870_QUALITY_GOOD);
            ioArray32BitFloat[ioCount32BitFloat] = io;
            ioCount32BitFloat++;
            break;
        case DT_32_BIT_FLOAT_DCBA_LITTLE_ENDIAN:
            io = (InformationObject)MeasuredValueShort_create(NULL, modbus_address, modbusData->data.float_value, IEC60870_QUALITY_GOOD);
            ioArray32BitFloat[ioCount32BitFloat] = io;
            ioCount32BitFloat++;
            break;
        default:
            fprintf(stderr, "Invalid data type for key: %s\n", (char *)key3);
            break;
        }

        if (ioCount8BitUint >= 28)
        {
            for (int i = 0; i < ioCount8BitUint; i++)
            {
                CS101_ASDU_addInformationObject(asdu8BitUint, ioArray8BitUint[i]);
                InformationObject_destroy(ioArray8BitUint[i]);
            }
            IMasterConnection_sendASDU(connection, asdu8BitUint);
            CS101_ASDU_destroy(asdu8BitUint);

            ioCount8BitUint = 0;

            asdu8BitUint = CS101_ASDU_create(appLayerParameters, false, CS101_COT_INTERROGATED_BY_STATION, 0, ca, false, false);
        }
        if (ioCount16BitUint >= 28)
        {
            for (int i = 0; i < ioCount16BitUint; i++)
            {
                CS101_ASDU_addInformationObject(asdu16BitUint, ioArray16BitUint[i]);
                InformationObject_destroy(ioArray16BitUint[i]);
            }
            IMasterConnection_sendASDU(connection, asdu16BitUint);
            CS101_ASDU_destroy(asdu16BitUint);

            ioCount16BitUint = 0;

            asdu16BitUint = CS101_ASDU_create(appLayerParameters, false, CS101_COT_INTERROGATED_BY_STATION, 0, ca, false, false);
        }

        if (ioCount32BitUint >= 28)
        {
            for (int i = 0; i < ioCount32BitUint; i++)
            {
                CS101_ASDU_addInformationObject(asdu32BitUint, ioArray32BitUint[i]);
                InformationObject_destroy(ioArray32BitUint[i]);
            }
            IMasterConnection_sendASDU(connection, asdu32BitUint);
            CS101_ASDU_destroy(asdu32BitUint);
            ioCount32BitUint = 0;

            asdu32BitUint = CS101_ASDU_create(appLayerParameters, false, CS101_COT_INTERROGATED_BY_STATION, 0, ca, false, false);
        }

        if (ioCount32BitFloat >= 28)
        {
            for (int i = 0; i < ioCount32BitFloat; i++)
            {
                CS101_ASDU_addInformationObject(asdu32BitFloat, ioArray32BitFloat[i]);
                InformationObject_destroy(ioArray32BitFloat[i]);
            }

            IMasterConnection_sendASDU(connection, asdu32BitFloat);
            CS101_ASDU_destroy(asdu32BitFloat);

            ioCount32BitFloat = 0;

            asdu32BitFloat = CS101_ASDU_create(appLayerParameters, false, CS101_COT_INTERROGATED_BY_STATION, 0, ca, false, false);
        }
    }
    // Check if there are remaining parameters to send
    if (ioCount8BitUint > 0)
    {
        for (int i = 0; i < ioCount8BitUint; i++)
        {
            CS101_ASDU_addInformationObject(asdu8BitUint, ioArray8BitUint[i]);
            InformationObject_destroy(ioArray8BitUint[i]);
        }
        IMasterConnection_sendASDU(connection, asdu8BitUint);
        CS101_ASDU_destroy(asdu8BitUint);
    }
    if (ioCount16BitUint > 0)
    {
        for (int i = 0; i < ioCount16BitUint; i++)
        {
            CS101_ASDU_addInformationObject(asdu16BitUint, ioArray16BitUint[i]);
            InformationObject_destroy(ioArray16BitUint[i]);
        }
        IMasterConnection_sendASDU(connection, asdu16BitUint);
        CS101_ASDU_destroy(asdu16BitUint);
    }

    if (ioCount32BitUint > 0)
    {
        for (int i = 0; i < ioCount32BitUint; i++)
        {
            CS101_ASDU_addInformationObject(asdu32BitUint, ioArray32BitUint[i]);
            InformationObject_destroy(ioArray32BitUint[i]);
        }
        IMasterConnection_sendASDU(connection, asdu32BitUint);
        CS101_ASDU_destroy(asdu32BitUint);
    }

    if (ioCount32BitFloat > 0)
    {
        for (int i = 0; i < ioCount32BitFloat; i++)
        {
            CS101_ASDU_addInformationObject(asdu32BitFloat, ioArray32BitFloat[i]);
            InformationObject_destroy(ioArray32BitFloat[i]);
        }
        IMasterConnection_sendASDU(connection, asdu32BitFloat);
        CS101_ASDU_destroy(asdu32BitFloat);
    }
}

// Print the DI snapshot after insertion is complete
void print_snapshot(gpointer key, gpointer value, gpointer user_data)
{
    printf("Key: %s, Value: %d\n", (char *)key, GPOINTER_TO_INT(value));
}

static bool
interrogationHandler(void *parameter, IMasterConnection connection, CS101_ASDU asdu, uint8_t qoi)
{
    if (qoi == 20)
    {
        CS101_ASDU_setCA(asdu, ca);
        IMasterConnection_sendACT_CON(connection, asdu, false);

        CS101_ASDU newAsdu = CS101_ASDU_create(appLayerParameters, false, CS101_COT_INTERROGATED_BY_STATION, 0, ca, false, false);

        InformationObject io_array[MAX_IO_COUNT];
        int io_count = 0;

        // Iterate over DI snapshot hash table
        GHashTableIter outer_iter;
        gpointer outer_key, outer_value;
        g_hash_table_iter_init(&outer_iter, g_m_DI_SP_SNAPSHOT_hash);

        while (g_hash_table_iter_next(&outer_iter, &outer_key, &outer_value))
        {
            const char *section = (const char *)outer_key;
            GHashTable *di_snapshot = (GHashTable *)outer_value;

            GHashTableIter inner_iter;
            gpointer inner_key, inner_value;
            g_hash_table_iter_init(&inner_iter, di_snapshot);

            while (g_hash_table_iter_next(&inner_iter, &inner_key, &inner_value))
            {
                uint16_t ioa = GPOINTER_TO_UINT(inner_key);
                int state = GPOINTER_TO_INT(inner_value);

                if (io_count >= MAX_IO_COUNT)
                {
                    printf("Reached max IO count!\n");
                    break;
                }
                
                InformationObject io = (InformationObject)SinglePointInformation_create(NULL, ioa, state, IEC60870_QUALITY_GOOD);
                io_array[io_count++] = io;
            }
        }

        // Add to ASDU
        for (int i = 0; i < io_count; i++)
        {
            CS101_ASDU_addInformationObject(newAsdu, io_array[i]);
        }
        // Send the ASDU
        IMasterConnection_sendASDU(connection, newAsdu);
        printf("Successfully sent!\n");

        // Destroy the ASDU and all Information Objects in the array
        for (int i = 0; i < io_count; i++)
        {
            InformationObject_destroy(io_array[i]);
        }

        CS101_ASDU_destroy(newAsdu);

        // Measured value SNAP_SHOT hash
        // Call the function to handle the hash table
        processHashTable("modbus_RTU_CH1", g_m_M1_SNAPSHOT_hash, connection);
        processHashTable("modbus_RTU_CH2", g_m_M2_SNAPSHOT_hash, connection);
		//tcp// Use each slave’s snapshot hash
		for (int i = 0; i < g_slave_count; ++i) {
			if (g_modbus_tcp_devices[i].enabled) {
				processHashTable("modbus_TCP", 
				MB_TCP_SNAPSHOT_hash[i], connection);
			}
		}
		
        printf("All frames successfully sent!\n");

        CS101_ASDU_setCA(asdu, ca);
        IMasterConnection_sendACT_TERM(connection, asdu);
    }
    else
    {
        IMasterConnection_sendACT_CON(connection, asdu, true);
    }
    return true;
}

bool update_uart_relay_state(uint8_t dev_id, uint8_t relay_no, bool state, int uart_index)
{
    if (uart_index < 0 || uart_index >= DEV_COUNT) {
        DBG_DO("Invalid UART index: %d\n", uart_index);
        return false;
    }

    DBG_DO("Opening UART: %s (index %d)\n", devices[uart_index].uart_port, uart_index);
	
	int fd = io_uart_fd;  				      // Global pre-opened UART fd
    if (fd <= 0) {
        DBG_DI("Invalid UART FD for DevID=0x%02X\n", devices[uart_index].dev_id);
        return false;
    }

    uint8_t cmd[7];
    cmd[0] = START_BYTE;
    cmd[1] = dev_id;
    cmd[2] = CMD_WRITE;
    cmd[3] = relay_no;               // 1 to 10
    cmd[4] = state ? 1 : 0;          // ON or OFF
    cmd[5] = calculate_crc(cmd, 5);
    //cmd[6] = END_BYTE;
	DBG_DO("Sending CMD to UART %s: [START=0x%02X DEV_ID=0x%02X CMD=0x%02X RELAY=%d STATE=%d CRC=0x%02X]\n",
        devices[uart_index].uart_port, cmd[0], cmd[1], cmd[2], cmd[3], cmd[4], cmd[5]);

    bool result = (write(fd, cmd, 6) == 6);
    //close(fd);
	
	 if (!result)
        DBG_DO("UART write failed for relay %d\n", relay_no);
	
    return result;
}

static bool processDO_UART(
    const char* section_name,
    GKeyFile* ini,
    const char* do_name,
    InformationObject io,
    IMasterConnection connection,
    CS101_ASDU asdu)
{
	DBG_DO("Processing %s in section [%s]\n", do_name, section_name);
	
    gchar* sp_conf = g_key_file_get_string(ini, section_name, "do_sp_conf", NULL);
    if (!sp_conf) {
        DBG_DO("do_sp_conf missing in [%s]\n", section_name);
        return false;
    }

    gboolean found = FALSE;
    gchar **do_list = g_strsplit(sp_conf, ",", -1);
    for (int i = 0; do_list[i] != NULL; i++) {
        if (g_strcmp0(do_list[i], do_name) == 0) {
            found = TRUE;
            break;
        }
    }
    g_strfreev(do_list);
    g_free(sp_conf);

    if (!found) {
        DBG_DO("%s not found in do_sp_conf of [%s]\n", do_name, section_name);
        return false;
    }

    gchar* param = g_key_file_get_string(ini, section_name, do_name, NULL);
    if (!param) {
        DBG_DO("Missing parameter for %s in [%s]\n", do_name, section_name);
        return false;
    }

    gchar** values = g_strsplit(param, ",", -1);
    if (!values[0] || !values[1] || !values[2]) {
		DBG_DO("Invalid config format for %s in [%s]\n", do_name, section_name);
        g_strfreev(values);
        g_free(param);
        return false;
    }

    uint16_t ioa = atoi(values[0]);
    uint8_t sbo_flag = atoi(values[1]);
    uint8_t enable_flag = atoi(values[2]);
    g_strfreev(values);
    g_free(param);
	
	DBG_DO("Parsed: IOA=%u SBO=%d ENABLE=%d\n", ioa, sbo_flag, enable_flag);

    if (enable_flag == 0) return false;
    if (InformationObject_getObjectAddress(io) != ioa) {
        DBG_DO("IOA mismatch: expected %u, received %u\n", ioa, InformationObject_getObjectAddress(io));
        return false;
    }

    SingleCommand sc = (SingleCommand)io;
    uint8_t relay_no = atoi(&do_name[3]); // assumes "do_1" format
    uint8_t dev_id = 0x00;
    int uart_index = -1;

    for (int i = 0; i < DEV_COUNT; i++) {
        char expected_section[32];
        snprintf(expected_section, sizeof(expected_section), "MODULE_%02d", i + 1);
        if (g_strcmp0(expected_section, section_name) == 0) {
            dev_id = devices[i].dev_id;
            uart_index = i;
            break;
        }
    }

    if (uart_index < 0) {
        DBG_DO("UART index not found for [%s]\n", section_name);
        return false;
    }
	
	DBG_DO("Device ID: 0x%02X, UART index: %d, Relay: %d\n", dev_id, uart_index, relay_no);

    if (sbo_flag) {
		// SBO Mode
		if (SingleCommand_isSelect(sc)) {
			DBG_DO("SBO select received\n");
			select_flag = 1;
			SBO_session_active = true;
			previousTime = Hal_getTimeInMs();
		} else if (!SingleCommand_isSelect(sc) && select_flag) {
			DBG_DO("SBO execute received\n");
			select_flag = 0;

			if (SingleCommand_getState(sc)) {
				update_uart_relay_state(dev_id, relay_no, true, uart_index);  // drive LOW
				if (do_pulse) {
					DBG_DO("Pulse enabled: Sleeping %d ms\n", DO_pulse_duration);
					Thread_sleep(DO_pulse_duration);
					update_uart_relay_state(dev_id, relay_no, false, uart_index);  // release HIGH
				}
			} else {
				update_uart_relay_state(dev_id, relay_no, false, uart_index);  // release HIGH
			}
		}
	} else {
		// Direct Mode
		if (!SingleCommand_isSelect(sc)) {
			DBG_DO("Direct command received\n");
			if (SingleCommand_getState(sc)) {
				update_uart_relay_state(dev_id, relay_no, true, uart_index);  // drive LOW
				if (do_pulse) {
					DBG_DO("Pulse enabled: Sleeping %d ms\n", DO_pulse_duration);
					Thread_sleep(DO_pulse_duration);
					update_uart_relay_state(dev_id, relay_no, false, uart_index);  // release HIGH
				}
			} else {
				update_uart_relay_state(dev_id, relay_no, false, uart_index);  // release HIGH
			}
		}
	}

	return true;
}

static bool
asduHandler(void *parameter, IMasterConnection connection, CS101_ASDU asdu)
{
    if (CS101_ASDU_getTypeID(asdu) == C_SC_NA_1)
    {
		DBG_DO("ASDU received: Type = C_SC_NA_1\n");
        int asdu_conf = 0;

        if (CS101_ASDU_getCOT(asdu) == CS101_COT_ACTIVATION)
        {
            CS101_ASDU_setCA(asdu, ca);
            CS101_ASDU_setCOT(asdu, CS101_COT_ACTIVATION_CON);
            IMasterConnection_sendASDU(connection, asdu);

            InformationObject io = CS101_ASDU_getElement(asdu, 0);
            if (!io)
            {
				DBG_DO("ASDU element missing\n");
                return true;
            }

          	for (int i = 0; i < DEV_COUNT; i++) {
				char section[32];
				snprintf(section, sizeof(section), "MODULE_%02d", i + 1);

				if (!g_key_file_has_key(keyfile_do, section, "status", NULL)) continue;

					gchar* status = g_key_file_get_string(keyfile_do, section, "status", NULL);
					if (!status || g_strcmp0(status, "ENABLED") != 0) {
						g_free(status);
						continue;
					}
					g_free(status);

				for (int j = 1; j <= 10; j++) {
					char do_key[16];
					snprintf(do_key, sizeof(do_key), "do_%d", j);
					if (processDO_UART(section, keyfile_do, do_key, io, connection, asdu)) {
						// ✅ Relay processed successfully, stop further processing
						goto relay_done;
					}
				}
			}
			relay_done:
            asdu_conf = 1;

            // g_free(sp_conf);
			//g_key_file_free(keyfile_do);
            InformationObject_destroy(io);
        }
        else
        {
            CS101_ASDU_setCOT(asdu, CS101_COT_UNKNOWN_COT);
        }

        if (asdu_conf)
        {
            asdu_conf = 0;
            CS101_ASDU_setCA(asdu, ca);
            CS101_ASDU_setCOT(asdu, CS101_COT_ACTIVATION_TERMINATION);
            IMasterConnection_sendASDU(connection, asdu);
        }
        // If 'asdu' needs to be cleaned up, include this:
        // CS101_ASDU_destroy(asdu);
        return true;
    }

    return false;
}

static bool
connectionRequestHandler(void *parameter, const char *ipAddress)
{
    my_g_info("New connection from %s", ipAddress);
    new_client_flag = 1;

    gchar *l_p_iec104_ip_m1 = get_CONFIG_PARAMS_value("SOCKET_IP_PARAMS", "IP_1");
    gchar *l_p_iec104_ip_m2 = get_CONFIG_PARAMS_value("SOCKET_IP_PARAMS", "IP_2");
    gchar *l_p_iec104_ip_m3 = get_CONFIG_PARAMS_value("SOCKET_IP_PARAMS", "IP_3");
    gchar *l_p_iec104_ip_m4 = get_CONFIG_PARAMS_value("SOCKET_IP_PARAMS", "IP_4");
   
    if (strcmp(ipAddress, l_p_iec104_ip_m1) == 0)
    {
        printf("Accept connection SOCKET_IP_1\n");
        return true;
    }
    else if (strcmp(ipAddress, l_p_iec104_ip_m2) == 0)
    {
        printf("Accept connection SOCKET_IP_2\n");
        return true;
    }
    else if (strcmp(ipAddress, l_p_iec104_ip_m3) == 0)
    {
        printf("Accept connection SOCKET_IP_3\n");
        return true;
    }
    else if (strcmp(ipAddress, l_p_iec104_ip_m4) == 0)
    {
        printf("Accept connection SOCKET_IP_4\n");
        return true;
    }
    else
    {
        printf("Deny connection\n");
        return false;
    }
  
    return true;
}

//+MB

typedef struct {
    modbus_t *ctx;
    const char *de_gpio_name;  
} ModbusContextWrapper;

// Thread-local port index for custom RTS
__thread int thread_port_index = 0;  // GNU C extension for per-thread var

const char *de_pin_map[4] = {
    NULL,       // index 0 unused
    "P17_3",     // portIndex 1
    "P17_2",    // portIndex 2
    "P0_5"      // portIndex 3
};

void rz_custom_rts(modbus_t *ctx, int on) {
    const char *pin = de_pin_map[thread_port_index];
    if (!pin) {
        fprintf(stderr, "[RTS] ❌ Invalid pin for thread_port_index=%d\n", thread_port_index);
        return;
    }

    if (on) {
		//fprintf(stderr, "[RTS] Port %d TX → %s HIGH\n", thread_port_index, pin);
        simpleRZ_GPIOwrite(pin, 1);  	// TX
        usleep(100);					// delay before TX
    } else {
        tcdrain(modbus_get_socket(ctx));// flush TX
        simpleRZ_GPIOwrite(pin, 0);  	// RX
		//fprintf(stderr, "[RTS] Port %d RX ← %s LOW\n", thread_port_index, pin);
    }
}

modbus_t* twtm_open(const char *device, int baud, int data_bits, char parity, int stop_bit, int slave_address)
{
    modbus_t *ctx = modbus_new_rtu(device, baud, parity, data_bits, stop_bit);
    if (ctx == NULL)
    {
        // g_print("Failed to create Modbus context\n");
        // g_print("Error: %s\n", modbus_strerror(errno));
        return NULL;
    }

    if (modbus_set_slave(ctx, slave_address) != 0)
    {
        // g_print("Failed to set Modbus slave address\n");
        modbus_free(ctx);
        return NULL;
    }
	
	if (modbus_connect(ctx) == -1) {
        fprintf(stderr, "❌ modbus_connect failed: %s\n", modbus_strerror(errno));
        modbus_free(ctx);
        return NULL;
    }

    modbus_rtu_set_rts(ctx, MODBUS_RTU_RTS_UP);
    modbus_rtu_set_custom_rts(ctx, rz_custom_rts);

    return ctx;
}


// Function that simulates Modbus event

void *modbusEvent(void *args)
{
    // Modbus code here...
  
    int portIndex = *(int *)args;
	thread_port_index = portIndex;  // ✅ Set per-thread DE pin reference
	
	fprintf(stderr, "[THREAD] Thread started for portIndex=%d, DE pin=%s\n", portIndex, de_pin_map[portIndex]);

    //  Assuming you have separate hash tables for each serial port
    GHashTable *currentHashTable = NULL;
    if (portIndex == 1)
    {
        currentHashTable = g_m_M1_SNAPSHOT_hash;
    }
    else if (portIndex == 2)
    {
        currentHashTable = g_m_M2_SNAPSHOT_hash;
    }

    GKeyFile *keyfile;
    GKeyFileFlags flags;
    GError *error = NULL;

    // Initialize GLib's key file and specify the flags
    keyfile = g_key_file_new();
    flags = G_KEY_FILE_KEEP_COMMENTS | G_KEY_FILE_KEEP_TRANSLATIONS;

    // Load the configuration file
    if (!g_key_file_load_from_file(keyfile, "mb_config.ini", flags, &error))
    {
        g_error("Error reading mb_config.ini: %s", error->message);
        g_error_free(error);
        g_key_file_free(keyfile);
        return NULL;
    }

    int i = 0; // Declare and initialize i
    char portSectionName[32];
    sprintf(portSectionName, "Modbus_%d", portIndex);

    if (g_key_file_has_group(keyfile, portSectionName))
    {
        const char *serialPort;
        int baudRate, dataBits;
        const char *parity, *stopBit;
        int maxSlaveCount; // pkr

        serialPort = g_key_file_get_string(keyfile, portSectionName, "SerialPort", NULL);
        baudRate = g_key_file_get_integer(keyfile, portSectionName, "BaudRate", NULL);
        dataBits = g_key_file_get_integer(keyfile, portSectionName, "DataBits", NULL);
        parity = g_key_file_get_string(keyfile, portSectionName, "Parity", NULL);
        stopBit = g_key_file_get_string(keyfile, portSectionName, "StopBit", NULL);
        maxSlaveCount = g_key_file_get_integer(keyfile, portSectionName, "MaxSlaveCount", NULL);

        // Check if the serial port exists
        FILE *serialPortFile = fopen(serialPort, "r");
        if (serialPortFile == NULL)
        {
            fprintf(stderr, "SerialPort %s does not exist for %s\n", serialPort, portSectionName);
            // continue;
        }
        fclose(serialPortFile);

         printf("SerialPort: %s\n", serialPort);
         printf("BaudRate: %d\n", baudRate);
         printf("DataBits: %d\n", dataBits);
         printf("Parity: %s\n", parity);
         printf("StopBit: %s\n", stopBit);

        for (int sid = 1; sid <= maxSlaveCount; sid++)
        {
            char slaveSectionName[64];
            sprintf(slaveSectionName, "%s.SlaveAddress%d", portSectionName, sid);
            int slave_id;
            const char *accessToken;
            if (g_key_file_has_group(keyfile, slaveSectionName))
            {
                slave_id = g_key_file_get_integer(keyfile, slaveSectionName, "SID", NULL);
                accessToken = g_key_file_get_string(keyfile, slaveSectionName, "AccessToken", NULL);
                printf("Processing Slave: %s (SID: %d)\n", slaveSectionName, slave_id);

                // Parameters settings
                int paramIndex = 1; // Start with the first parameter

                // Create a Modbus context for this slave address
				modbus_t *ctx = twtm_open(serialPort, baudRate, dataBits, parity[0], atoi(stopBit), slave_id);
				if (!ctx) {
					fprintf(stderr, "❌ Could not open ctx for slave %02X\n", slave_id);
					continue;
				}
				
				fprintf(stderr, "[DEBUG] Opened Modbus ctx for Slave 0x%02X on Port %d\n", slave_id, portIndex);
				modbus_set_debug(ctx, TRUE); // show frame-level debug
				
                // JSON
                cJSON *portIndex = cJSON_CreateObject();
                cJSON_AddNumberToObject(portIndex, "SlaveID", slave_id);
                cJSON_AddStringToObject(portIndex, "PortSectionName", portSectionName);
                cJSON_AddStringToObject(portIndex, "AccessToken", accessToken);

                // Initialize separate ASDUs for each data type
                CS101_ASDU asdu8BitUint = CS101_ASDU_create(appLayerParameters, false, CS101_COT_SPONTANEOUS, 0, ca, false, false);
                CS101_ASDU asdu16BitUint = CS101_ASDU_create(appLayerParameters, false, CS101_COT_SPONTANEOUS, 0, ca, false, false);
                CS101_ASDU asdu32BitUint = CS101_ASDU_create(appLayerParameters, false, CS101_COT_SPONTANEOUS, 0, ca, false, false);
                CS101_ASDU asdu32BitFloat = CS101_ASDU_create(appLayerParameters, false, CS101_COT_SPONTANEOUS, 0, ca, false, false);

                // Initialize separate arrays for each data type
                InformationObject ioArray8BitUint[MAX_IO_COUNT];
                InformationObject ioArray16BitUint[MAX_IO_COUNT];
                InformationObject ioArray32BitUint[MAX_IO_COUNT];
                InformationObject ioArray32BitFloat[MAX_IO_COUNT];

                // Separate counters for each data type
                int ioCount8BitUint = 0;
                int ioCount16BitUint = 0;
                int ioCount32BitUint = 0;
                int ioCount32BitFloat = 0;

                InformationObject io;

                struct sCP56Time2a newTime;
                CP56Time2a_createFromMsTimestamp(&newTime, Hal_getTimeInMs());

                while (1)
                {
                    char paramKey[64];
                    sprintf(paramKey, "Param%d_Address", paramIndex);

                    // Check if the parameter exists in the INI file
                    if (!g_key_file_has_key(keyfile, slaveSectionName, paramKey, NULL))
                    {
                        // printf("No more parameters for Slave: %s (SID: %d)\n", slaveSectionName, slave_id);
                        break; // No more parameters, exit the loop
                    }

                    int address = g_key_file_get_integer(keyfile, slaveSectionName, paramKey, NULL);

                    // Get Function Code
                    char functionCodeKey[64];
                    sprintf(functionCodeKey, "Param%d_FunctionCode", paramIndex);
                    int functnCode = g_key_file_get_integer(keyfile, slaveSectionName, functionCodeKey, NULL);

                    char dataTypeKey[64];
                    sprintf(dataTypeKey, "Param%d_DataType", paramIndex);

                    const char *dataTypeStr = g_key_file_get_string(keyfile, slaveSectionName, dataTypeKey, NULL);
                    enum DataType dataType;

                    // Convert the data type string to the enum value
                    if (strcmp(dataTypeStr, "DT_8_BIT_UINT") == 0)
                    {
                        dataType = DT_8_BIT_UINT;
                    }
                    else if (strcmp(dataTypeStr, "DT_16_BIT_UINT_AB") == 0)
                    {
                        dataType = DT_16_BIT_UINT_AB;
                    }
                    else if (strcmp(dataTypeStr, "DT_16_BIT_UINT_BA") == 0)
                    {
                        dataType = DT_16_BIT_UINT_BA;
                    }
                    else if (strcmp(dataTypeStr, "DT_16_BIT_UINT_DA") == 0)
                    {
                        dataType = DT_16_BIT_UINT_DA;
                    }
                    else if (strcmp(dataTypeStr, "DT_32_BIT_UINT_ABCD") == 0)
                    {
                        dataType = DT_32_BIT_UINT_ABCD;
                    }
                    else if (strcmp(dataTypeStr, "DT_32_BIT_UINT_CDAB") == 0)
                    {
                        dataType = DT_32_BIT_UINT_CDAB;
                    }
                    else if (strcmp(dataTypeStr, "DT_32_BIT_UINT_BADC") == 0)
                    {
                        dataType = DT_32_BIT_UINT_BADC;
                    }
                    else if (strcmp(dataTypeStr, "DT_32_BIT_UINT_DCBA") == 0)
                    {
                        dataType = DT_32_BIT_UINT_DCBA;
                    }
                    else if (strcmp(dataTypeStr, "DT_32_BIT_FLOAT_ABCD_BIG_ENDIAN") == 0)
                    {
                        dataType = DT_32_BIT_FLOAT_ABCD_BIG_ENDIAN;
                    }
                    else if (strcmp(dataTypeStr, "DT_32_BIT_FLOAT_CDAB_MID_LITTLE_ENDIAN") == 0)
                    {
                        dataType = DT_32_BIT_FLOAT_CDAB_MID_LITTLE_ENDIAN;
                    }
                    else if (strcmp(dataTypeStr, "DT_32_BIT_FLOAT_BADC_MID_BIG_ENDIAN") == 0)
                    {
                        dataType = DT_32_BIT_FLOAT_BADC_MID_BIG_ENDIAN;
                    }
                    else if (strcmp(dataTypeStr, "DT_32_BIT_FLOAT_DCBA_LITTLE_ENDIAN") == 0)
                    {
                        dataType = DT_32_BIT_FLOAT_DCBA_LITTLE_ENDIAN;
                    }
                    else
                    {
                        fprintf(stderr, "Invalid data type in %s\n", slaveSectionName);
                        continue;
                    }

                    char endiannessKey[64];
                    sprintf(endiannessKey, "Param%d_Endianness", paramIndex);

                    const char *endianness = g_key_file_get_string(keyfile, slaveSectionName, endiannessKey, NULL);

                    char ioaKey[64];
                    sprintf(ioaKey, "Param%d_IOA", paramIndex);

                    int mioa = g_key_file_get_integer(keyfile, slaveSectionName, ioaKey, NULL);

                    // Create a key for the GHashTable using "M_i" format
                    char key[10];
                    snprintf(key, sizeof(key), "M_%d", i + 1);
                    i++;
                    // printf("Key: %s\n", key); // Print the key

                    char fieldNameKey[64];
                    sprintf(fieldNameKey, "Param%d_FieldName", paramIndex);

                    const char *l_s_fieldName = g_key_file_get_string(keyfile, slaveSectionName, fieldNameKey, NULL);

                    // Debug print statements
                    // printf("Parameter Key: %s\n", paramKey);
                    // printf("Parameter Address: %d\n", address);
                    // printf("Parameter FunctionCode: %d\n", functnCode);
                    // printf("Data Type: %s\n", dataTypeStr);
                    // printf("Endianness: %s\n", endianness);
                    // printf("Parameter IOA: %d\n", mioa);
                    // printf("FieldName: %s\n", l_s_fieldName);

                    // Create a ModbusData structure to store the data
                    ModbusData modbusData;

                    // Fill in the data structure with relevant information
                    modbusData.address = mioa;
                    modbusData.functionCode = functnCode; // Assign the function code
                    modbusData.data_type = dataType;      // Assign the appropriate data type
                    modbusData.fieldName = (char *)l_s_fieldName;

                    switch (dataType)
                    {
                    case DT_8_BIT_UINT: {
                        // Use the readBit function to read binary (bit) data based on function code
                        uint8_t bitVal = 0;
						readBit(ctx, address, modbusData.functionCode, &bitVal, slaveSectionName);
						modbusData.data.uint8_value = bitVal;// Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, key);

                            if (old_modbus_data->data.uint8_value != modbusData.data.uint8_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (FLOAT). Old value: %.2f, New value: %.2f\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.uint16_value, modbusData.data.uint16_value);
                                io = (InformationObject)
                                    SinglePointWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint8_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray8BitUint[ioCount8BitUint] = io;
                                ioCount8BitUint++;
                            }
                        }
                        break;
					}
                    case DT_16_BIT_UINT_AB: {
						uint16_t regVal = 0;
						read16BitUintAB(ctx, address, modbusData.functionCode, &regVal, slaveSectionName);
						modbusData.data.uint16_value = regVal;
                        // Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, key);

                            if (old_modbus_data->data.uint16_value != modbusData.data.uint16_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (FLOAT). Old value: %.2f, New value: %.2f\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.uint16_value, modbusData.data.uint16_value);
                                io = (InformationObject)
                                    MeasuredValueScaledWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint16_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray16BitUint[ioCount16BitUint] = io;
                                ioCount16BitUint++;
                            }
                        }
                        break;
					}
                    case DT_16_BIT_UINT_BA: {
                        uint16_t regVal = 0;
						read16BitUintBA(ctx, address, &regVal, slaveSectionName);
						modbusData.data.uint16_value = regVal;
                        //  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, key);

                            if (old_modbus_data->data.uint16_value != modbusData.data.uint16_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (FLOAT). Old value: %.2f, New value: %.2f\n",
                                //  old_modbus_data -> address, old_modbus_data -> data.uint16_value, modbusData.data.uint16_value);
                                io = (InformationObject)MeasuredValueScaledWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint16_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray16BitUint[ioCount16BitUint] = io;
                                ioCount16BitUint++;
                            }
                        }
                        break;
					}
                    case DT_16_BIT_UINT_DA: {
                        uint16_t regVal = 0;
						read16BitUintAB(ctx, address, modbusData.functionCode, &regVal, slaveSectionName);
						modbusData.data.uint16_value = regVal;
                        // Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, key);

                            // mqtt
                            if (config.mqtt_pub_flag == 1)
                            {
                                // publish_boolean_data(mosq, old_modbus_data -> address, modbusData.data.uint16_value, "DAC");
                                cJSON_AddNumberToObject(portIndex, modbusData.fieldName, modbusData.data.uint16_value);
                                pub = true;
                            }

                            if (old_modbus_data->data.uint16_value != modbusData.data.uint16_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (FLOAT). Old value: %.2f, New value: %.2f\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.uint16_value, modbusData.data.uint16_value);

                                io = (InformationObject)
                                    SinglePointWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint16_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray16BitUint[ioCount16BitUint] = io;
                                ioCount16BitUint++;
                            }
                        }
                        break;
					}
                    case DT_32_BIT_UINT_ABCD: {
                        uint32_t val = 0;
						read32BitUintABCD(ctx, address, modbusData.functionCode, &val, slaveSectionName);
						modbusData.data.uint32_value = val;
                        //  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, key);

                            if (old_modbus_data->data.uint32_value != modbusData.data.uint32_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (UINT32). Old value: %u, New value: %u\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.uint32_value, modbusData.data.uint32_value);
                                io = (InformationObject)
                                    MeasuredValueScaledWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint32_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray32BitUint[ioCount32BitUint] = io;
                                ioCount32BitUint++;
                            }
                        }
                        break;
					}
                    case DT_32_BIT_UINT_CDAB: {
                        uint32_t val = 0;
						read32BitUintCDAB(ctx, address, modbusData.functionCode, &val, slaveSectionName);
						modbusData.data.uint32_value = val;
                        //  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, key);

                            if (old_modbus_data->data.uint32_value != modbusData.data.uint32_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (UINT32). Old value: %u, New value: %u\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.uint32_value, modbusData.data.uint32_value);
                                io = (InformationObject) 
                                    MeasuredValueScaledWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint32_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray32BitUint[ioCount32BitUint] = io;
                                ioCount32BitUint++;
                            }
                        }
                        break;
					}
                    case DT_32_BIT_UINT_BADC: {
                        uint32_t val = 0;
						read32BitUintBADC(ctx, address, modbusData.functionCode, &val, slaveSectionName);
						modbusData.data.uint32_value = val;
						//  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, key);

                            if (old_modbus_data->data.uint32_value != modbusData.data.uint32_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (UINT32). Old value: %u, New value: %u\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.uint32_value, modbusData.data.uint32_value);
                                io = (InformationObject) 
                                    MeasuredValueScaledWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint32_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray32BitUint[ioCount32BitUint] = io;
                                ioCount32BitUint++;
                            }
                        }
                        break;
					}
                    case DT_32_BIT_UINT_DCBA: {
                        uint32_t val = 0;
						read32BitUintDCBA(ctx, address, modbusData.functionCode, &val, slaveSectionName);
						modbusData.data.uint32_value = val;
						//  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, key);

                            if (old_modbus_data->data.uint32_value != modbusData.data.uint32_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (UINT32). Old value: %u, New value: %u\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.uint32_value, modbusData.data.uint32_value);
                                io = (InformationObject) 
                                    MeasuredValueScaledWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint32_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray32BitUint[ioCount32BitUint] = io;
                                ioCount32BitUint++;
                            }
                        }
                        break;
					}
                    case DT_32_BIT_FLOAT_ABCD_BIG_ENDIAN: {
                        float fval = 0.0f;
						read32BitFloatABCD(ctx, address, modbusData.functionCode, &fval, slaveSectionName);
						modbusData.data.float_value = fval;
						// Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, key);
                            // mqtt
                            if (config.mqtt_pub_flag == 1)
                            {
                                cJSON_AddNumberToObject(portIndex, modbusData.fieldName, modbusData.data.float_value);
                                pub = true;
                            }
                            // Compare the old and new float values
                            if (old_modbus_data->data.float_value != modbusData.data.float_value)
                            {
                                io = (InformationObject)MeasuredValueShort_create(NULL, old_modbus_data->address, modbusData.data.float_value, IEC60870_QUALITY_GOOD);
                                ioArray32BitFloat[ioCount32BitFloat] = io;
                                ioCount32BitFloat++;
                            }
                        }
                        break;
					}
                    case DT_32_BIT_FLOAT_CDAB_MID_LITTLE_ENDIAN: {
                        float fval = 0.0f;
                        read32BitFloatCDAB(ctx, address, modbusData.functionCode, &fval, slaveSectionName);
						modbusData.data.float_value = fval;
						//  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, key);
                            if (config.mqtt_pub_flag == 1)
                            {
                                cJSON_AddNumberToObject(portIndex, modbusData.fieldName, modbusData.data.float_value);
                                pub = true;
                            }
                            // Compare the old and new float values
                            if (old_modbus_data->data.float_value != modbusData.data.float_value)
                            {
                                io = (InformationObject)MeasuredValueShort_create(NULL, old_modbus_data->address, modbusData.data.float_value, IEC60870_QUALITY_GOOD);
                                ioArray32BitFloat[ioCount32BitFloat] = io;
                                ioCount32BitFloat++;

                                // Print debug message
                                printf("Detected change: %.2f -> %.2f (Outside Dead-band)\n", old_modbus_data->data.float_value, modbusData.data.float_value);
                                //}
                            }
                        }
                        break;
					}
                    case DT_32_BIT_FLOAT_BADC_MID_BIG_ENDIAN: {
                        float fval = 0.0f;
						read32BitFloatBADC(ctx, address, modbusData.functionCode, &fval, slaveSectionName);
						modbusData.data.float_value = fval;
						//  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, key);

                            // Compare the old and new float values
                            if (old_modbus_data->data.float_value != modbusData.data.float_value)
                            {
                                // Check if the new value is outside the dead-band
                                if (isOutsideDeadband(modbusData.data.float_value, old_modbus_data->data.float_value, EXCEPTION_THRESHOLD_PERCENT))
                                {
                                    // Create a MeasuredValueShort object with the new value
                                    io = (InformationObject)MeasuredValueShort_create(NULL, old_modbus_data->address, modbusData.data.float_value, IEC60870_QUALITY_GOOD);
                                    ioArray32BitFloat[ioCount32BitFloat] = io;
                                    ioCount32BitFloat++;

                                    // Print debug message
                                    printf("Detected change: %.2f -> %.2f (Outside Dead-band)\n", old_modbus_data->data.float_value, modbusData.data.float_value);
                                }
                            }
                        }
                        break;
					}
                    case DT_32_BIT_FLOAT_DCBA_LITTLE_ENDIAN: {
                        float fval = 0.0f;
						read32BitFloatDCBA(ctx, address, modbusData.functionCode, &fval, slaveSectionName);
						modbusData.data.float_value = fval;
						//  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, key);

                            if (old_modbus_data->data.float_value != modbusData.data.float_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (FLOAT). Old value: %.2f, New value: %.2f\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.float_value, modbusData.data.float_value);
                                io = (InformationObject)MeasuredValueShort_create(NULL, old_modbus_data->address, modbusData.data.float_value, IEC60870_QUALITY_GOOD);
                                ioArray32BitFloat[ioCount32BitFloat] = io;
                                ioCount32BitFloat++;
                            }
                        }
                        break;
					}
                    default:
                        fprintf(stderr, "Invalid data type in %s\n", slaveSectionName);
                        break;
                    }
                    // Call g_hash_table_insert() on the basis of the success flag in above switch case statement
                    // Insert the ModbusData structure into the GHashTable
                    g_hash_table_insert(currentHashTable, g_strdup(key), g_memdup(&modbusData, sizeof(ModbusData)));
                    // Add this line to print paramIndex
                    // printf("paramIndex: %d\n", paramIndex);
                    paramIndex++;                      // Move to the next parameter
                                                       
                    usleep(thread_sleep_in_micro_sec); // 100ms
                }

                // jsonSnapshot
                // char *jsonString = cJSON_Print(jsonSnapshot);
                // printf("JSON Snapshot for Slave %d: %s\n", slave_id, jsonString);
                // free(jsonString);
                // cJSON_Delete(jsonSnapshot);
                // char *jsonString = cJSON_Print(jsonSnapshot);

                // mqtt
                if (pub)
                {
                    // char *jsonString = cJSON_Print(portIndex);
                    // printf("JSON Snapshot for Slave %d: %s\n", slave_id, jsonString);
                    char *json_string = cJSON_Print(portIndex);
                    if (json_string)
                    {
                        printf("JSON Snapshot for Slave %d: %s\n", slave_id, json_string);
                    }

                    pub = false;                 
                    publish_json_snapshot(mosq, portIndex);
                    cJSON_free(json_string);
                    cJSON_Delete(portIndex);
            
                }

                if (ioCount8BitUint > 0)
                {
                    for (int i = 0; i < ioCount8BitUint; i++)
                    {
                        CS101_ASDU_addInformationObject(asdu8BitUint, ioArray8BitUint[i]);
                        InformationObject_destroy(ioArray8BitUint[i]);
                    }

                    CS104_Slave_enqueueASDU(slave, asdu8BitUint);
                    CS101_ASDU_destroy(asdu8BitUint);
                }

                if (ioCount16BitUint > 0)
                {
                    // Send the ASDU for 16-bit Uint and reset counters
                    for (int i = 0; i < ioCount16BitUint; i++)
                    {
                        CS101_ASDU_addInformationObject(asdu16BitUint, ioArray16BitUint[i]);
                        InformationObject_destroy(ioArray16BitUint[i]);
                    }

                    CS104_Slave_enqueueASDU(slave, asdu16BitUint);
                    CS101_ASDU_destroy(asdu16BitUint);
                }

                if (ioCount32BitUint > 0)
                {
                    // Send the ASDU for 32-bit Uint and reset counters
                    for (int i = 0; i < ioCount32BitUint; i++)
                    {
                        CS101_ASDU_addInformationObject(asdu32BitUint, ioArray32BitUint[i]);
                        InformationObject_destroy(ioArray32BitUint[i]);
                    }

                    CS104_Slave_enqueueASDU(slave, asdu32BitUint);
                    CS101_ASDU_destroy(asdu32BitUint);
                }

                if (ioCount32BitFloat > 0)
                {
                    for (int i = 0; i < ioCount32BitFloat; i++)
                    {
                        CS101_ASDU_addInformationObject(asdu32BitFloat, ioArray32BitFloat[i]);
                        InformationObject_destroy(ioArray32BitFloat[i]);
                    }

                    CS104_Slave_enqueueASDU(slave, asdu32BitFloat);
                    CS101_ASDU_destroy(asdu32BitFloat);
                }

                // Close and free the Modbus context for this slave address
                modbus_close((modbus_t *)ctx);
                modbus_free((modbus_t *)ctx);
            }
            else
            {
                // printf("No configuration found for Slave: %s (SID: %d)\n", slaveSectionName, slave_id);
            }
        }
    }
    // printf("Thread finished\n");

    // Free the GLib key file
    g_key_file_free(keyfile);
    mb_ready = 1;
    arr[portIndex - 1] = 0;
    printf("Modbus event processing completed for channel %d\n", portIndex);
    free(args);
    pthread_exit(NULL);
    return NULL; // Exit the thread after running the Modbus code once
}

enum ConnectionStatus
{
    DISCONNECTED,
    CONNECTED
};

enum ConnectionStatus socketStatus = DISCONNECTED;

static void
CS104SlaveConnectionsEventHandler(void *parameter, IMasterConnection connection, CS104_PeerConnectionEvent event)
{
    char ipAddrBuf[100];
    ipAddrBuf[0] = 0;
    gchar *l_p_iec104_ip_m1 = get_CONFIG_PARAMS_value("SOCKET_IP_PARAMS", "IP_1");
    gchar *l_p_iec104_ip_m2 = get_CONFIG_PARAMS_value("SOCKET_IP_PARAMS", "IP_2");
    gchar *l_p_iec104_ip_m3 = get_CONFIG_PARAMS_value("SOCKET_IP_PARAMS", "IP_3");
    gchar *l_p_iec104_ip_m4 = get_CONFIG_PARAMS_value("SOCKET_IP_PARAMS", "IP_4");

    IMasterConnection_getPeerAddress(connection, ipAddrBuf, 100);
    // printf("Peer IP Address: %s\n", ipAddrBuf);

    // Tokenize the string based on ":"
    char *token = strtok(ipAddrBuf, ":");

    // The first token contains the IP address
    if (token != NULL)
    {
        // printf("Peer IP Address: %s\n", token);
    }
    else
    {
        printf("IP Address not found.\n");
        return;
    }

    if (event == CS104_CON_EVENT_CONNECTION_OPENED || event == CS104_CON_EVENT_ACTIVATED)
    {
        // Connection established
        socketStatus = CONNECTED;
        printf("******************Master CONNECTED************\n");
        printf("Master IP Address: %s\n", token);
        if (strcmp(token, l_p_iec104_ip_m1) == 0)
        {
            printf("M1 connection SOCKET_IP_1\n");
            m1_connected();
        }
        else if (strcmp(token, l_p_iec104_ip_m2) == 0)
        {
            printf("M2 connection SOCKET_IP_2\n");
            m2_connected();
        }
        else if (strcmp(token, l_p_iec104_ip_m3) == 0)
        {
            printf("M3 connection SOCKET_IP_3\n");
            m3_connected();
        }
        else if (strcmp(token, l_p_iec104_ip_m4) == 0)
        {
            printf("M4 connection SOCKET_IP_4\n");
            m4_connected();
        }
    }
    else if (event == CS104_CON_EVENT_CONNECTION_CLOSED || event == CS104_CON_EVENT_DEACTIVATED)
    {
        // Connection closed
        socketStatus = DISCONNECTED;
        printf("------------------Master DISCONNECTED----------\n");
        printf("Master IP Address: %s\n", token);
        if (strcmp(token, l_p_iec104_ip_m1) == 0)
        {
            printf("M1 connection SOCKET_IP_1\n");
            m1_disconnected();
        }
        else if (strcmp(token, l_p_iec104_ip_m2) == 0)
        {
            printf("M2 connection SOCKET_IP_2\n");
            m2_disconnected();
        }
        else if (strcmp(token, l_p_iec104_ip_m3) == 0)
        {
            printf("M3 connection SOCKET_IP_3\n");
            m3_disconnected();
        }
        else if (strcmp(token, l_p_iec104_ip_m4) == 0)
        {
            printf("M4 connection SOCKET_IP_4\n");
            m4_disconnected();
        }
    }
}

void process_pin_state_change(DeviceConfig* dev, int pin, int current_state, int last_state) 
{
  if (current_state != last_state)
   {
	DBG_DI("Entered process_pin_state_change for DevID=0x%02X, UART_IDX=%d, pin=%d\n", 
       dev->dev_id, dev->uart_index, pin);
    char section[32];
  
	snprintf(section, sizeof(section), "MODULE_%02d", dev->uart_index);  //MODULE_01
	//snprintf(section, sizeof(section), "MODULE_%02d", dev->uart_index+1);  //MODULE_00+1
    gchar *di_sp_conf = get_CONFIG_PARAMS_value_di(section, "di_sp_conf");
    if (!di_sp_conf) {
        printf("[WARN] Missing di_sp_conf in section [%s]\n", section);
        return;
    }

    char pin_key[16];
    snprintf(pin_key, sizeof(pin_key), "di_%d", pin + 1);

    DBG_DI("Checking %s in section [%s]\n", pin_key, section);

    gchar *entry = get_CONFIG_PARAMS_value_di(section, pin_key);
    if (!entry) {
        printf("[WARN] Key %s not found in section [%s]\n", pin_key, section);
        g_free(di_sp_conf);
        return;
    }

    int ioa = 0, timeflag = 0, enabled = 0;
    if (sscanf(entry, "%d,%d,%d", &ioa, &timeflag, &enabled) != 3) {
        printf("[WARN] Invalid format for key %s in section [%s]: %s\n", pin_key, section, entry);
        g_free(entry);
        g_free(di_sp_conf);
        return;
    }

    g_free(entry);

    if (!enabled) {
        printf("[DEBUG] %s in section [%s] is DISABLED\n", pin_key, section);
        g_free(di_sp_conf);
        return;
    }

    struct sCP56Time2a newTime;
    CP56Time2a_createFromMsTimestamp(&newTime, Hal_getTimeInMs());

    // === Update Nested HashTable ===
    GHashTable* dev_snapshot = g_hash_table_lookup(g_m_DI_SP_SNAPSHOT_hash, section);
    if (!dev_snapshot) {
        dev_snapshot = g_hash_table_new(g_direct_hash, g_direct_equal);
        g_hash_table_insert(g_m_DI_SP_SNAPSHOT_hash, g_strdup(section), dev_snapshot);
    }

    g_hash_table_insert(dev_snapshot, GUINT_TO_POINTER(ioa), GINT_TO_POINTER(current_state));

    CS101_ASDU newAsdu = CS101_ASDU_create(appLayerParameters, false, CS101_COT_SPONTANEOUS, 0, ca, false, false);
    InformationObject io;

    if (current_state) {
        io = (timeflag)
             ? (InformationObject)SinglePointWithCP56Time2a_create(NULL, ioa, true, IEC60870_QUALITY_GOOD, &newTime)
             : (InformationObject)SinglePointInformation_create(NULL, ioa, true, IEC60870_QUALITY_GOOD);
			 
			 // mqtt
                if (config.mqtt_pub_flag == 1)
                {
                    publish_boolean_data(mosq, ioa, true, pin_key);
                }
				
    } else {
        io = (timeflag)
             ? (InformationObject)SinglePointWithCP56Time2a_create(NULL, ioa, false, IEC60870_QUALITY_GOOD, &newTime)
             : (InformationObject)SinglePointInformation_create(NULL, ioa, false, IEC60870_QUALITY_GOOD);
			 
			 // mqtt
               if (config.mqtt_pub_flag == 1)
                {
                    publish_boolean_data(mosq, ioa, false, pin_key);
                }
    }

    CS101_ASDU_addInformationObject(newAsdu, io);
    InformationObject_destroy(io);
    CS104_Slave_enqueueASDU(slave, newAsdu);
    CS101_ASDU_destroy(newAsdu);

    printf("\033[1;32m[INFO]\033[0m Enqueued IEC104 ASDU for [%s] IOA=%d, State=%d\n", section, ioa, current_state);

    g_free(di_sp_conf);
   }	
}

void poll_all_DI_once()
{
    // Top-level snapshot hash table: section name → per-module snapshot
    g_m_DI_SP_SNAPSHOT_hash = g_hash_table_new(g_str_hash, g_str_equal);

    // Open UART only once (assuming all DI modules share the same UART port)
    int fd = open_uart(devices[0].uart_port);
    if (fd < 0) {
        DBG_DI("Failed to open UART port %s\n", devices[0].uart_port);
        return;
    }

    for (int i = 0; i < DEV_COUNT; i++)
    {
        char section[32];
        snprintf(section, sizeof(section), "MODULE_%02d", i + 1);

        // Skip if not a DI device
		if (devices[i].dev_type != 0x01)
            continue;

        // Load "status" and "devicetype" keys from the INI
        gchar *status = get_CONFIG_PARAMS_value_di(section, "status");
        gchar *dev_type = get_CONFIG_PARAMS_value_di(section, "devicetype");

        if (!status || g_ascii_strcasecmp(status, "ENABLED") != 0 ||
            !dev_type || g_ascii_strcasecmp(dev_type, "DI") != 0)
        {
            g_free(status);
            g_free(dev_type);
            continue;
        }

        g_free(status);
        g_free(dev_type);

        // Load the list of DI signals to poll from ini (comma-separated)
        gchar *di_sp_conf = get_CONFIG_PARAMS_value_di(section, "di_sp_conf");
        if (!di_sp_conf)
            continue;

        // Send poll command
        send_cmd(fd, devices[i].dev_id, CMD_READ);

        uint8_t resp[7];
        if (read_response_poll(fd, resp, 7, 100) != 7 ||
            resp[0] != START_BYTE ||
            resp[1] != devices[i].dev_id ||
            resp[2] != CMD_READ ||
            resp[3] != 2 ||
            calculate_crc(resp, 6) != resp[6])
        {
            DBG_DI("Invalid DI response on DevID=0x%02X (UART %s)\n", devices[i].dev_id, devices[i].uart_port);
            g_free(di_sp_conf);
            continue;
        }

        uint16_t current_state_di = (resp[4] << 8) | resp[5];
        current_state_di = ~current_state_di;  // 👈 Invert all bits due to logic level inversion
        printf("\033[1;32m[INFO]\033[0m DevID=0x%02X DI=0x%04X\n", devices[i].dev_id, current_state_di);

        // Create snapshot table for this module: IOA → state
        GHashTable *di_channel_snapshot = g_hash_table_new(g_direct_hash, g_direct_equal);

        // Parse each DI entry name from di_sp_conf
        char *token, *save_ptr;
        char *conf_copy = g_strdup(di_sp_conf);

        for (token = strtok_r(conf_copy, ",", &save_ptr); token != NULL; token = strtok_r(NULL, ",", &save_ptr))
        {
            gchar *entry = get_CONFIG_PARAMS_value_di(section, token);
            if (!entry)
                continue;

            int ioa, ts_flag, en_flag;
            if (sscanf(entry, "%d,%d,%d", &ioa, &ts_flag, &en_flag) != 3 || en_flag != 1) {
                g_free(entry);
                continue;
            }
            g_free(entry);

            int di_index = atoi(token + 3); // Convert "di_5" → 5
            if (di_index < 1 || di_index > 16)
                continue;

            int state = (current_state_di & (1 << (di_index - 1))) ? 1 : 0;
            g_hash_table_insert(di_channel_snapshot, GINT_TO_POINTER(ioa), GINT_TO_POINTER(state));
        }

        // Store the per-module snapshot in the global snapshot hash
        g_hash_table_insert(g_m_DI_SP_SNAPSHOT_hash, g_strdup(section), di_channel_snapshot);

        g_free(conf_copy);
        g_free(di_sp_conf);
        usleep(20000); // slight delay between module polling
    }

    close(fd); // Close UART only once at the end
}

void print_DI_snapshot()
{
    GHashTableIter outer_iter;
    gpointer section_key, channel_snapshot;

    g_hash_table_iter_init(&outer_iter, g_m_DI_SP_SNAPSHOT_hash);

    while (g_hash_table_iter_next(&outer_iter, &section_key, &channel_snapshot))
    {
        printf("Section: %s\n", (char *)section_key);

        GHashTable *snapshot = (GHashTable *)channel_snapshot;
        GHashTableIter inner_iter;
        gpointer ioa_ptr, state_ptr;

        g_hash_table_iter_init(&inner_iter, snapshot);
        while (g_hash_table_iter_next(&inner_iter, &ioa_ptr, &state_ptr))
        {
            int ioa = GPOINTER_TO_INT(ioa_ptr);
            int state = GPOINTER_TO_INT(state_ptr);
            printf("  IOA: %d => State: %d\n", ioa, state);
        }
    }
}

void open_io_uart() {
    io_uart_fd = open_uart(devices[0].uart_port);
    if (io_uart_fd < 0) {
        fprintf(stderr, "[ERROR] Cannot open UART %s\n", devices[0].uart_port);
        exit(EXIT_FAILURE);  // or handle gracefully
    }
    DBG_PRINTF("[INFO] Opened shared UART %s (fd=%d)\n", devices[0].uart_port, io_uart_fd);
}

void flush_uart_rx(int fd) {
    tcflush(fd, TCIFLUSH);  // flush data received but not read
}


void* gpio_uart_monitor(void* arg) {
    DeviceConfig* dev = (DeviceConfig*)arg;
    DBG_DI("[GPIO MONITOR] Started thread for %s (DevID=0x%02X)\n", dev->gpio_name, dev->dev_id);

    int debounce_delay_us = 100000; 				  // 100 ms debounce
    uint16_t last_state_di = 0x0000;

    simpleRZ_GPIOset(dev->gpio_name, 1); 			  // Set as input

    while (1) {
        int di_state = simpleRZ_GPIOread(dev->gpio_name);

        if (di_state == 0) { 					   	  // Falling edge detected
            usleep(debounce_delay_us);
            if (simpleRZ_GPIOread(dev->gpio_name) != 0) continue;

            printf("\033[1;33m[GPIO]\033[0m INT detected on %s\n", dev->gpio_name);

            int fd = io_uart_fd;  				      // Global pre-opened UART fd
            if (fd <= 0) {
                DBG_DI("Invalid UART FD for DevID=0x%02X\n", dev->dev_id);
                continue;
            }

            // Lock UART for exclusive access
            pthread_mutex_lock(&io_uart_mutex);       // 🔒 Lock before UART access

			flush_uart_rx(fd);                        // 🧹 Flush any junk in RX buffer

            send_cmd(fd, dev->dev_id, CMD_READ);

            uint8_t resp[7];
            bool valid = (read_response_poll(fd, resp, 7, 100) == 7 &&
                          resp[0] == START_BYTE &&
                          resp[1] == dev->dev_id &&
                          resp[2] == CMD_READ &&
                          resp[3] == 2 &&
                          calculate_crc(resp, 6) == resp[6]);

            pthread_mutex_unlock(&io_uart_mutex);      // 🔓 Always unlock after UART use

            if (valid) {
                uint16_t current_state_di = (resp[4] << 8) | resp[5];
				current_state_di = ~current_state_di;  // 👈 Invert all bits
                printf("\033[1;32m[INFO]\033[0m %s DevID=%d DI=0x%04X\n",
                       dev->uart_port, dev->dev_id, current_state_di);

                // Binary debug
                printf("Bits: ");
                for (int bit = 15; bit >= 0; bit--) {
                    printf("%d", (current_state_di >> bit) & 1);
                    if (bit % 4 == 0) printf(" ");
                }
                printf("\n");

                for (int pin = 0; pin < 16; pin++) {
                    int current = (current_state_di >> pin) & 1;
                    int last = (last_state_di >> pin) & 1;
                    process_pin_state_change(dev, pin, current, last);
                }

                last_state_di = current_state_di;
            } else {
                DBG_DI("Invalid DI response on %s\n", dev->uart_port);
            }

            usleep(POLLING_DELAY); 					   // Delay before next poll
        }
    }
    return NULL;
}

void start_gpio_threads() {
    pthread_t threads[DEV_COUNT];

    for (int i = 0; i < DEV_COUNT; i++) {
        DBG_PRINTF("Checking device index %d: dev_id=0x%02X, type=%d, gpio=%s\n", 
            i, devices[i].dev_id, devices[i].dev_type, devices[i].gpio_name);

        if (devices[i].dev_type == 0x01 &&  // DI type
            //devices[i].dev_id != 0 &&     // As skipping dev_id = 0x00;
            devices[i].gpio_name[0] != '\0') {

            int ret = pthread_create(&threads[i], NULL, gpio_uart_monitor, (void*)&devices[i]);
            if (ret != 0) {
                fprintf(stderr, "[ERROR] Failed to create thread for %s (devID=0x%02X): %s\n",
                        devices[i].gpio_name, devices[i].dev_id, strerror(ret));
            } else {
                DBG_PRINTF("[INFO] Thread started for %s (devID=0x%02X)\n",
                        devices[i].gpio_name, devices[i].dev_id);
            }
        } else {
            DBG_PRINTF("[SKIP] Device index %d: Not a DI or invalid config\n", i);
        }
    }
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
        param->data_type = parse_data_type(dtype_str);
        g_free(dtype_str);

        snprintf(key_name, sizeof(key_name), "%sendianness", key_prefix);
        char* endianness = g_key_file_get_string(key_file, section, key_name, NULL);
        //strncpy(param->endianness, endianness, sizeof(param->endianness));
        
		strncpy(param->endianness, endianness, sizeof(param->endianness) - 1);
		param->endianness[sizeof(param->endianness) - 1] = '\0';
		g_free(endianness);

        snprintf(key_name, sizeof(key_name), "%sioa", key_prefix);
        param->ioa = g_key_file_get_integer(key_file, section, key_name, NULL);

        snprintf(key_name, sizeof(key_name), "%sfieldname", key_prefix);
        char* fieldname = g_key_file_get_string(key_file, section, key_name, NULL);
        //strncpy(param->fieldname, fieldname, sizeof(param->fieldname));
		
		strncpy(param->fieldname, fieldname, sizeof(param->fieldname) - 1);
		param->fieldname[sizeof(param->fieldname) - 1] = '\0';
        g_free(fieldname);

        dev->param_count++;
    }
}

void print_modbus_tcp_device_info(const ModbusTCPDevice* dev)
{
    DBG_MB_TCP("Loaded Modbus TCP Device:\n");
    DBG_MB_TCP("  Section     : %s\n", dev->section);
    DBG_MB_TCP("  IP          : %s\n", dev->ip);
    DBG_MB_TCP("  Port        : %d\n", dev->port);
    DBG_MB_TCP("  Unit ID     : %d\n", dev->unit_id);
    DBG_MB_TCP("  AccessToken : %s\n", dev->accesstoken);
    DBG_MB_TCP("  Params      : %d configured\n", dev->param_count);

    for (int i = 0; i < dev->param_count; ++i)
    {
        const ModbusParam* param = &dev->params[i];

        DBG_MB_TCP("    Param[%d]: Addr=%d, FC=%d, IOA=%d, Type=%d, Endian=%s, Field=%s\n",
                   i + 1,
                   param->address,
                   param->function_code,
                   param->ioa,
                   param->data_type,
                   param->endianness,
                   param->fieldname);
    }
}

void load_modbus_tcp_devices(const char* ini_file_path)
{
    //GKeyFile* key_file = g_key_file_new();
	g_tcp_key_file = g_key_file_new();
    GError* error = NULL;

    if (!g_key_file_load_from_file(g_tcp_key_file, ini_file_path, G_KEY_FILE_NONE, &error)) {
        fprintf(stderr, "[ERROR] Failed to load INI file: %s\n", error->message);
        g_error_free(error);
        return;
    }

    gsize length;
    gchar** groups = g_key_file_get_groups(g_tcp_key_file, &length);

    for (gsize i = 0; i < length; ++i)
    {
        if (g_slave_count >= MAX_MODBUS_TCP_DEVICES) break;

        const char* section = groups[i];
        if (!g_str_has_prefix(section, "SLAVE_")) continue;

        ModbusTCPDevice* dev = &g_modbus_tcp_devices[g_slave_count];

        dev->enabled = g_key_file_get_integer(g_tcp_key_file, section, "enabled", NULL);
        if (dev->enabled != 1) continue;

        dev->ip = g_key_file_get_string(g_tcp_key_file, section, "ip", NULL);
        dev->port = g_key_file_get_integer(g_tcp_key_file, section, "port", NULL);
        dev->unit_id = g_key_file_get_integer(g_tcp_key_file, section, "unit_id", NULL);
        dev->accesstoken = g_key_file_get_string(g_tcp_key_file, section, "accesstoken", NULL);
        dev->section = g_strdup(section);

        parse_slave_config(g_tcp_key_file, section, dev);
		
		// Print device info using debug macro
		print_modbus_tcp_device_info(dev);

        g_slave_count++;
    }

    //g_strfreev(groups);
    //g_key_file_free(g_tcp_key_file);
}

typedef struct {
    char *section;        // INI section name
    int slave_id;         // Optional identifier for the slave
    int port_index;       // Not used here, but can be used to map to logical index
    GKeyFile *key_file;   // Parsed INI configuration pointer
} ThreadArgs;

void* mb_tcp_Event(void* args_ptr)
{
    ThreadArgs* args = (ThreadArgs*)args_ptr;
    const char* section = args->section;
	int slave_id = args->slave_id;

    ModbusTCPDevice* dev = NULL;
	GHashTable *currentHashTable = NULL;
	
	// Create GHashTable if not exists
	if (MB_TCP_SNAPSHOT_hash[slave_id] == NULL) {
		MB_TCP_SNAPSHOT_hash[slave_id] = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, g_free);
	}

	currentHashTable = MB_TCP_SNAPSHOT_hash[slave_id];
	
	 // Find device by section match
    for (int i = 0; i < g_slave_count; ++i)
    {
        if (strcmp(g_modbus_tcp_devices[i].section, section) == 0)
        {
            dev = &g_modbus_tcp_devices[i];
            break;
        }
    }

    if (!dev)
    {
        fprintf(stderr, "[ERROR] Device not found for section: %s\n", section);
        return NULL;
    }

    DBG_MB_TCP("Thread started for section: %s (slave_id=%d, port_index=%d)\n",
               section, args->slave_id, args->port_index);

    DBG_MB_TCP("Parsed config for [%s] -> IP: %s, Port: %d, Unit ID: %d\n",
               section, dev->ip, dev->port, dev->unit_id);
	
	// --- Modbus setup ---
	modbus_t* ctx = NULL; // Moved outside for C standard compliance
	
reconnect:

    ctx = modbus_new_tcp(dev->ip, dev->port);
    if (!ctx) {
        fprintf(stderr, "[ERROR] modbus_new_tcp failed for %s:%d\n", dev->ip, dev->port);
        return NULL;
    }

    modbus_set_slave(ctx, dev->unit_id);
    if (modbus_connect(ctx) == -1) {
        fprintf(stderr, "[ERROR] Connection failed for %s:%d - %s\n", dev->ip, dev->port, modbus_strerror(errno));
        modbus_free(ctx);
        sleep(3);
        goto reconnect;
    }

    DBG_MB_TCP("[CONNECTED] Slave %s (Unit ID: %d)\n", section, dev->unit_id);
	
	// 🔽 Below this block
		// --- Enable SO_KEEPALIVE to avoid silent disconnects ---
		int sockfd = modbus_get_socket(ctx);
		int keepalive = 1;

		if (setsockopt(sockfd, SOL_SOCKET, SO_KEEPALIVE, &keepalive, sizeof(keepalive)) < 0) {
			perror("setsockopt(SO_KEEPALIVE) failed");
		} else {
			DBG_MB_TCP("SO_KEEPALIVE enabled on socket (fd=%d)\n", sockfd);
		}

		// Optional: Linux-specific tuning
		#ifdef __linux__
			int keepidle = 10;  // seconds before starting keepalive
			int keepintvl = 5;  // seconds between probes
			int keepcnt = 3;    // probes before considering dead

			setsockopt(sockfd, IPPROTO_TCP, TCP_KEEPIDLE, &keepidle, sizeof(keepidle));
			setsockopt(sockfd, IPPROTO_TCP, TCP_KEEPINTVL, &keepintvl, sizeof(keepintvl));
			setsockopt(sockfd, IPPROTO_TCP, TCP_KEEPCNT, &keepcnt, sizeof(keepcnt));

			DBG_MB_TCP("SO_KEEPALIVE tuned: idle=%ds, intvl=%ds, count=%d\n", keepidle, keepintvl, keepcnt);
		#endif

	
	// --- Main polling loop ---
    while (true)
    {
		bool read_failed = false;
		
			// Initialize separate ASDUs for each data type
            CS101_ASDU asdu8BitUint = CS101_ASDU_create(appLayerParameters, false, CS101_COT_SPONTANEOUS, 0, ca, false, false);
            CS101_ASDU asdu16BitUint = CS101_ASDU_create(appLayerParameters, false, CS101_COT_SPONTANEOUS, 0, ca, false, false);
            CS101_ASDU asdu32BitUint = CS101_ASDU_create(appLayerParameters, false, CS101_COT_SPONTANEOUS, 0, ca, false, false);
            CS101_ASDU asdu32BitFloat = CS101_ASDU_create(appLayerParameters, false, CS101_COT_SPONTANEOUS, 0, ca, false, false);
            // Initialize separate arrays for each data type
            InformationObject ioArray8BitUint[MAX_IO_COUNT];
            InformationObject ioArray16BitUint[MAX_IO_COUNT];
            InformationObject ioArray32BitUint[MAX_IO_COUNT];
            InformationObject ioArray32BitFloat[MAX_IO_COUNT];
            // Separate counters for each data type
            int ioCount8BitUint = 0;
            int ioCount16BitUint = 0;
            int ioCount32BitUint = 0;
            int ioCount32BitFloat = 0;
            InformationObject io;
       
		struct sCP56Time2a newTime;
        CP56Time2a_createFromMsTimestamp(&newTime, Hal_getTimeInMs());
		
		for (int i = 0; i < dev->param_count; i++) {
            ModbusParam* p = &dev->params[i];
			// Debug dump of all parameters from already-parsed config
			DBG_MB_TCP("Parsed param%d: address=%d, func=%d, type=%d, ioa=%d, field=%s, endian=%s\n",
                   i + 1,
                   p->address,
                   p->function_code,
                   p->data_type,
                   p->ioa,
                   p->fieldname,
                   p->endianness);
			
            ModbusData modbusData = {
                .address = p->ioa,
                .functionCode = p->function_code,
                .data_type = p->data_type,
                .fieldName = p->fieldname
            };

         char hash_key[16];
         snprintf(hash_key, sizeof(hash_key), "M_%d", i + 1);
		 
		 switch (p->data_type)
                    {
                    case DT_8_BIT_UINT: {
                        // Use the readBit function to read binary (bit) data based on function code
                        uint8_t bitVal = 0;
						if (!readBit(ctx, p->address, p->function_code, &bitVal, section)) {
							fprintf(stderr, "[ERROR] readBit failed [%s] addr=%d: %s\n", section, p->address, modbus_strerror(errno));
							read_failed = true;
                        break;
						}

						modbusData.data.uint8_value = bitVal;
                        // Check if the hash_key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, hash_key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, hash_key);

                            if (old_modbus_data->data.uint8_value != modbusData.data.uint8_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (FLOAT). Old value: %.2f, New value: %.2f\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.uint16_value, modbusData.data.uint16_value);
                                io = (InformationObject)
                                    SinglePointWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint8_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray8BitUint[ioCount8BitUint] = io;
                                ioCount8BitUint++;
                            }
                        }
                        break;
					}
                    case DT_16_BIT_UINT_AB: {
                        // modbusData.data.uint16_value = read16BitUintAB(ctx, address, slaveSectionName);
                         uint16_t regVal = 0;
						if (!read16BitUintAB(ctx, p->address, p->function_code, &regVal, section)) {
							read_failed = true;
                        break;
						}

						modbusData.data.uint16_value = regVal;// Call the function to check and update data for UINT16 data type
                        // checkMVData(key, 0.0f, modbusData.data.uint16_value, 0, dataType);

                        // Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, hash_key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, hash_key);

                            if (old_modbus_data->data.uint16_value != modbusData.data.uint16_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (FLOAT). Old value: %.2f, New value: %.2f\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.uint16_value, modbusData.data.uint16_value);
                                io = (InformationObject)
                                    MeasuredValueScaledWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint16_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray16BitUint[ioCount16BitUint] = io;
                                ioCount16BitUint++;
                            }
                        }
                        break;
					}
                    case DT_16_BIT_UINT_BA: {   
						uint16_t regVal = 0;
						if (!read16BitUintBA(ctx, p->address, &regVal, section)){
							read_failed = true;
                        break;
						}

						modbusData.data.uint16_value = regVal;
                        // checkMVData(hash_key, 0.0f, modbusData.data.uint16_value, 0, dataType);
                        //  Check if the hash_key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, hash_key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, hash_key);

                            if (old_modbus_data->data.uint16_value != modbusData.data.uint16_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (FLOAT). Old value: %.2f, New value: %.2f\n",
                                //  old_modbus_data -> address, old_modbus_data -> data.uint16_value, modbusData.data.uint16_value);
                                io = (InformationObject)MeasuredValueScaledWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint16_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray16BitUint[ioCount16BitUint] = io;
                                ioCount16BitUint++;
                            }
                        }
                        break;
					}
                    case DT_16_BIT_UINT_DA: {
						uint16_t regVal = 0;
						if (!read16BitUintAB(ctx, p->address, p->function_code, &regVal, section)) {
							read_failed = true;
                        break;
						}

						modbusData.data.uint16_value = regVal;
                        // Call the function to check and update data for UINT16 data type
                        // checkMVData(key, 0.0f, modbusData.data.uint16_value, 0, dataType);

                        // Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, hash_key))
                        {

                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, hash_key);

                            if (old_modbus_data->data.uint16_value != modbusData.data.uint16_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (FLOAT). Old value: %.2f, New value: %.2f\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.uint16_value, modbusData.data.uint16_value);

                                io = (InformationObject)
                                    SinglePointWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint16_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray16BitUint[ioCount16BitUint] = io;
                                ioCount16BitUint++;
                            }
                        }
                        break;
					}
                    case DT_32_BIT_UINT_ABCD: {
                        uint32_t result;
						if (!read32BitUintABCD(ctx, p->address, p->function_code, &result, section)) {
							read_failed = true;
							break;
						}
						modbusData.data.uint32_value = result;
						printf("32-bit Uint (ABCD) Value: %u\n", modbusData.data.uint32_value);
                        //  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, hash_key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, hash_key);

                            if (old_modbus_data->data.uint32_value != modbusData.data.uint32_value)
                            {
                                // Print the changed value along with the IOA
                                 printf("Change detected at IOA %d (UINT32). Old value: %u, New value: %u\n",
                                    old_modbus_data -> address, old_modbus_data -> data.uint32_value, modbusData.data.uint32_value);
                                io = (InformationObject)
                                    MeasuredValueScaledWithCP56Time2a_create(NULL, p->ioa, modbusData.data.uint32_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray32BitUint[ioCount32BitUint] = io;
                                ioCount32BitUint++;
                            }
                        }
                        break;
					}
                    case DT_32_BIT_UINT_CDAB: {
                        uint32_t result;
						if (!read32BitUintCDAB(ctx, p->address, p->function_code, &result, section)) {
							read_failed = true;
							break;
						}
						modbusData.data.uint32_value = result;
                        //  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, hash_key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, hash_key);

                            if (old_modbus_data->data.uint32_value != modbusData.data.uint32_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (UINT32). Old value: %u, New value: %u\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.uint32_value, modbusData.data.uint32_value);
                                io = (InformationObject) 
                                    MeasuredValueScaledWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint32_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray32BitUint[ioCount32BitUint] = io;
                                ioCount32BitUint++;
                            }
                        }
                        break;
					}
                    case DT_32_BIT_UINT_BADC: {
                        uint32_t result;
						if (!read32BitUintBADC(ctx, p->address, p->function_code, &result, section)) {
							read_failed = true;
							break;
						}
						modbusData.data.uint32_value = result;
                        //  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, hash_key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, hash_key);

                            if (old_modbus_data->data.uint32_value != modbusData.data.uint32_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (UINT32). Old value: %u, New value: %u\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.uint32_value, modbusData.data.uint32_value);
                                io = (InformationObject) 
                                    MeasuredValueScaledWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint32_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray32BitUint[ioCount32BitUint] = io;
                                ioCount32BitUint++;
                            }
                        }
                        break;
					}
                    case DT_32_BIT_UINT_DCBA: {
                        uint32_t result;
						if (!read32BitUintDCBA(ctx, p->address, p->function_code, &result, section)) {
							read_failed = true;
							break;
						}
						modbusData.data.uint32_value = result;
                        //  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, hash_key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, hash_key);

                            if (old_modbus_data->data.uint32_value != modbusData.data.uint32_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (UINT32). Old value: %u, New value: %u\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.uint32_value, modbusData.data.uint32_value);
                                io = (InformationObject) 
                                    MeasuredValueScaledWithCP56Time2a_create(NULL, old_modbus_data->address, modbusData.data.uint32_value, IEC60870_QUALITY_GOOD, &newTime);
                                ioArray32BitUint[ioCount32BitUint] = io;
                                ioCount32BitUint++;
                            }
                        }
                        break;
					}
                    case DT_32_BIT_FLOAT_ABCD_BIG_ENDIAN: {
                         float result = 0.0f;
						if (!read32BitFloatABCD(ctx, p->address, p->function_code, &result, section)) {
							read_failed = true;
							break;
						}
						modbusData.data.float_value = result;
                        // Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, hash_key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, hash_key);

                            // Compare the old and new float values
                            if (old_modbus_data->data.float_value != modbusData.data.float_value)
                            {
                                io = (InformationObject)MeasuredValueShort_create(NULL, old_modbus_data->address, modbusData.data.float_value, IEC60870_QUALITY_GOOD);
                                ioArray32BitFloat[ioCount32BitFloat] = io;
                                ioCount32BitFloat++;
                            }
                        }
                        break;
					}
                    case DT_32_BIT_FLOAT_CDAB_MID_LITTLE_ENDIAN: {
                        float result = 0.0f;
						if (!read32BitFloatCDAB(ctx, p->address, p->function_code, &result, section)) {
							read_failed = true;
							break;
						}
						modbusData.data.float_value = result;
                        //  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, hash_key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, hash_key);
  
                            if (old_modbus_data->data.float_value != modbusData.data.float_value)
                            {
                                io = (InformationObject)MeasuredValueShort_create(NULL, old_modbus_data->address, modbusData.data.float_value, IEC60870_QUALITY_GOOD);
                                ioArray32BitFloat[ioCount32BitFloat] = io;
                                ioCount32BitFloat++;

                                // Print debug message
                                printf("Detected change: %.2f -> %.2f \n", old_modbus_data->data.float_value, modbusData.data.float_value);
                                //}
                            }
                        }
                        break;
					}
                    case DT_32_BIT_FLOAT_BADC_MID_BIG_ENDIAN: {
                        float result = 0.0f;
						if (!read32BitFloatBADC(ctx, p->address, p->function_code, &result, section)) {
							read_failed = true;
							break;
						}
						modbusData.data.float_value = result;
                        //  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, hash_key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, hash_key);

                            // Compare the old and new float values
                            if (old_modbus_data->data.float_value != modbusData.data.float_value)
                            {
                                // Check if the new value is outside the dead-band
                                if (isOutsideDeadband(modbusData.data.float_value, old_modbus_data->data.float_value, EXCEPTION_THRESHOLD_PERCENT))
                                {
                                    io = (InformationObject)MeasuredValueShort_create(NULL, old_modbus_data->address, modbusData.data.float_value, IEC60870_QUALITY_GOOD);
                                    ioArray32BitFloat[ioCount32BitFloat] = io;
                                    ioCount32BitFloat++;

                                    // Print debug message
                                    printf("Detected change: %.2f -> %.2f (Outside Dead-band)\n", old_modbus_data->data.float_value, modbusData.data.float_value);
                                }
                            }
                        }
                        break;
					}
                    case DT_32_BIT_FLOAT_DCBA_LITTLE_ENDIAN: {
                        float result = 0.0f;
						if (!read32BitFloatDCBA(ctx, p->address, p->function_code, &result, section)) {
							read_failed = true;
							break;
						}
						modbusData.data.float_value = result;
                        //  Check if the key exists in the hash table
                        if (g_hash_table_contains(currentHashTable, hash_key))
                        {
                            // Retrieve the old ModbusData from the hash table
                            ModbusData *old_modbus_data = g_hash_table_lookup(currentHashTable, hash_key);

                            if (old_modbus_data->data.float_value != modbusData.data.float_value)
                            {
                                // Print the changed value along with the IOA
                                // printf("Change detected at IOA %d (FLOAT). Old value: %.2f, New value: %.2f\n",
                                //    old_modbus_data -> address, old_modbus_data -> data.float_value, modbusData.data.float_value);
                                io = (InformationObject)MeasuredValueShort_create(NULL, old_modbus_data->address, modbusData.data.float_value, IEC60870_QUALITY_GOOD);
                                ioArray32BitFloat[ioCount32BitFloat] = io;
                                ioCount32BitFloat++;
                            }
                        }
                        break;
					}
                    default:
                        fprintf(stderr, "[ERROR] Invalid data type in [%s]\n", section);
                        break;
                    }
					
					g_hash_table_insert(currentHashTable, g_strdup(hash_key), g_memdup(&modbusData, sizeof(ModbusData)));
		}
			if (ioCount8BitUint > 0)
                {
                    for (int i = 0; i < ioCount8BitUint; i++)
                    {
                        CS101_ASDU_addInformationObject(asdu8BitUint, ioArray8BitUint[i]);
                        InformationObject_destroy(ioArray8BitUint[i]);
                    }
                    // Enqueue the ASDU to the slave event queue
                    CS104_Slave_enqueueASDU(slave, asdu8BitUint);
                    CS101_ASDU_destroy(asdu8BitUint);
                }

            if (ioCount16BitUint > 0)
                {
                    // Send the ASDU for 16-bit Uint and reset counters
                    for (int i = 0; i < ioCount16BitUint; i++)
                    {
                        CS101_ASDU_addInformationObject(asdu16BitUint, ioArray16BitUint[i]);
                        InformationObject_destroy(ioArray16BitUint[i]);
                    }
                    // Enqueue the ASDU to the slave event queue
                    CS104_Slave_enqueueASDU(slave, asdu16BitUint);
                    CS101_ASDU_destroy(asdu16BitUint);
                }

            if (ioCount32BitUint > 0)
                {
                    // Send the ASDU for 32-bit Uint and reset counters
                    for (int i = 0; i < ioCount32BitUint; i++)
                    {
                        CS101_ASDU_addInformationObject(asdu32BitUint, ioArray32BitUint[i]);
                        InformationObject_destroy(ioArray32BitUint[i]);
                    }
                    // Enqueue the ASDU to the slave event queue
                    CS104_Slave_enqueueASDU(slave, asdu32BitUint);
                    CS101_ASDU_destroy(asdu32BitUint);
                }

            if (ioCount32BitFloat > 0)
                {
                    for (int i = 0; i < ioCount32BitFloat; i++)
                    {
                        CS101_ASDU_addInformationObject(asdu32BitFloat, ioArray32BitFloat[i]);
                        InformationObject_destroy(ioArray32BitFloat[i]);
                    }
                    // Enqueue the ASDU to the slave event queue
                    CS104_Slave_enqueueASDU(slave, asdu32BitFloat);
                    CS101_ASDU_destroy(asdu32BitFloat);
                }
				
		if (read_failed) {
            fprintf(stderr, "[RECONNECT] Detected read failure, reconnecting [%s]\n", section);
            modbus_close(ctx);
            modbus_free(ctx);
            sleep(3);
            goto reconnect;
        }
				
		 sleep(1); // Wait between complete polls 
		//usleep(10000); //100ms
    }

    modbus_close(ctx);
    modbus_free(ctx);
    return NULL;
}

int main(int argc, char **argv)
{
	load_modbus_tcp_devices("rtu_config_iec104_mb_tcp.ini");
	
	readConfigFile();

	scan_devices();      // Always scan and save
    load_config();       // Load the updated config file
	
	// Load the DI INI file
	keyfile_di = g_key_file_new();
	g_key_file_load_from_file(keyfile_di, "rtu_config_iec104_di.ini", G_KEY_FILE_NONE, NULL);
	
	// Load the DO INI file
	keyfile_do = g_key_file_new();
    GError *error = NULL;
    gboolean success = g_key_file_load_from_file(keyfile_do, "rtu_config_iec104_do.ini", G_KEY_FILE_NONE, &error);
    if (!success)
    {
        printf("Failed to load do.ini: %s\n", error->message);
        g_error_free(error);
        g_key_file_free(keyfile_do);
        return 1;
    }
	DBG_PRINTF("POLLING DI MODULES>>>>>>>>:\n");
	poll_all_DI_once();
	//print
	DBG_PRINTF("PRINTING DI>>>>>>>>:\n");
	print_DI_snapshot();
	
	// Print all loaded devices
    DBG_PRINTF("Loaded Devices:\n");
    for (int i = 0; i < DEV_COUNT; i++) {
            const char *type_str = (devices[i].dev_type == 0x01) ? "DI" :
                                   (devices[i].dev_type == 0x02) ? "DO" : "Unknown";
            DBG_PRINTF("Index: %d | Port: %s | DevID: 0x%02X | GPIO: %s | Type: %s\n",
					   devices[i].uart_index,
                       devices[i].uart_port,
                       devices[i].dev_id,
                       devices[i].gpio_name,
                       type_str);
	}
	
	open_io_uart();          // 👈 Opens the single UART

    // MQTT
    memset(&config, 0, sizeof(MqttConfig));

    load_mqtt_config("dac2_0_config.ini", &config);

    /* Initialize the Mosquitto library */
    mosquitto_lib_init();

    /* Create a new Mosquitto client instance */ // MFT0001
    mosq = mosquitto_new(config.mqtt_client_id, true, NULL);
    if (mosq == NULL)
    {
        fprintf(stderr, "Error: Out of memory.\n");
        // return 1;
    }

    /* Set callbacks */
    mosquitto_connect_callback_set(mosq, on_connect);
    mosquitto_publish_callback_set(mosq, on_publish);

    /* Connect to the MQTT broker */

    rc = mosquitto_connect(mosq, config.mqtt_host, config.mqtt_port, 60);
    if (rc != MOSQ_ERR_SUCCESS)
    {
        fprintf(stderr, "Unable to connect: %s\n", mosquitto_strerror(rc));
        mosquitto_destroy(mosq);
        // return 1;
    }

    /* Start the network loop in a background thread */
    rc = mosquitto_loop_start(mosq);
    if (rc != MOSQ_ERR_SUCCESS)
    {
        fprintf(stderr, "Unable to start loop: %s\n", mosquitto_strerror(rc));
        mosquitto_destroy(mosq);
        // return 1;
    }
    ///
    // Publish test data
    publish_float_data(mosq, 123, 45.67, "temperature");

    /* Init led's stat*/
    rest_all_DI_and_DI();
    m1_disconnected();
    m2_disconnected();
    m3_disconnected();
    m4_disconnected();

    // Initialize the GHashTable

    g_m_M1_SNAPSHOT_hash = g_hash_table_new(g_str_hash, g_str_equal);
    g_m_M2_SNAPSHOT_hash = g_hash_table_new(g_str_hash, g_str_equal);
	//MB_TCP Initialize global hash table for snapshot values:
	g_m_M_TCP_SNAPSHOT_hash = g_hash_table_new(g_str_hash, g_str_equal);

    // Load up App config params
    const char *l_p_ca = NULL;
    gchar *l_p_cadd = get_CONFIG_PARAMS_value("APP_CONFIG_PARAMS", "CA");
    l_p_ca = l_p_cadd;
    str_to_uint16(l_p_ca, &ca);
    printf("CA is - %i\n", ca);

    const char *l_p_pulse = NULL;
    gchar *l_p_pulse_t = get_CONFIG_PARAMS_value("APP_CONFIG_PARAMS", "DO_PULSE_TIME_IN_MS");
    l_p_pulse = l_p_pulse_t;

    str_to_uint16(l_p_pulse, &DO_pulse_duration);
    printf("DO pulse duration is - %i(millis)\n", DO_pulse_duration);

    const char *l_p_session = NULL;
    gchar *l_p_session_eventInterval = get_CONFIG_PARAMS_value("APP_CONFIG_PARAMS", "SBO_TIMEOUT_IN_MS");
    l_p_session = l_p_session_eventInterval;

    uint16_t l_n_sessiontimer = 0;
    bool ret_val = str_to_uint16(l_p_session, &l_n_sessiontimer);
    session_timeout_ms = l_n_sessiontimer;

    const char *mb1_time = NULL;
    gchar *mb1_eventInterval = get_CONFIG_PARAMS_value("APP_CONFIG_PARAMS", "MB1_POLL_TIME_IN_SEC");
    mb1_time = mb1_eventInterval;

    uint16_t mb1_timer = 0;
    str_to_uint16(mb1_time, &mb1_timer);

    mb1_event_interval = mb1_timer*5000; //for second delay
    //mb1_event_interval = mb1_timer * 1;

    const char *mb1_time1 = NULL;
    // gchar* mb1_eventInterval1 =  get_CONFIG_PARAMS_value("APP_CONFIG_PARAMS", "MB1_POLL_TIME_IN_SEC");
    gchar *mb1_eventInterval1 = get_CONFIG_PARAMS_value("APP_CONFIG_PARAMS", "MB1_POLL_TIME_IN_MS");
    mb1_time1 = mb1_eventInterval1;

    uint16_t mb1_timer1 = 0;
    str_to_uint16(mb1_time1, &mb1_timer1);

    thread_sleep_in_micro_sec = mb1_timer1 * 1; // for microseconds delay

    int openConnections = 0;

    /* Add Ctrl-C handler */
    signal(SIGINT, sigint_handler);

    /* create a new slave/server instance with default connection parameters and
     * default message queue size */

    slave = CS104_Slave_create(100, 100);

    CS104_Slave_setLocalAddress(slave, "0.0.0.0");
    // CS104_Slave_setLocalAddress(slave, "192.168.1.200");

    /* set the local TCP port to bind the server */
    const char *l_p_port = NULL;
    gchar *l_p_iec104_server_port = get_CONFIG_PARAMS_value("APP_CONFIG_PARAMS", "PORT");
    l_p_port = l_p_iec104_server_port;
    uint16_t port = 0;
    ret_val = str_to_uint16(l_p_port, &port);
    g_free(l_p_iec104_server_port);

    CS104_Slave_setLocalPort(slave, port);

    /* Set server mode to allow multiple clients using the application layer
     * NOTE: library has to be compiled with CONFIG_CS104_SUPPORT_SERVER_MODE_CONNECTION_IS_$
     */
    // CS104_Slave_setServerMode(slave, CS104_MODE_CONNECTION_IS_REDUNDANCY_GROUP);
    gchar *l_p_iec104_ip_m1 = get_CONFIG_PARAMS_value("SOCKET_IP_PARAMS", "IP_1");
    gchar *l_p_iec104_ip_m2 = get_CONFIG_PARAMS_value("SOCKET_IP_PARAMS", "IP_2");
    gchar *l_p_iec104_ip_m3 = get_CONFIG_PARAMS_value("SOCKET_IP_PARAMS", "IP_3");
    gchar *l_p_iec104_ip_m4 = get_CONFIG_PARAMS_value("SOCKET_IP_PARAMS", "IP_4");

    CS104_Slave_setServerMode(slave, CS104_MODE_MULTIPLE_REDUNDANCY_GROUPS);

    CS104_RedundancyGroup redGroup1 = CS104_RedundancyGroup_create("red-group-1");
    CS104_RedundancyGroup_addAllowedClient(redGroup1, l_p_iec104_ip_m1);
    CS104_RedundancyGroup_addAllowedClient(redGroup1, l_p_iec104_ip_m2);
    CS104_RedundancyGroup_addAllowedClient(redGroup1, l_p_iec104_ip_m3);
    CS104_RedundancyGroup_addAllowedClient(redGroup1, l_p_iec104_ip_m4);

    CS104_Slave_addRedundancyGroup(slave, redGroup1);

    /* get the connection parameters - we need them to create correct ASDUs */
    appLayerParameters = CS104_Slave_getAppLayerParameters(slave);

    /* when you have to tweak the APCI parameters (t0-t3, k, w) you can access them here */
    CS104_APCIParameters apciParams = CS104_Slave_getConnectionParameters(slave);

    // printf("Default APCI parameters:\n");
    // printf("  t0: %i\n", apciParams->t0);
    // printf("  t1: %i\n", apciParams->t1);
    // printf("  t2: %i\n", apciParams->t2);
    // printf("  t3: %i\n", apciParams->t3);
    // printf("  k: %i\n", apciParams->k);
    // printf("  w: %i\n", apciParams->w);

    APCIParameters iniApciParams; // Define the APCIParameters structure for INI file values

    // Read and convert APCI parameters from the INI file
    const char *t0_str = get_CONFIG_PARAMS_value("APP_CONFIG_PARAMS", "t0");
    const char *t1_str = get_CONFIG_PARAMS_value("APP_CONFIG_PARAMS", "t1");
    const char *t2_str = get_CONFIG_PARAMS_value("APP_CONFIG_PARAMS", "t2");
    const char *t3_str = get_CONFIG_PARAMS_value("APP_CONFIG_PARAMS", "t3");
    const char *k_str = get_CONFIG_PARAMS_value("APP_CONFIG_PARAMS", "k");
    const char *w_str = get_CONFIG_PARAMS_value("APP_CONFIG_PARAMS", "w");

    if (!t0_str || !t1_str || !t2_str || !t3_str || !k_str || !w_str)
    {
        printf("Error: APCI parameters not found in the INI file.\n");
        return 1;
    }

    if (!str_to_uint16(t0_str, &iniApciParams.t0) ||
        !str_to_uint16(t1_str, &iniApciParams.t1) ||
        !str_to_uint16(t2_str, &iniApciParams.t2) ||
        !str_to_uint16(t3_str, &iniApciParams.t3) ||
        !str_to_uint16(k_str, &iniApciParams.k) ||
        !str_to_uint16(w_str, &iniApciParams.w))
    {
        printf("Error: APCI parameter conversion failed.\n");
        return 1;
    }
    // Set the APCI parameters in apciParameters
    CS104_APCIParameters apciParameters = CS104_Slave_getConnectionParameters(slave);
    apciParameters->t0 = iniApciParams.t0;
    apciParameters->t1 = iniApciParams.t1;
    apciParameters->t2 = iniApciParams.t2;
    apciParameters->t3 = iniApciParams.t3;
    apciParameters->k = iniApciParams.k;
    apciParameters->w = iniApciParams.w;

    // APCI parameters are successfully read, converted, and set
    printf("Set APCI parameters:\n");
    printf("  t0: %u\n", iniApciParams.t0);
    printf("  t1: %u\n", iniApciParams.t1);
    printf("  t2: %u\n", iniApciParams.t2);
    printf("  t3: %u\n", iniApciParams.t3);
    printf("  k: %u\n", iniApciParams.k);
    printf("  w: %u\n", iniApciParams.w);

    /* set the callback handler for the clock synchronization command */
    CS104_Slave_setClockSyncHandler(slave, clockSyncHandler, NULL);

    /* set the callback handler for the interrogation command */
    CS104_Slave_setInterrogationHandler(slave, interrogationHandler, NULL);

    /* set handler for other message types */
    CS104_Slave_setASDUHandler(slave, asduHandler, NULL);

    CS104_Slave_setConnectionRequestHandler(slave, connectionRequestHandler, NULL);

    CS104_Slave_setConnectionEventHandler(slave, CS104SlaveConnectionsEventHandler, NULL);

    CS104_Slave_start(slave);

    if (CS104_Slave_isRunning(slave))
    {
        my_g_info("Server is running!");
    }
    if (CS104_Slave_isRunning(slave) == false)
    {
        my_g_error("Starting server failed!");
        goto exit_program;
    }

    // Create a thread for the Modbus event
    pthread_t modbusThread;
    printf("Main thread is running.\n");
	
	// Export INT GPIO
    simpleRZ_GPIOexport(377); // P2_1 
	simpleRZ_GPIOexport(378); // P2_2
	simpleRZ_GPIOexport(379); // P2_3
	simpleRZ_GPIOexport(394); // P4_2
	simpleRZ_GPIOexport(425); // P8_1 
	simpleRZ_GPIOexport(426); // P8_2
	simpleRZ_GPIOexport(427); // P8_3
	simpleRZ_GPIOexport(441); // P10_1
	
	start_gpio_threads(); // Launch DI threads
	
	///MB DE PIN SETUP
	// CHENNEL_1 GPIO Setup
    simpleRZ_GPIOexport(499);           // Export P17_3
    simpleRZ_GPIOset("P17_3", 0);    	// Set as output
    simpleRZ_GPIOwrite("P17_3", 0);      // Default to RX mode
	
	// CHENNEL_2 GPIO Setup
	simpleRZ_GPIOexport(498);           // Export P17_2
    simpleRZ_GPIOset("P17_2", 0);    	// Set as output
    simpleRZ_GPIOwrite("P17_2", 0);      // Default to RX mode

    // Wait for the monitor thread to finish (if needed)
    // pthread_join(monitor_thread, NULL);
	
	// Create threads for each enabled Modbus TCP slave
    /*for (int i = 0; i < g_slave_count; ++i)
	{
		if (g_modbus_tcp_devices[i].enabled)
		{
			pthread_t tid;
			ThreadArgs *args = malloc(sizeof(ThreadArgs));
			if (args == NULL) {
				fprintf(stderr, "Failed to allocate ThreadArgs\n");
				continue;
			}

			args->section = g_strdup(g_modbus_tcp_devices[i].section); // Duplicate the string safely
			args->slave_id = i;
			args->port_index = g_modbus_tcp_devices[i].port_index;
			args->key_file = g_modbus_tcp_devices[i].key_file;

			if (pthread_create(&tid, NULL, mb_tcp_Event, (void *)args) != 0) {
				fprintf(stderr, "Failed to create thread for slave %d\n", i);
				g_free(args->section);
				free(args);
				continue;
			}

			pthread_detach(tid); // or store `tid` if you want to join later
		}
	}*/

    while (running)
    {
        int connectionsCount = CS104_Slave_getOpenConnections(slave);

        if (connectionsCount != openConnections)
        {
            openConnections = connectionsCount;

            my_g_info("Connected clients: %i", openConnections);
        }

        if (new_client_flag)
        {

            new_client_flag = 0;

            CS101_ASDU newAsdu = CS101_ASDU_create(appLayerParameters, false, CS101_COT_INITIALIZED, 0, 1, false, false);

            InformationObject io = (InformationObject)EndOfInitialization_create(NULL, 0);

            CS101_ASDU_addInformationObject(newAsdu, io);

            InformationObject_destroy(io);

            CS101_ASDU_setCA(newAsdu, ca);
            CS104_Slave_enqueueASDU(slave, newAsdu);

            CS101_ASDU_destroy(newAsdu);
        }
        Thread_sleep(100);

        struct sCP56Time2a newTime;
        CP56Time2a_createFromMsTimestamp(&newTime, Hal_getTimeInMs());

        /* Updates frequently */
        unsigned long currentTime = millis();

        /* This is the event */
        if (currentTime - mb1_previousTime >= mb1_event_interval)
        {

            if (arr[0] == 0 && arr[1] == 0)
            {
                printf("Both channels are ready\n");
                // Reset flags
                arr[0] = 1;
                arr[1] = 1;
                // Event code 
                // printf("MB event!\n");
                int numSerialPorts = 2;

                // Array to store thread IDs for each serial port
                pthread_t modbusThreads[numSerialPorts];

                // Loop over each serial port
                for (int portIndex = 1; portIndex <= numSerialPorts; portIndex++)
                {
                    // Start the Modbus thread for the current serial port
                    int *portIndexPtr = malloc(sizeof(int));
					if (!portIndexPtr) {
						perror("malloc failed for portIndexPtr");
						continue;
					}
                    *portIndexPtr = portIndex;
                    if (pthread_create(&modbusThreads[portIndex - 1], NULL, modbusEvent, portIndexPtr) != 0)
                    {
                        perror("Error creating Modbus thread");
						 free(portIndexPtr);
                        // Handle error as needed
                    }
                }

                // Join all the Modbus threads
                for (int i = 0; i < numSerialPorts; i++)
                {
                    pthread_join(modbusThreads[i], NULL);
                }
            }
            // Update the timing for the next time around 
            mb1_previousTime = currentTime;
        }

        checkSessionTimeout(); // Check for session timeout
    }
    CS104_Slave_stop(slave);

    // MQTT
    /* Cleanup */
    mosquitto_destroy(mosq);
    mosquitto_lib_cleanup();

exit_program:
    CS104_Slave_destroy(slave);
}
