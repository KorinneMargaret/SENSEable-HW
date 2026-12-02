#ifndef CAPTIVE_PORTAL_H
#define CAPTIVE_PORTAL_H

#include "freertos/FreeRTOS.h"
#include "freertos/task.h"

// Expose the global node_id so the softAP can append it to the SSID
extern char node_id[32];

// Edge (on-site) broker CA certificate, replaceable from the setup portal.
// Stored in NVS namespace "senseable" as a NUL-terminated PEM blob; when absent
// the firmware uses the built-in bundle from credentials.h (mosqmq_root_ca).
#define EDGE_CA_NVS_KEY   "edge_ca"
#define EDGE_CA_MAX_LEN   4096     // PEM bytes, not counting the terminating NUL

void dns_server_task(void *pvParameters);
void start_captive_web_server(void);
void wifi_init_softap(void);

#endif // CAPTIVE_PORTAL_H