#ifndef TEST_MOCKS_H_
#define TEST_MOCKS_H_

//
// FILE            mocks.h
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The functions that a unit test can replace (corBase corUnitTest.h, COR_MOCK) - one line each, the makefile reads them.
// All of libmosquitto that needs a server is here: fakeMosquitto.c replaces it.
//
#include <poll.h>                                     // struct pollfd, nfds_t
#include <pthread.h>                                  // pthread_*
#include <stdio.h>                                    // FILE
#include <stdlib.h>                                   // size_t
#include <time.h>                                     // clockid_t, struct timespec

#include <mosquitto.h>                                // struct mosquitto, mosquitto_property

#include "corBase/corUnitTest.h"                      // COR_MOCK

COR_MOCK(void*, malloc, (size_t size), (size))
COR_MOCK(void*, calloc, (size_t n, size_t size), (n, size))
COR_MOCK(char*, strdup, (const char* s), (s))
COR_MOCK(size_t, fread, (void* buf, size_t size, size_t n, FILE* fP), (buf, size, n, fP))
COR_MOCK(int, clock_gettime, (clockid_t id, struct timespec* tsP), (id, tsP))

COR_MOCK(int, pthread_create, (pthread_t* tidP, const pthread_attr_t* attrP, void* (*func)(void*), void* arg), (tidP, attrP, func, arg))
COR_MOCK(int, pthread_join, (pthread_t tid, void** retP), (tid, retP))
COR_MOCK(int, pthread_cond_timedwait, (pthread_cond_t* condP, pthread_mutex_t* mutexP, const struct timespec* untilP), (condP, mutexP, untilP))

COR_MOCK(int, mosquitto_lib_init, (void), ())
COR_MOCK(struct mosquitto*, mosquitto_new, (const char* id, bool clean, void* obj), (id, clean, obj))
COR_MOCK(void, mosquitto_destroy, (struct mosquitto* mosq), (mosq))
COR_MOCK(int, mosquitto_int_option, (struct mosquitto* mosq, enum mosq_opt_t option, int value), (mosq, option, value))
COR_MOCK(int, mosquitto_username_pw_set, (struct mosquitto* mosq, const char* user, const char* pass), (mosq, user, pass))
COR_MOCK(int, mosquitto_tls_set, (struct mosquitto* mosq, const char* caFile, const char* caPath, const char* cert, const char* key, int (*pwCb)(char*, int, int, void*)), (mosq, caFile, caPath, cert, key, pwCb))
COR_MOCK(int, mosquitto_tls_opts_set, (struct mosquitto* mosq, int verify, const char* version, const char* ciphers), (mosq, verify, version, ciphers))
COR_MOCK(int, mosquitto_tls_insecure_set, (struct mosquitto* mosq, bool value), (mosq, value))
COR_MOCK(void, mosquitto_publish_v5_callback_set, (struct mosquitto* mosq, void (*cb)(struct mosquitto*, void*, int, int, const mosquitto_property*)), (mosq, cb))
COR_MOCK(void, mosquitto_unsubscribe_callback_set, (struct mosquitto* mosq, void (*cb)(struct mosquitto*, void*, int)), (mosq, cb))
COR_MOCK(void, mosquitto_connect_callback_set, (struct mosquitto* mosq, void (*cb)(struct mosquitto*, void*, int)), (mosq, cb))
COR_MOCK(void, mosquitto_disconnect_callback_set, (struct mosquitto* mosq, void (*cb)(struct mosquitto*, void*, int)), (mosq, cb))
COR_MOCK(void, mosquitto_message_callback_set, (struct mosquitto* mosq, void (*cb)(struct mosquitto*, void*, const struct mosquitto_message*)), (mosq, cb))
COR_MOCK(int, mosquitto_connect, (struct mosquitto* mosq, const char* host, int port, int keepalive), (mosq, host, port, keepalive))
COR_MOCK(int, mosquitto_connect_async, (struct mosquitto* mosq, const char* host, int port, int keepalive), (mosq, host, port, keepalive))
COR_MOCK(int, mosquitto_reconnect_async, (struct mosquitto* mosq), (mosq))
COR_MOCK(int, mosquitto_threaded_set, (struct mosquitto* mosq, bool threaded), (mosq, threaded))
COR_MOCK(int, mosquitto_disconnect, (struct mosquitto* mosq), (mosq))
COR_MOCK(int, mosquitto_publish, (struct mosquitto* mosq, int* mid, const char* topic, int len, const void* payload, int qos, bool retain), (mosq, mid, topic, len, payload, qos, retain))
COR_MOCK(int, mosquitto_subscribe, (struct mosquitto* mosq, int* mid, const char* topic, int qos), (mosq, mid, topic, qos))
COR_MOCK(int, mosquitto_subscribe_v5, (struct mosquitto* mosq, int* mid, const char* topic, int qos, int options, const mosquitto_property* propsP), (mosq, mid, topic, qos, options, propsP))
COR_MOCK(int, mosquitto_unsubscribe, (struct mosquitto* mosq, int* mid, const char* topic), (mosq, mid, topic))
COR_MOCK(int, mosquitto_socket, (struct mosquitto* mosq), (mosq))
COR_MOCK(bool, mosquitto_want_write, (struct mosquitto* mosq), (mosq))
COR_MOCK(int, mosquitto_loop_read, (struct mosquitto* mosq, int maxPackets), (mosq, maxPackets))
COR_MOCK(int, mosquitto_loop_misc, (struct mosquitto* mosq), (mosq))
COR_MOCK(int, poll, (struct pollfd* fdV, nfds_t fds, int ms), (fdV, fds, ms))
COR_MOCK(int, eventfd, (unsigned int count, int flags), (count, flags))

#endif  // TEST_MOCKS_H_
