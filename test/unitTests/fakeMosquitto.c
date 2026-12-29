//
// FILE            fakeMosquitto.c
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
#include <errno.h>                                    // EAGAIN, ETIMEDOUT
#include <pthread.h>                                  // pthread_t
#include <sched.h>                                    // sched_yield
#include <stdarg.h>                                   // va_list
#include <stdio.h>                                    // vsnprintf, snprintf, fopen
#include <stdlib.h>                                   // mkstemp
#include <string.h>                                   // strlen, strcmp, strcpy
#include <time.h>                                     // struct timespec
#include <unistd.h>                                   // close, unlink

#include "mocks.h"                                    // *Mock
#include "fakeMosquitto.h"                            // Own interface

extern void bridgeRegister(BridgeDriver* driverP);

struct mosquitto  fakeConn[8];
int               fakeConns    = 0;
int               fakeAckAt    = 1;
int               fakeAckCode  = 0;
int               fakeUnsubAck = 1;
int               fakeLoopMs   = 10;
int               fakeLoops    = 0;
const char*       fakeLastWords = NULL;
BridgeDriver      driver;

static char         said[64 * 1024];
static int          saidLen    = 0;
static const char*  failing    = NULL;
static int          failingRc  = 0;
static int          mids       = 0;
static int          publishMid = 0;
static int          unsubMid   = 0;
static bool         closing    = false;
static long long    clockMs    = 1000000;



static int say(const char* function, struct mosquitto* mosq, const char* format, ...)
{
  va_list args;

  saidLen += snprintf(&said[saidLen], sizeof(said) - saidLen, "%d %s", mosq->ix, function);
  va_start(args, format);
  saidLen += vsnprintf(&said[saidLen], sizeof(said) - saidLen, format, args);
  va_end(args);
  saidLen += snprintf(&said[saidLen], sizeof(said) - saidLen, "\n");

  return ((failing != NULL) && (strcmp(failing, function) == 0)) ? failingRc : MOSQ_ERR_SUCCESS;
}

static const char* text(const char* s)
{
  return (s != NULL) ? s : "-";
}



static struct mosquitto* fakeNew(const char* id, bool clean, void* obj)
{
  if ((failing != NULL) && (strcmp(failing, "new") == 0))
    return NULL;

  struct mosquitto* mosq = &fakeConn[fakeConns];

  mosq->ix   = fakeConns++;
  mosq->obj  = obj;
  closing    = false;
  publishMid = 0;
  unsubMid   = 0;
  say("new", mosq, " %s%s", text(id), (clean == true) ? " clean" : "");

  return mosq;
}

static void fakeDestroy(struct mosquitto* mosq)                                { if (mosq != NULL) say("destroy", mosq, "");        }
static int  fakeReconnect(struct mosquitto* mosq)                              { return say("reconnect_async", mosq, "");               }
static int  fakeThreaded(struct mosquitto* mosq, bool threaded)                { return say("threaded", mosq, " %d", threaded);         }
static int  fakeUser(struct mosquitto* mosq, const char* user, const char* pw) { return say("user", mosq, " %s %s", user, text(pw));     }
static int  fakeTlsInsecure(struct mosquitto* mosq, bool value)                { return say("tls_insecure", mosq, " %d", value);         }

static int fakeOption(struct mosquitto* mosq, enum mosq_opt_t option, int value)
{
  return say("option", mosq, " %s %d", (option == MOSQ_OPT_PROTOCOL_VERSION) ? "version" : "?", value);
}

static int fakeTls(struct mosquitto* mosq, const char* caFile, const char* caPath, const char* cert, const char* key, int (*pwCb)(char*, int, int, void*))
{
  return say("tls", mosq, " %s %s", text(caFile), text(caPath));
}

static int fakeTlsOpts(struct mosquitto* mosq, int verify, const char* version, const char* ciphers)
{
  return say("tls_opts", mosq, " %d", verify);
}

static void fakeOnPublish(struct mosquitto* mosq, void (*cb)(struct mosquitto*, void*, int, int, const mosquitto_property*)) { mosq->onPublish     = cb; }
static void fakeOnUnsubscribe(struct mosquitto* mosq, void (*cb)(struct mosquitto*, void*, int))                             { mosq->onUnsubscribe = cb; }
static void fakeOnConnect(struct mosquitto* mosq, void (*cb)(struct mosquitto*, void*, int))                                 { mosq->onConnect     = cb; }
static void fakeOnDisconnect(struct mosquitto* mosq, void (*cb)(struct mosquitto*, void*, int))                              { mosq->onDisconnect  = cb; }
static void fakeOnMessage(struct mosquitto* mosq, void (*cb)(struct mosquitto*, void*, const struct mosquitto_message*))     { mosq->onMessage     = cb; }

static int fakeConnect(struct mosquitto* mosq, const char* host, int port, int keepalive)      { return say("connect", mosq, " %s %d", host, port);       }
static int fakeConnectAsync(struct mosquitto* mosq, const char* host, int port, int keepalive) { return say("connect_async", mosq, " %s %d", host, port); }

static int fakeDisconnect(struct mosquitto* mosq)
{
  closing = true;
  say("disconnect", mosq, "");

  if (fakeLastWords != NULL)
  {
    fakeConnected(mosq->ix, 0);
    fakeMessage(mosq->ix, fakeLastWords, "1");
    fakeDisconnected(mosq->ix, 0);
  }

  return MOSQ_ERR_SUCCESS;
}

static int fakePublish(struct mosquitto* mosq, int* midP, const char* topic, int len, const void* payload, int qos, bool retain)
{
  publishMid = ++mids;
  if (midP != NULL)
    *midP = publishMid;

  return say("publish", mosq, " %s %.*s qos%d%s", topic, len, (const char*) payload, qos, (retain == true) ? " retain" : "");
}

static int fakeSubscribe(struct mosquitto* mosq, int* midP, const char* topic, int qos)
{
  return say("subscribe", mosq, " %s qos%d", topic, qos);
}

static int fakeSubscribeV5(struct mosquitto* mosq, int* midP, const char* topic, int qos, int options, const mosquitto_property* propsP)
{
  return say("subscribe_v5", mosq, " %s qos%d options%d", topic, qos, options);
}

static int fakeUnsubscribe(struct mosquitto* mosq, int* midP, const char* topic)
{
  unsubMid = ++mids;
  if (midP != NULL)
    *midP = unsubMid;

  return say("unsubscribe", mosq, " %s", topic);
}

static int fakeThreadCreate(pthread_t* tidP, const pthread_attr_t* attrP, void* (*func)(void*), void* arg)
{
  struct mosquitto* mosq = &fakeConn[fakeConns - 1];  // the one just made

  *tidP = mosq->ix;
  return (say("thread", mosq, "") == MOSQ_ERR_SUCCESS) ? 0 : EAGAIN;
}

static int fakeThreadJoin(pthread_t tid, void** retP)
{
  return say("join", &fakeConn[tid], "");
}

static const char*  script     = NULL;
static int          scriptWaits = 0;
static bool         waiting    = false;               // atomic
static bool         started    = false;               // atomic

static int fakeWait(pthread_cond_t* condP, pthread_mutex_t* mutexP, const struct timespec* untilP)
{
  say("wait", &fakeConn[0], " %d", (int) (untilP->tv_sec - clockMs / 1000));

  if (--scriptWaits > 0)
    return ETIMEDOUT;

  __atomic_store_n(&waiting, true, __ATOMIC_RELEASE);
  return pthread_cond_wait(condP, mutexP);
}

static int scriptLoop(struct mosquitto* mosq)
{
  while (__atomic_load_n(&started, __ATOMIC_ACQUIRE) == false)
    sched_yield();

  char c = *script;

  if ((c != 0) && (c != 'S'))
    ++script;

  if (c == 'c')
    mosq->onConnect(mosq, mosq->obj, 0);
  else if (c == 'S')
    __atomic_store_n(&waiting, true, __ATOMIC_RELEASE);

  return ((c == 'n') || (c == 0)) ? MOSQ_ERR_NO_CONN : MOSQ_ERR_SUCCESS;
}

void fakeThread(const char* _script, int waits)
{
  script      = _script;
  scriptWaits = waits;

  pthread_createMock         = NULL;
  pthread_joinMock           = NULL;
  pthread_cond_timedwaitMock = fakeWait;
}

void fakeThreadWaits(void)
{
  struct timespec ms = { 0, 1000000 };

  __atomic_store_n(&started, true, __ATOMIC_RELEASE);
  for (int ix = 0; (ix < 5000) && (__atomic_load_n(&waiting, __ATOMIC_ACQUIRE) == false); ix++)
    nanosleep(&ms, NULL);
}



//
// Whatever loop it is, there is something to be read, and the server speaks in the read
//
static int  fakeSocket(struct mosquitto* mosq)     { return 0;                 }
static bool fakeWantWrite(struct mosquitto* mosq)  { return false;             }
static int  fakeLoopMisc(struct mosquitto* mosq)   { return MOSQ_ERR_SUCCESS;  }

static int fakePoll(struct pollfd* fdV, nfds_t fds, int ms)
{
  fdV[0].revents = POLLIN;
  return 1;
}

static int fakeEventfd(unsigned int count, int flags)
{
  return ((failing != NULL) && (strcmp(failing, "eventfd") == 0)) ? -1 : __real_eventfd(count, flags);
}

static int fakeLoop(struct mosquitto* mosq, int maxPackets)
{
  __atomic_add_fetch(&clockMs, fakeLoopMs, __ATOMIC_RELAXED);
  if (script != NULL)
    return scriptLoop(mosq);

  fakeLoops++;

  if ((failing != NULL) && (strcmp(failing, "loop") == 0))
    return failingRc;

  if (closing == true)
    return (fakeLoopMs > 100) ? MOSQ_ERR_SUCCESS : MOSQ_ERR_NO_CONN;    // a slow server does not close either

  if ((unsubMid != 0) && (fakeUnsubAck != 0))
  {
    mosq->onUnsubscribe(mosq, mosq->obj, unsubMid + 1);                 // somebody else's
    mosq->onUnsubscribe(mosq, mosq->obj, unsubMid);
  }
  else if (fakeLoops == fakeAckAt)
  {
    mosq->onPublish(mosq, mosq->obj, publishMid + 1, 0, NULL);          // somebody else's
    mosq->onPublish(mosq, mosq->obj, publishMid, fakeAckCode, NULL);
  }

  return MOSQ_ERR_SUCCESS;
}

static int fakeClock(clockid_t id, struct timespec* tsP)
{
  tsP->tv_sec  = clockMs / 1000;
  tsP->tv_nsec = (clockMs % 1000) * 1000000;
  return 0;
}



void fakeStart(void)
{
  mosquitto_newMock                      = fakeNew;
  mosquitto_destroyMock                  = fakeDestroy;
  mosquitto_int_optionMock               = fakeOption;
  mosquitto_username_pw_setMock          = fakeUser;
  mosquitto_tls_setMock                  = fakeTls;
  mosquitto_tls_opts_setMock             = fakeTlsOpts;
  mosquitto_tls_insecure_setMock         = fakeTlsInsecure;
  mosquitto_publish_v5_callback_setMock  = fakeOnPublish;
  mosquitto_unsubscribe_callback_setMock = fakeOnUnsubscribe;
  mosquitto_connect_callback_setMock     = fakeOnConnect;
  mosquitto_disconnect_callback_setMock  = fakeOnDisconnect;
  mosquitto_message_callback_setMock     = fakeOnMessage;
  mosquitto_connectMock                  = fakeConnect;
  mosquitto_connect_asyncMock            = fakeConnectAsync;
  mosquitto_disconnectMock               = fakeDisconnect;
  mosquitto_publishMock                  = fakePublish;
  mosquitto_subscribeMock                = fakeSubscribe;
  mosquitto_subscribe_v5Mock             = fakeSubscribeV5;
  mosquitto_unsubscribeMock              = fakeUnsubscribe;
  mosquitto_socketMock                   = fakeSocket;
  mosquitto_want_writeMock               = fakeWantWrite;
  mosquitto_loop_readMock                = fakeLoop;
  mosquitto_loop_miscMock                = fakeLoopMisc;
  pollMock                               = fakePoll;
  eventfdMock                            = fakeEventfd;
  mosquitto_reconnect_asyncMock          = fakeReconnect;
  mosquitto_threaded_setMock             = fakeThreaded;
  pthread_createMock                     = fakeThreadCreate;
  pthread_joinMock                       = fakeThreadJoin;
  clock_gettimeMock                      = fakeClock;
}



const char* fakeSaid(void)
{
  static char copy[sizeof(said)];

  strcpy(copy, said);
  said[0] = 0;
  saidLen = 0;
  return copy;
}



void fakeFail(const char* function, int rc)
{
  failing   = function;
  failingRc = rc;
}



void fakeConnected(int conn, int reasonCode)
{
  fakeConn[conn].onConnect(&fakeConn[conn], fakeConn[conn].obj, reasonCode);
}

void fakeDisconnected(int conn, int reasonCode)
{
  fakeConn[conn].onDisconnect(&fakeConn[conn], fakeConn[conn].obj, reasonCode);
}

void fakeMessageBytes(int conn, const char* topic, const char* payload, int len)
{
  struct mosquitto_message message = { .mid = 1, .topic = (char*) topic, .payload = (void*) payload, .payloadlen = len };

  fakeConn[conn].onMessage(&fakeConn[conn], fakeConn[conn].obj, &message);
}

void fakeMessage(int conn, const char* topic, const char* payload)
{
  fakeMessageBytes(conn, topic, payload, strlen(payload));
}



int driverStart(const char* config)
{
  char file[] = "/tmp/mqttTestXXXXXX";

  driver            = (BridgeDriver) { 0 };
  driver.abiVersion = BRIDGE_ABI_VERSION;
  bridgeRegister(&driver);

  if (config == NULL)
    return driver.init(NULL, &testBroker);

  close(mkstemp(file));

  FILE* fP = fopen(file, "w");
  fprintf(fP, "%s", config);
  fclose(fP);

  int r = driver.init(file, &testBroker);
  unlink(file);
  return r;
}
