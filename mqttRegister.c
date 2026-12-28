//
// FILE            mqttRegister.c
//
// AUTHOR          Ken Zangelin
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The MQTT bridge - libmosquitto, out of the broker.
//
// NOTIFICATIONS: a Subscription whose notification.endpoint.uri is mqtt:// or mqtts://
// (TS 104 243) is published through notify(), bridge ABI 10. Everything about the delivery is in the
// Subscription, as NGSI-LD defines it:
//
//   uri           mqtt[s]://[<user>[:<pass>]@]<host>[:<port>]/<topic>[/<subtopic>]*
//   notifierInfo  MQTT-QoS (0, 1, 2 - default 0), MQTT-Version (mqtt3.1.1, mqtt5.0 - default mqtt5.0), MQTT-Retain
//                 (an extension: true publishes with the retain flag - default false)
//
// The message itself - the { "metadata": ..., "body": ... } envelope - is the broker's; this plugin
// sends it as it is given. One connection per notification, as before the move: connect, publish,
// wait until it has left (QoS 0) or been acknowledged (QoS 1/2), disconnect.
//
// CHANNELS: one MQTT topic <-> one entity attribute, as for every bridge. The Bridge is ONE
// connection, to the server its configuration names - in the same vocabulary a Subscription uses:
//
//   "mqtt": { "server": { "uri": "mqtt[s]://[user[:pass]@]host[:port]", "MQTT-Version": "mqtt5.0",
//                         "clientId": "coraine" },
//             "ngsild": { "topics": { "plant/barn001/filling": { "entityId": ..., "entityType": ...,
//                                                                 "attribute": "filling",
//                                                                 "channelInfo": [ { "key": "MQTT-QoS", "value": "1" } ] } } } }
//
// The endpoint is the topic, exact - no + or # wildcard: an arriving message finds its Channel by
// its topic. A message's payload is the value: JSON as it is, anything else as a JSON string. A
// write to the attribute is published to the topic. The plugin's own publications do not come back
// as samples: MQTT 5's no-local subscription option, and for 3.1.1 the last payload published on
// the topic, dropped once when it echoes.
//
// A connection has a thread of its own (linkServe): it runs libmosquitto's loop and reconnects, every inbound
// topic subscribed again on each (re)connect.
//
#include <stdbool.h>                                  // bool
#include <stdio.h>                                    // snprintf, fopen, fread
#include <stdlib.h>                                   // strtol, free
#include <string.h>                                   // strncmp, strchr, strrchr, strlen, strdup
#include <strings.h>                                  // strcasecmp
#include <pthread.h>                                  // pthread_once, pthread_mutex_*, pthread_cond_*, pthread_create, pthread_join
#include <time.h>                                     // clock_gettime
#include <poll.h>                                     // poll
#include <unistd.h>                                   // close
#include <sys/eventfd.h>                              // eventfd, eventfd_read, eventfd_write

#include <mosquitto.h>                                // mosquitto_*
#include <mqtt_protocol.h>                            // MQTT_SUB_OPT_NO_LOCAL

#include "corLog/corLog.h"                            // COR_E, COR_W
#include "corAlloc/CorAlloc.h"                        // CorAlloc
#include "corAlloc/corAllocBufferInit.h"              // corAllocBufferInit
#include "corAlloc/corAllocBufferReset.h"             // corAllocBufferReset
#include "corJson/CorJson.h"                          // CorJson
#include "corJson/corJsonCreate.h"                    // corJsonCreate
#include "corJson/corJsonParse.h"                     // corJsonParse
#include "corTree/CorNode.h"                          // CorNode
#include "corTree/corTreeLookup.h"                    // corTreeLookup

#include "corBridge/BridgeDriver.h"                   // BridgeDriver, BridgeRegisterFunc
#include "corBridge/BridgeBroker.h"                   // BridgeBroker, BRIDGE_*



// -----------------------------------------------------------------------------
//
// The broker's side of the seam - kept from init() until close()
//
static const BridgeBroker* brokerP = NULL;



// -----------------------------------------------------------------------------
//
// MqttUri - an mqtt[s]:// URI taken apart; every string points into one strdup'd buffer
//
typedef struct MqttUri
{
  char*  buf;          // the copy the fields point into - free() it
  bool   tls;
  char*  user;         // NULL if absent
  char*  pass;         // NULL if absent
  char*  host;
  int    port;
  char*  topic;        // with any /-separated subtopics, no leading '/'
} MqttUri;



// -----------------------------------------------------------------------------
//
// uriPartsParse - [user[:pass]@]host[:port]/topic, in uP->buf, cut up in place
//
// The host may be an IPv6 address in brackets (RFC 3986 § 3.2.2). A port that is not one is refused: the default
// port in its place would be another server.
//
static bool uriPartsParse(MqttUri* uP)
{
  char* slash = strchr(uP->buf, '/');
  if ((slash == NULL) || (slash[1] == 0))             // no topic
    return false;

  *slash    = 0;
  uP->topic = &slash[1];

  char* authority = uP->buf;
  char* at        = strrchr(authority, '@');          // the last one: a host has none, a password may

  if (at != NULL)
  {
    *at      = 0;
    uP->user = authority;

    char* colon = strchr(authority, ':');
    if (colon != NULL)
    {
      *colon   = 0;
      uP->pass = &colon[1];
    }

    authority = &at[1];
  }

  char* portColon;

  if (authority[0] == '[')
  {
    char* bracket = strchr(authority, ']');

    if ((bracket == NULL) || ((bracket[1] != 0) && (bracket[1] != ':')))
      return false;

    portColon = (bracket[1] == ':') ? &bracket[1] : NULL;
    *bracket  = 0;
    ++authority;
  }
  else
    portColon = strchr(authority, ':');

  if (portColon != NULL)
  {
    *portColon = 0;

    if (portColon[1] != 0)                            // "host:" is the default port
    {
      char* end;
      long  port = strtol(&portColon[1], &end, 10);

      if ((portColon[1] < '0') || (portColon[1] > '9') || (*end != 0) || (port < 1) || (port > 65535))
        return false;

      uP->port = (int) port;
    }
  }

  uP->host = authority;

  return (uP->host[0] != 0);
}



// -----------------------------------------------------------------------------
//
// uriParse - mqtt[s]://[user[:pass]@]host[:port]/topic; false: it is not one, and uP->buf is NULL
//
static bool uriParse(const char* uri, MqttUri* uP)
{
  memset(uP, 0, sizeof(*uP));

  const char* rest;

  if (strncmp(uri, "mqtt://", 7) == 0)
  {
    uP->port = 1883;
    rest     = &uri[7];
  }
  else if (strncmp(uri, "mqtts://", 8) == 0)
  {
    uP->tls  = true;
    uP->port = 8883;
    rest     = &uri[8];
  }
  else
    return false;

  if ((uP->buf = strdup(rest)) == NULL)
    return false;

  if (uriPartsParse(uP) == true)
    return true;

  free(uP->buf);
  uP->buf = NULL;
  return false;
}



// -----------------------------------------------------------------------------
//
// infoSettings - MQTT-QoS, MQTT-Version and MQTT-Retain (an extension: the retain flag) out of the notifierInfo JSON text
//
// The broker validated them when the Subscription was created; a key this plugin does not know is
// not its business (receiverInfo-like keys belong to the envelope, which the broker built).
//
static void infoSettings(const char* info, int* qosP, int* versionP, bool* retainP)
{
  *qosP     = 0;
  *versionP = MQTT_PROTOCOL_V5;                       // § 7.2 Table 7.2-1: the default is mqtt5.0
  *retainP  = false;

  if (info == NULL)
    return;

  CorAlloc ka;
  CorJson  cj;
  char     buf[4096];
  char*    text = strdup(info);

  if (text == NULL)
    return;

  corAllocBufferInit(&ka, buf, sizeof(buf), 4096, NULL, "mqtt notifierInfo");
  corJsonCreate(&cj, &ka);

  CorNode* arrayP = corJsonParse(&cj, text);

  for (CorNode* pairP = ((arrayP != NULL) && (arrayP->type == CorArray)) ? arrayP->value.head : NULL; pairP != NULL; pairP = pairP->next)
  {
    CorNode* keyP = corTreeLookup(pairP, "key");
    CorNode* valP = corTreeLookup(pairP, "value");

    if ((keyP == NULL) || (keyP->type != CorString) || (valP == NULL) || (valP->type != CorString))
      continue;

    if (strcasecmp(keyP->value.s, "MQTT-QoS") == 0)
    {
      long qos = strtol(valP->value.s, NULL, 10);
      if ((qos >= 0) && (qos <= 2))
        *qosP = (int) qos;
    }
    else if (strcasecmp(keyP->value.s, "MQTT-Retain") == 0)
      *retainP = (strcmp(valP->value.s, "true") == 0);
    else if (strcasecmp(keyP->value.s, "MQTT-Version") == 0)
    {
      if (strcasecmp(valP->value.s, "mqtt3.1.1") == 0)
        *versionP = MQTT_PROTOCOL_V311;
      else if (strcasecmp(valP->value.s, "mqtt5.0") == 0)
        *versionP = MQTT_PROTOCOL_V5;
    }
  }

  corAllocBufferReset(&ka, false);
  free(text);
}



// -----------------------------------------------------------------------------
//
// libInit - mosquitto_lib_init, once per process, whichever thread gets here first
//
// mosquitto_lib_init is not thread-safe, and two notifications on two threads can be the first at
// the same moment.
//
static int  libInitResult = -1;

static void libInitOnce(void)
{
  libInitResult = (mosquitto_lib_init() == MOSQ_ERR_SUCCESS) ? 0 : -1;
}

static int libInit(void)
{
  static pthread_once_t once = PTHREAD_ONCE_INIT;

  pthread_once(&once, libInitOnce);
  return libInitResult;
}



// -----------------------------------------------------------------------------
//
// PubState / onPublish - libmosquitto's word that the message has gone: written to the socket (QoS 0),
// acknowledged (QoS 1, PUBACK), completed (QoS 2, PUBCOMP)
//
// An acknowledgement may be a refusal: MQTT 5 has a reason code in it, 0x80 and up for "not taken" (not authorized,
// quota exceeded, ...). MQTT 3.1.1 has no way to say it.
//
typedef struct PubState
{
  int   mid;
  bool  published;
  int   refused;                                     // MQTT 5: the server's reason code for not taking it, 0: none
  int   barrierMid;                                  // QoS 0: the UNSUBSCRIBE behind the PUBLISH
  bool  barrierDone;
} PubState;

static void onPublish(struct mosquitto* mosq, void* obj, int mid, int reasonCode, const mosquitto_property* propsP)
{
  (void) mosq;
  (void) propsP;

  PubState* psP = (PubState*) obj;

  if (mid != psP->mid)
    return;

  if (reasonCode >= 0x80)
    psP->refused = reasonCode;
  else
    psP->published = true;
}

static void onUnsubscribe(struct mosquitto* mosq, void* obj, int mid)
{
  (void) mosq;

  PubState* psP = (PubState*) obj;

  if (mid == psP->barrierMid)
    psP->barrierDone = true;
}



// -----------------------------------------------------------------------------
//
// nowMs - monotonic milliseconds
//
static int64_t nowMs(void)
{
  struct timespec ts;

  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (int64_t) ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}



// -----------------------------------------------------------------------------
//
// loopOnce - what mosquitto_loop does, with poll: read, write and keep the connection alive; ms at most without anything to do
//
// mosquitto_loop uses select, and refuses a connection whose file descriptor is 1024 or higher: a broker with a thousand
// HTTP clients connected would have no MQTT. wakeFd: readable when another thread has something for the connection to
// send; -1: there is no other thread.
//
static int loopOnce(struct mosquitto* mosq, int wakeFd, int ms)
{
  int sock = mosquitto_socket(mosq);

  if (sock < 0)
    return MOSQ_ERR_NO_CONN;

  struct pollfd fdV[2] = { { sock, POLLIN, 0 }, { wakeFd, POLLIN, 0 } };
  int           rc     = MOSQ_ERR_SUCCESS;

  if (mosquitto_want_write(mosq) == true)
    fdV[0].events |= POLLOUT;

  poll(fdV, 2, ms);

  if (fdV[1].revents != 0)
  {
    eventfd_t n;
    eventfd_read(wakeFd, &n);
  }

  if ((fdV[0].revents & ~POLLOUT) != 0)               // POLLERR, POLLHUP: the read says what it is
    rc = mosquitto_loop_read(mosq, 1);

  if ((rc == MOSQ_ERR_SUCCESS) && ((fdV[0].revents & POLLOUT) != 0))
    rc = mosquitto_loop_write(mosq, 1);

  return (rc == MOSQ_ERR_SUCCESS) ? mosquitto_loop_misc(mosq) : rc;
}



// -----------------------------------------------------------------------------
//
// loopUntil - libmosquitto's loop pumped until *doneP (NULL: until the connection is closed), or the time is out
//
// By the clock, not by the number of loops: a loop returns as soon as anything has been read or written.
//
static void loopUntil(struct mosquitto* mosq, const bool* doneP, const int* refusedP, int timeoutMs)
{
  int64_t endMs = nowMs() + timeoutMs;

  while (((doneP == NULL) || ((*doneP == false) && (*refusedP == 0))) && (nowMs() < endMs))
  {
    if (loopOnce(mosq, -1, 100) != MOSQ_ERR_SUCCESS)   // MOSQ_ERR_NO_CONN: closed
      break;
  }
}



// -----------------------------------------------------------------------------
//
// mqttNotify - one notification: connect, publish, wait until it has gone, disconnect
//
static int mqttNotify(const char* url, const char* payload, const char* info, bool tlsInsecure)
{
  if (libInit() != 0)
    return BRIDGE_ERR;

  MqttUri u;

  if (uriParse(url, &u) == false)
  {
    COR_W("mqtt: notification endpoint '%s' is not mqtt[s]://[user[:pass]@]host[:port]/topic", url);
    return BRIDGE_BAD_INPUT;
  }

  int  qos;
  int  version;
  bool retain;
  infoSettings(info, &qos, &version, &retain);

  PubState          pub  = { -1, false, 0, -1, false };
  struct mosquitto* mosq = mosquitto_new(NULL, true, &pub);    // client id generated, clean session
  if (mosq == NULL)
  {
    free(u.buf);
    return BRIDGE_ERR;
  }

  bool ok = false;

  do
  {
    if (mosquitto_int_option(mosq, MOSQ_OPT_PROTOCOL_VERSION, version) != MOSQ_ERR_SUCCESS)
      break;

    if ((u.user != NULL) && (mosquitto_username_pw_set(mosq, u.user, u.pass) != MOSQ_ERR_SUCCESS))
      break;

    if (u.tls == true)
    {
      if (mosquitto_tls_set(mosq, NULL, "/etc/ssl/certs", NULL, NULL, NULL) != MOSQ_ERR_SUCCESS)
        break;

      if (tlsInsecure == true)                         // --insecureNotif: a self-signed endpoint is accepted
      {
        mosquitto_tls_opts_set(mosq, 0, NULL, NULL);   // SSL_VERIFY_NONE
        mosquitto_tls_insecure_set(mosq, true);
      }
    }

    mosquitto_publish_v5_callback_set(mosq, onPublish);   // for 3.1.1 too: reason code 0
    mosquitto_unsubscribe_callback_set(mosq, onUnsubscribe);

    if (mosquitto_connect(mosq, u.host, u.port, 30) != MOSQ_ERR_SUCCESS)
      break;

    if (mosquitto_publish(mosq, &pub.mid, u.topic, strlen(payload), payload, qos, retain) != MOSQ_ERR_SUCCESS)
      break;

    //
    // Pump the loop until libmosquitto says the message has gone (onPublish) - not a guess at it from the
    // socket: over TLS the handshake ends inside the loop, and until it does the PUBLISH waits in the
    // queue with nothing to write (want_write false) - a "flushed" that has sent nothing.
    //
    loopUntil(mosq, &pub.published, &pub.refused, 5000);
    ok = pub.published;

    if (pub.refused != 0)
      COR_W("mqtt: %s:%d refused a notification to '%s': %s", u.host, u.port, u.topic, mosquitto_reason_string(pub.refused));

    //
    // QoS 0 has no acknowledgement: "gone" is only "written". A disconnect then can lose it - over TLS the
    // broker's session tickets sit unread, closing the socket sends a RST, and the broker discards what it
    // had received and not yet read: the PUBLISH (an immediate disconnect lost every one). A barrier: an
    // UNSUBSCRIBE of a topic nobody has, behind the PUBLISH. The broker handles a connection's packets in
    // order, so its UNSUBACK says the PUBLISH has been routed - and reading it drained what was pending.
    //
    if ((ok == true) && (qos == 0))
    {
      ok = false;

      if (mosquitto_unsubscribe(mosq, &pub.barrierMid, "$coraine/notify-barrier") == MOSQ_ERR_SUCCESS)
      {
        loopUntil(mosq, &pub.barrierDone, &pub.refused, 5000);
        ok = pub.barrierDone;
      }
    }

    //
    // A clean DISCONNECT: the loop pumped until the connection is closed - mosquitto_disconnect only
    // queues the packet, and destroying the connection right after it sends nothing
    //
    mosquitto_disconnect(mosq);
    loopUntil(mosq, NULL, NULL, 2000);
  } while (0);

  mosquitto_destroy(mosq);

  if (ok == false)
    COR_W("mqtt: notification failed: host=%s port=%d topic=%s", u.host, u.port, u.topic);

  free(u.buf);

  return (ok == true) ? BRIDGE_OK : BRIDGE_ERR;
}



// -----------------------------------------------------------------------------
//
// MqttEcho - MQTT 3.1.1 only: a payload published on a topic the Bridge subscribes to - the server sends it back
//
typedef struct MqttEcho
{
  struct MqttEcho*  next;
  int               len;
  char              payload[];
} MqttEcho;



// -----------------------------------------------------------------------------
//
// MqttChannel - one topic a Bridge carries
//
typedef struct MqttChannel
{
  char*                topic;
  BridgeDirection      direction;
  int                  qos;
  MqttEcho*            echoes;          // published and not back yet, the oldest first
  int                  echoCount;
  struct MqttChannel*  next;
} MqttChannel;



// -----------------------------------------------------------------------------
//
// MqttLink - one connection: libmosquitto's, and the thread that serves it
//
typedef struct MqttLink
{
  struct mosquitto*  mosq;
  struct MqttConn*   cnP;              // the Bridge it is made for
  pthread_t          thread;
  int                wakeFd;           // an eventfd: there is something to be sent, from another thread
  int                attempts;         // connects since the last one that worked; the thread's own
  bool               stop;             // under mutex
  pthread_mutex_t    mutex;
  pthread_cond_t     cond;             // stop is set
} MqttLink;



// -----------------------------------------------------------------------------
//
// MqttConn - a Bridge: one connection and its Channels (under mtx: the broker adds them, the connection's thread
// reads them)
//
// The plugin's own Bridge - the configuration file's, alias "mqtt" - is fileConn. A Bridge made over the broker's
// API (bridgeAdd, bridge ABI 17) is one of its own, on the instances list, its alias what the broker gave it.
//
typedef struct MqttConn
{
  char*               alias;           // the bridgeName of its upcalls
  MqttLink*           linkP;           // NULL: no server
  int                 version;
  char                serverDesc[256]; // host:port, for the log - never the credentials
  char                clientId[128];   // "" - libmosquitto makes one
  MqttChannel*        channels;
  pthread_mutex_t     mtx;
  struct MqttConn*    next;            // the instances list
} MqttConn;

static MqttConn         fileConn      = { "mqtt", NULL, MQTT_PROTOCOL_V5, "", "", NULL, PTHREAD_MUTEX_INITIALIZER, NULL };
static MqttConn*        instances     = NULL;
static pthread_mutex_t  instanceMutex = PTHREAD_MUTEX_INITIALIZER;



// -----------------------------------------------------------------------------
//
// nowNs - the wall clock in nanoseconds: MQTT messages carry no time of their own
//
static int64_t nowNs(void)
{
  struct timespec ts;

  clock_gettime(CLOCK_REALTIME, &ts);
  return (int64_t) ts.tv_sec * 1000000000 + ts.tv_nsec;
}



// -----------------------------------------------------------------------------
//
// echoesDrop - the n oldest payloads that are expected back, forgotten; under the MqttConn's mtx
//
static void echoesDrop(MqttChannel* cP, int n)
{
  for (; n > 0; n--)
  {
    MqttEcho* eP = cP->echoes;

    cP->echoes     = eP->next;
    cP->echoCount -= 1;
    free(eP);
  }
}



// -----------------------------------------------------------------------------
//
// echoAdd - a payload has been published on a topic that brings it back; under the MqttConn's mtx
//
// Of more than 1000 the oldest is forgotten: a server that does not send them back does not cost memory without end.
//
static void echoAdd(MqttChannel* cP, const char* payload, int len)
{
  MqttEcho*  eP    = malloc(sizeof(MqttEcho) + len);
  MqttEcho** lastP = &cP->echoes;

  if (eP == NULL)
    return;

  eP->next = NULL;
  eP->len  = len;
  memcpy(eP->payload, payload, len);

  while (*lastP != NULL)
    lastP = &(*lastP)->next;

  *lastP         = eP;
  cP->echoCount += 1;

  if (cP->echoCount > 1000)
    echoesDrop(cP, 1);
}



// -----------------------------------------------------------------------------
//
// echoTake - is this message one the Bridge published? Then it is forgotten, and those published before it: the server
// keeps the order of a topic, so they are not coming any more. Under the MqttConn's mtx
//
static bool echoTake(MqttChannel* cP, const char* payload, int len)
{
  int n = 1;

  for (MqttEcho* eP = cP->echoes; eP != NULL; eP = eP->next, n++)
  {
    if ((eP->len == len) && (memcmp(eP->payload, payload, len) == 0))
    {
      echoesDrop(cP, n);
      return true;
    }
  }

  return false;
}



// -----------------------------------------------------------------------------
//
// channelFree -
//
static void channelFree(MqttChannel* cP)
{
  echoesDrop(cP, cP->echoCount);
  free(cP->topic);
  free(cP);
}



// -----------------------------------------------------------------------------
//
// channelFind - under cnP->mtx
//
static MqttChannel* channelFind(MqttConn* cnP, const char* topic)
{
  for (MqttChannel* cP = cnP->channels; cP != NULL; cP = cP->next)
  {
    if (strcmp(cP->topic, topic) == 0)
      return cP;
  }

  return NULL;
}



// -----------------------------------------------------------------------------
//
// channelSubscribe - one inbound topic, on the live connection; under cnP->mtx
//
static void channelSubscribe(MqttConn* cnP, MqttChannel* cP)
{
  if (cP->direction == BridgeDirectionOut)
    return;

  int rc = (cnP->version == MQTT_PROTOCOL_V5) ? mosquitto_subscribe_v5(cnP->linkP->mosq, NULL, cP->topic, cP->qos, MQTT_SUB_OPT_NO_LOCAL, NULL)
                                              : mosquitto_subscribe(cnP->linkP->mosq, NULL, cP->topic, cP->qos);

  eventfd_write(cnP->linkP->wakeFd, 1);

  if ((rc != MOSQ_ERR_SUCCESS) && (rc != MOSQ_ERR_NO_CONN))   // not connected yet: onConnect subscribes it
    COR_W("mqtt '%s': cannot subscribe to '%s': %s", cnP->alias, cP->topic, mosquitto_strerror(rc));
}



// -----------------------------------------------------------------------------
//
// onConnect - the connection's thread: (re)connected - every inbound topic is subscribed again
//
static void onConnect(struct mosquitto* mosq, void* userdata, int rc)
{
  MqttLink* linkP = (MqttLink*) userdata;
  MqttConn* cnP   = linkP->cnP;

  (void) mosq;

  if (rc != 0)
  {
    COR_W("mqtt '%s': %s refused the connection: %s", cnP->alias, cnP->serverDesc,
          (cnP->version == MQTT_PROTOCOL_V5) ? mosquitto_reason_string(rc) : mosquitto_connack_string(rc));
    return;
  }

  linkP->attempts = 0;

  pthread_mutex_lock(&cnP->mtx);
  if (cnP->linkP == linkP)                            // not a rebuild's new connection before it is swapped in
  {
    COR_V("mqtt '%s': connected to %s", cnP->alias, cnP->serverDesc);
    for (MqttChannel* cP = cnP->channels; cP != NULL; cP = cP->next)
      channelSubscribe(cnP, cP);
  }
  pthread_mutex_unlock(&cnP->mtx);
}



// -----------------------------------------------------------------------------
//
// onDisconnect - the connection's thread: linkServe reconnects
//
static void onDisconnect(struct mosquitto* mosq, void* userdata, int rc)
{
  MqttLink* linkP = (MqttLink*) userdata;
  MqttConn* cnP   = linkP->cnP;

  (void) mosq;

  if (rc != 0)
    COR_W("mqtt '%s': lost the connection to %s - reconnecting", cnP->alias, cnP->serverDesc);

  //
  // What was published with QoS 0 and is not back yet is lost with the subscription; the rest is sent again
  //
  pthread_mutex_lock(&cnP->mtx);
  for (MqttChannel* cP = (cnP->linkP == linkP) ? cnP->channels : NULL; cP != NULL; cP = cP->next)
  {
    if (cP->qos == 0)
      echoesDrop(cP, cP->echoCount);
  }
  pthread_mutex_unlock(&cnP->mtx);
}



// -----------------------------------------------------------------------------
//
// jsonOf - a payload as JSON text: as it is when it parses, else a JSON string; malloc'd. NULL: out of memory
//
static char* jsonOf(const char* payload, int len)
{
  char* text  = malloc(len + 1);
  char* probe = malloc(len + 1);

  if ((text == NULL) || (probe == NULL))
  {
    free(text);
    free(probe);
    return NULL;
  }

  if (len > 0)                                        // an empty message has no payload pointer
    memcpy(text, payload, len);
  text[len] = 0;
  memcpy(probe, text, len + 1);

  //
  // corJsonParse works in place, on a copy, and the answer is only "does it parse". It stops at a NUL: with one
  // in the payload it would answer for what is before it
  //
  CorAlloc ka;
  CorJson  cj;
  char     buf[8192];
  bool     isJson;

  corAllocBufferInit(&ka, buf, sizeof(buf), 8192, NULL, "mqtt payload");
  corJsonCreate(&cj, &ka);
  isJson = (memchr(text, 0, len) == NULL) && (corJsonParse(&cj, probe) != NULL);
  corAllocBufferReset(&ka, false);
  free(probe);

  if (isJson == true)
    return text;

  //
  // Not JSON - a bare word, a CSV line: the value is the text, as a JSON string
  //
  char* out = malloc(len * 6 + 3);
  char* oP  = out;

  if (out == NULL)
  {
    free(text);
    return NULL;
  }

  *oP++ = '"';
  for (int i = 0; i < len; i++)
  {
    unsigned char c = (unsigned char) text[i];

    if      (c == '"')   { *oP++ = '\\'; *oP++ = '"';  }
    else if (c == '\\')  { *oP++ = '\\'; *oP++ = '\\'; }
    else if (c == '\n')  { *oP++ = '\\'; *oP++ = 'n';  }
    else if (c == '\r')  { *oP++ = '\\'; *oP++ = 'r';  }
    else if (c == '\t')  { *oP++ = '\\'; *oP++ = 't';  }
    else if (c < 0x20)   { oP += sprintf(oP, "\\u%04x", c); }
    else                 *oP++ = c;
  }
  *oP++ = '"';
  *oP   = 0;

  free(text);
  return out;
}



// -----------------------------------------------------------------------------
//
// onMessage - the connection's thread: a message on a topic of ours becomes a sample of the Bridge's
//
static void onMessage(struct mosquitto* mosq, void* userdata, const struct mosquitto_message* msgP)
{
  MqttLink* linkP = (MqttLink*) userdata;
  MqttConn* cnP   = linkP->cnP;
  bool      echo  = false;
  bool      known = false;

  (void) mosq;

  pthread_mutex_lock(&cnP->mtx);
  MqttChannel* cP = (cnP->linkP == linkP) ? channelFind(cnP, msgP->topic) : NULL;   // a connection being replaced: nothing
  if ((cP != NULL) && (cP->direction != BridgeDirectionOut))
  {
    known = true;

    //
    // 3.1.1 has no no-local option: what this plugin published on the topic comes back, once
    //
    echo = echoTake(cP, (const char*) msgP->payload, msgP->payloadlen);
  }
  pthread_mutex_unlock(&cnP->mtx);

  if ((known == false) || (echo == true))
    return;

  char* json = jsonOf((const char*) msgP->payload, msgP->payloadlen);
  if (json == NULL)
    return;

  //
  // Outside the lock: the broker takes its own inside sampleIn
  //
  brokerP->sampleIn(cnP->alias, msgP->topic, json, nowNs());
  free(json);
}



// -----------------------------------------------------------------------------
//
// configLoad - the whole --bridgeConfig file, NUL-terminated; malloc'd. NULL: not readable
//
// All of it: the file holds every bridge's Channels (the broker takes up to 4 MiB), and a cut-off
// text does not parse - which read as "no server" and left every Channel dormant.
//
static char* configLoad(const char* path)
{
  FILE* fP = fopen(path, "r");
  if (fP == NULL)
    return NULL;

  char* text = NULL;
  long  size = (fseek(fP, 0, SEEK_END) == 0) ? ftell(fP) : -1;

  if ((size >= 0) && (fseek(fP, 0, SEEK_SET) == 0) && ((text = malloc(size + 1)) != NULL))
  {
    if (fread(text, 1, size, fP) == (size_t) size)
      text[size] = 0;
    else
    {
      free(text);
      text = NULL;
    }
  }

  fclose(fP);
  return text;
}



// -----------------------------------------------------------------------------
//
// serverParse - a Bridge's server: { "uri": "mqtt[s]://[user[:pass]@]host[:port]", "MQTT-Version", "clientId" }
//
// false, with why, for one that cannot be used.
//
static bool serverParse(CorNode* serverP, MqttUri* uP, char* clientId, int clientIdSize, int* versionP, char* why, int whySize)
{
  CorNode* uriP         = corTreeLookup(serverP, "uri");
  CorNode* versionNodeP = corTreeLookup(serverP, "MQTT-Version");
  CorNode* idP          = corTreeLookup(serverP, "clientId");

  *versionP = MQTT_PROTOCOL_V5;

  if ((uriP == NULL) || (uriP->type != CorString))
  {
    snprintf(why, whySize, "server.uri is missing - mqtt[s]://[user[:pass]@]host[:port]");
    return false;
  }

  //
  // A Subscription's URI with the topic left out: the parser wants one, so a placeholder goes on.
  // A path given here would be a topic, and topics are the Channels' - refused, not ignored.
  //
  const char* authority = strstr(uriP->value.s, "://");
  char        withTopic[1024];

  if ((authority == NULL) || (strchr(&authority[3], '/') != NULL))
  {
    snprintf(why, whySize, "server.uri '%s' is not mqtt[s]://[user[:pass]@]host[:port] - no topic: those are the Channels'", uriP->value.s);
    return false;
  }

  snprintf(withTopic, sizeof(withTopic), "%s/_", uriP->value.s);
  if (uriParse(withTopic, uP) == false)
  {
    snprintf(why, whySize, "server.uri '%s' is not mqtt[s]://[user[:pass]@]host[:port]", uriP->value.s);
    return false;
  }

  if ((versionNodeP != NULL) && (versionNodeP->type == CorString))
  {
    if      (strcasecmp(versionNodeP->value.s, "mqtt3.1.1") == 0) *versionP = MQTT_PROTOCOL_V311;
    else if (strcasecmp(versionNodeP->value.s, "mqtt5.0")   == 0) *versionP = MQTT_PROTOCOL_V5;
    else
    {
      snprintf(why, whySize, "server.MQTT-Version must be 'mqtt3.1.1' or 'mqtt5.0'");
      free(uP->buf);
      uP->buf = NULL;
      return false;
    }
  }

  snprintf(clientId, clientIdSize, "%s", ((idP != NULL) && (idP->type == CorString)) ? idP->value.s : "");
  return true;
}



// -----------------------------------------------------------------------------
//
// serverConfig - the plugin's own Bridge's connection, from the "mqtt" member of the --bridgeConfig file
//
// Returns false when there is no server - a Bridge for notifications only, which is fine - and
// sets *errorP when there is one that cannot be used.
//
static bool serverConfig(const char* configFile, MqttUri* uP, char* clientId, int clientIdSize, int* versionP, bool* errorP)
{
  char* text  = (configFile != NULL) ? configLoad(configFile) : NULL;
  bool  found = false;

  *errorP   = false;
  *versionP = MQTT_PROTOCOL_V5;

  if (text == NULL)
    return false;

  CorAlloc ka;
  CorJson  cj;
  char     buf[16 * 1024];

  corAllocBufferInit(&ka, buf, sizeof(buf), 16 * 1024, NULL, "mqtt config");
  corJsonCreate(&cj, &ka);

  CorNode* rootP   = corJsonParse(&cj, text);
  CorNode* bridgeP = (rootP   != NULL) ? corTreeLookup(rootP, "mqtt")     : NULL;
  CorNode* serverP = (bridgeP != NULL) ? corTreeLookup(bridgeP, "server") : NULL;

  if (serverP != NULL)
  {
    char why[512];

    found = true;

    if (serverParse(serverP, uP, clientId, clientIdSize, versionP, why, sizeof(why)) == false)
    {
      COR_E("mqtt: %s", why);
      *errorP = true;
    }
  }

  corAllocBufferReset(&ka, false);
  free(text);                                         // after the tree: its strings point into it
  return found;
}



// -----------------------------------------------------------------------------
//
// linkServe - a connection's thread: libmosquitto's loop, and a new attempt when there is no connection - after 1 s, then
//             2, 4, ... up to 30
//
// Not libmosquitto's own thread (mosquitto_loop_start): it never starts to try when the first attempt has failed - a
// server that came up after the broker was never connected to - and ends for good on some errors, a TLS handshake that
// failed one of them (libmosquitto 2.0.22).
//
static void* linkServe(void* vP)
{
  MqttLink* linkP = (MqttLink*) vP;
  int64_t   endMs = 0;                                // the time linkClose's DISCONNECT has to get out

  while (true)
  {
    int rc = loopOnce(linkP->mosq, linkP->wakeFd, 1000);

    pthread_mutex_lock(&linkP->mutex);

    if ((linkP->stop == false) && (rc != MOSQ_ERR_SUCCESS))
    {
      struct timespec until;
      int             delay = (linkP->attempts < 5) ? 1 << linkP->attempts : 30;

      clock_gettime(CLOCK_REALTIME, &until);
      until.tv_sec    += delay;
      linkP->attempts += 1;

      int waited = 0;
      while ((linkP->stop == false) && (waited == 0))
        waited = pthread_cond_timedwait(&linkP->cond, &linkP->mutex, &until);

      if (linkP->stop == false)
      {
        pthread_mutex_unlock(&linkP->mutex);
        mosquitto_reconnect_async(linkP->mosq);       // failed: the next loop says so
        continue;
      }
    }

    bool stop = linkP->stop;
    pthread_mutex_unlock(&linkP->mutex);

    if (stop == false)
      continue;

    if (endMs == 0)
      endMs = nowMs() + 2000;

    if ((rc != MOSQ_ERR_SUCCESS) || (nowMs() >= endMs))   // MOSQ_ERR_NO_CONN: closed
      return NULL;
  }
}



// -----------------------------------------------------------------------------
//
// linkFree - a connection without a thread, gone
//
static void linkFree(MqttLink* linkP)
{
  mosquitto_destroy(linkP->mosq);
  if (linkP->wakeFd >= 0) close(linkP->wakeFd);
  pthread_cond_destroy(&linkP->cond);
  pthread_mutex_destroy(&linkP->mutex);
  free(linkP);
}



// -----------------------------------------------------------------------------
//
// linkClose - a connection closed and gone; returns once its thread - the one calling sampleIn - is gone
//
static void linkClose(MqttLink* linkP)
{
  mosquitto_disconnect(linkP->mosq);
  eventfd_write(linkP->wakeFd, 1);

  pthread_mutex_lock(&linkP->mutex);
  linkP->stop = true;
  pthread_cond_signal(&linkP->cond);
  pthread_mutex_unlock(&linkP->mutex);

  pthread_join(linkP->thread, NULL);
  linkFree(linkP);
}



// -----------------------------------------------------------------------------
//
// linkNew - a connection for a Bridge, with its thread; NULL with why
//
// connect_async: the broker's startup does not wait for, or fail on, an MQTT server that is not up
// yet - the thread keeps trying, and the Channels are subscribed when it answers. Its callbacks get the
// connection (userdata); until it is the Bridge's they leave the Channels alone.
//
// A host name without an address is a server that is not up yet too, for the file's Bridge (a container's name exists
// when it has started). Over the API it is refused: somebody is there to read why.
//
static MqttLink* linkNew(MqttConn* cnP, MqttUri* uP, const char* clientId, int version, char* why, int whySize)
{
  MqttLink* linkP = calloc(1, sizeof(MqttLink));

  if (linkP == NULL)
  {
    snprintf(why, whySize, "out of memory");
    return NULL;
  }

  linkP->cnP    = cnP;
  linkP->wakeFd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  pthread_mutex_init(&linkP->mutex, NULL);
  pthread_cond_init(&linkP->cond, NULL);

  struct mosquitto* mosq = mosquitto_new((clientId[0] != 0) ? clientId : NULL, true, linkP);

  linkP->mosq = mosq;
  if ((mosq == NULL) || (linkP->wakeFd < 0))
  {
    snprintf(why, whySize, "cannot make an MQTT client");
    linkFree(linkP);
    return NULL;
  }

  mosquitto_threaded_set(mosq, true);                 // published on by the broker's threads, served by linkServe
  mosquitto_int_option(mosq, MOSQ_OPT_PROTOCOL_VERSION, version);
  if (uP->user != NULL)
    mosquitto_username_pw_set(mosq, uP->user, uP->pass);

  if (uP->tls == true)
    mosquitto_tls_set(mosq, NULL, "/etc/ssl/certs", NULL, NULL, NULL);

  mosquitto_connect_callback_set(mosq, onConnect);
  mosquitto_disconnect_callback_set(mosq, onDisconnect);
  mosquitto_message_callback_set(mosq, onMessage);

  int rc = mosquitto_connect_async(mosq, uP->host, uP->port, 30);
  if ((rc == MOSQ_ERR_EAI) && (cnP == &fileConn))
    COR_W("mqtt '%s': no address for %s yet - trying again", cnP->alias, uP->host);
  else if ((rc != MOSQ_ERR_SUCCESS) && (rc != MOSQ_ERR_ERRNO))   // ERRNO: not up yet - the thread retries
  {
    snprintf(why, whySize, "cannot connect to %s:%d: %s", uP->host, uP->port, mosquitto_strerror(rc));
    linkFree(linkP);
    return NULL;
  }

  if (pthread_create(&linkP->thread, NULL, linkServe, linkP) != 0)
  {
    snprintf(why, whySize, "cannot start the connection's thread");
    linkFree(linkP);
    return NULL;
  }

  return linkP;
}



// -----------------------------------------------------------------------------
//
// linkInstall - a new connection becomes the Bridge's (NULL: none does); the one it replaces, if any, is closed after,
// its Channels with it - the Bridge carries none after a rebuild
//
static void linkInstall(MqttConn* cnP, MqttLink* linkP, MqttUri* uP, const char* clientId, int version)
{
  pthread_mutex_lock(&cnP->mtx);

  MqttLink*    oldP     = cnP->linkP;
  MqttChannel* channels = cnP->channels;

  cnP->linkP    = linkP;
  cnP->channels = NULL;

  if (linkP != NULL)
  {
    cnP->version = version;
    snprintf(cnP->serverDesc, sizeof(cnP->serverDesc), "%s:%d", uP->host, uP->port);
    snprintf(cnP->clientId,   sizeof(cnP->clientId),   "%s", clientId);
    COR_V("mqtt '%s': connection to %s (MQTT %s)", cnP->alias, cnP->serverDesc, (version == MQTT_PROTOCOL_V5) ? "5.0" : "3.1.1");
  }

  pthread_mutex_unlock(&cnP->mtx);

  if (oldP != NULL)
    linkClose(oldP);

  while (channels != NULL)
  {
    MqttChannel* cP = channels;

    channels = cP->next;
    channelFree(cP);
  }
}



// -----------------------------------------------------------------------------
//
// channelInfoQos - MQTT-QoS out of a Channel's channelInfo: BRIDGE_OK, or BRIDGE_BAD_INPUT for a key or a value that
// does not fit and BRIDGE_ERR for no memory - and why
//
static int channelInfoQos(const char* info, int* qosP, const char** whyP)
{
  *qosP = 0;

  if (info == NULL)
    return BRIDGE_OK;

  CorAlloc ka;
  CorJson  cj;
  char     buf[4096];
  char*    text = strdup(info);
  bool     ok;

  if (text == NULL)
  {
    *whyP = "out of memory";
    return BRIDGE_ERR;
  }

  corAllocBufferInit(&ka, buf, sizeof(buf), 4096, NULL, "mqtt channelInfo");
  corJsonCreate(&cj, &ka);

  CorNode* arrayP = corJsonParse(&cj, text);
  ok    = (arrayP != NULL) && (arrayP->type == CorArray);
  *whyP = "channelInfo is not an array of {key, value}";

  for (CorNode* pairP = (ok == true) ? arrayP->value.head : NULL; (pairP != NULL) && (ok == true); pairP = pairP->next)
  {
    CorNode*    keyP = corTreeLookup(pairP, "key");
    CorNode*    valP = corTreeLookup(pairP, "value");
    const char* key  = ((keyP != NULL) && (keyP->type == CorString)) ? keyP->value.s : "";
    const char* val  = ((valP != NULL) && (valP->type == CorString)) ? valP->value.s : "";

    if (strcasecmp(key, "MQTT-QoS") == 0)
    {
      ok = ((strcmp(val, "0") == 0) || (strcmp(val, "1") == 0) || (strcmp(val, "2") == 0));
      if (ok == true)
        *qosP = val[0] - '0';
      else
        *whyP = "MQTT-QoS must be '0', '1' or '2'";
    }
    else
    {
      ok    = false;
      *whyP = "unknown key (MQTT-QoS is the one there is)";
    }
  }

  corAllocBufferReset(&ka, false);
  free(text);
  return (ok == true) ? BRIDGE_OK : BRIDGE_BAD_INPUT;
}



// -----------------------------------------------------------------------------
//
// connChannelAdd - a Bridge starts carrying a topic
//
static int connChannelAdd(MqttConn* cnP, const char* endpoint, BridgeChannelKind kind, BridgeDirection direction, const char* info)
{
  const char* why = NULL;
  int         qos;

  if (kind != BridgeChannelTopic)
  {
    COR_E("mqtt '%s': '%s': MQTT carries topics only", cnP->alias, endpoint);
    return BRIDGE_UNSUPPORTED;
  }

  if (cnP->linkP == NULL)
  {
    COR_E("mqtt '%s': '%s': this Bridge has no server - set mqtt.server.uri in the bridge configuration", cnP->alias, endpoint);
    return BRIDGE_BAD_INPUT;
  }

  if ((endpoint[0] == 0) || (strpbrk(endpoint, "+#") != NULL))
  {
    COR_E("mqtt '%s': '%s' is not a topic a Channel can be - no + or # wildcards: a message finds its Channel by its topic", cnP->alias, endpoint);
    return BRIDGE_BAD_INPUT;
  }

  int r = channelInfoQos(info, &qos, &why);
  if (r != BRIDGE_OK)
  {
    COR_E("mqtt '%s': '%s': %s", cnP->alias, endpoint, why);
    return r;
  }

  pthread_mutex_lock(&cnP->mtx);

  if (channelFind(cnP, endpoint) != NULL)
  {
    pthread_mutex_unlock(&cnP->mtx);
    return BRIDGE_OK;
  }

  MqttChannel* cP = calloc(1, sizeof(MqttChannel));
  if ((cP == NULL) || ((cP->topic = strdup(endpoint)) == NULL))
  {
    free(cP);
    pthread_mutex_unlock(&cnP->mtx);
    return BRIDGE_ERR;
  }

  cP->direction = direction;
  cP->qos       = qos;
  cP->next      = cnP->channels;
  cnP->channels = cP;

  channelSubscribe(cnP, cP);  // a no-op until connected - onConnect subscribes everything then
  pthread_mutex_unlock(&cnP->mtx);

  return BRIDGE_OK;
}



// -----------------------------------------------------------------------------
//
// connChannelDel - a Bridge stops carrying a topic
//
static int connChannelDel(MqttConn* cnP, const char* endpoint)
{
  pthread_mutex_lock(&cnP->mtx);

  MqttChannel** prevPP = &cnP->channels;
  for (MqttChannel* cP = cnP->channels; cP != NULL; prevPP = &cP->next, cP = cP->next)
  {
    if (strcmp(cP->topic, endpoint) != 0)
      continue;

    *prevPP = cP->next;
    if (cP->direction != BridgeDirectionOut)
    {
      mosquitto_unsubscribe(cnP->linkP->mosq, NULL, cP->topic);
      eventfd_write(cnP->linkP->wakeFd, 1);
    }

    pthread_mutex_unlock(&cnP->mtx);
    channelFree(cP);
    return BRIDGE_OK;
  }

  pthread_mutex_unlock(&cnP->mtx);
  return BRIDGE_NOT_FOUND;
}



// -----------------------------------------------------------------------------
//
// connPublish - an attribute of a Bridge's Channel was written: publish it on the topic
//
// Does not block: libmosquitto queues it for the connection's thread, which sends it when connected.
//
static int connPublish(MqttConn* cnP, const char* endpoint, const char* json)
{
  pthread_mutex_lock(&cnP->mtx);

  MqttChannel* cP = channelFind(cnP, endpoint);
  if ((cP == NULL) || (cP->direction == BridgeDirectionIn))
  {
    pthread_mutex_unlock(&cnP->mtx);
    return BRIDGE_NOT_FOUND;
  }

  int len = strlen(json);
  int rc  = mosquitto_publish(cnP->linkP->mosq, NULL, cP->topic, len, json, cP->qos, false);

  eventfd_write(cnP->linkP->wakeFd, 1);

  //
  // Its echo waits for the lock (onMessage). One that was not published has none: remembered, it would be taken for
  // the next message of a device with the same value
  //
  if ((rc == MOSQ_ERR_SUCCESS) && (cnP->version != MQTT_PROTOCOL_V5) && (cP->direction == BridgeDirectionBoth))
    echoAdd(cP, json, len);

  pthread_mutex_unlock(&cnP->mtx);

  if (rc != MOSQ_ERR_SUCCESS)
  {
    COR_W("mqtt '%s': publish to '%s': %s", cnP->alias, endpoint, mosquitto_strerror(rc));
    return BRIDGE_ERR;
  }

  return BRIDGE_OK;
}



// -----------------------------------------------------------------------------
//
// The plugin's own Bridge - the file's
//
static int mqttChannelAddInfo(const char* endpoint, BridgeChannelKind kind, BridgeDirection direction, const char* info)
{
  return connChannelAdd(&fileConn, endpoint, kind, direction, info);
}

static int mqttChannelAdd(const char* endpoint, BridgeChannelKind kind, BridgeDirection direction)   // a host before ABI 9
{
  return connChannelAdd(&fileConn, endpoint, kind, direction, NULL);
}

static int mqttChannelDel(const char* endpoint)
{
  return connChannelDel(&fileConn, endpoint);
}

static int mqttPublish(const char* endpoint, const char* json)
{
  return connPublish(&fileConn, endpoint, json);
}



#if BRIDGE_ABI_VERSION >= 17
// -----------------------------------------------------------------------------
//
// optionsServer - a Bridge's bridgeOptions (bridgeAdd, bridgeUpdate): its server, as the file's "mqtt.server" -
// { "server": { "uri", "MQTT-Version", "clientId" } }. A Bridge over the API is for Channels: a server is
// mandatory. false, with why
//
static bool optionsServer(const char* configJson, MqttUri* uP, char* clientId, int clientIdSize, int* versionP, char* why, int whySize)
{
  char* text = strdup(configJson);

  if (text == NULL)
  {
    snprintf(why, whySize, "out of memory");
    return false;
  }

  CorAlloc ka;
  CorJson  cj;
  char     buf[8 * 1024];
  bool     ok = false;

  corAllocBufferInit(&ka, buf, sizeof(buf), 8 * 1024, NULL, "mqtt bridgeOptions");
  corJsonCreate(&cj, &ka);

  CorNode* rootP   = corJsonParse(&cj, text);
  CorNode* serverP = ((rootP != NULL) && (rootP->type == CorObject)) ? corTreeLookup(rootP, "server") : NULL;

  if ((serverP == NULL) || (serverP->type != CorObject))
    snprintf(why, whySize, "bridgeOptions.server is missing - { \"server\": { \"uri\": \"mqtt[s]://[user[:pass]@]host[:port]\" } }");
  else
    ok = serverParse(serverP, uP, clientId, clientIdSize, versionP, why, whySize);

  corAllocBufferReset(&ka, false);
  free(text);
  return ok;
}



// -----------------------------------------------------------------------------
//
// clientIdTaken - another Bridge of this plugin is the same client of the same server: the server would drop one
// for the other, over and over. Only the plugin can tell (corBridge ABI 17)
//
static bool clientIdTaken(MqttConn* selfP, MqttUri* uP, const char* clientId)
{
  char desc[256];

  if (clientId[0] == 0)                               // libmosquitto makes a unique one
    return false;

  snprintf(desc, sizeof(desc), "%s:%d", uP->host, uP->port);

  bool taken = ((&fileConn != selfP) && (fileConn.linkP != NULL) && (strcmp(fileConn.serverDesc, desc) == 0) && (strcmp(fileConn.clientId, clientId) == 0));

  pthread_mutex_lock(&instanceMutex);
  for (MqttConn* cnP = instances; (cnP != NULL) && (taken == false); cnP = cnP->next)
  {
    if ((cnP != selfP) && (strcmp(cnP->serverDesc, desc) == 0) && (strcmp(cnP->clientId, clientId) == 0))
      taken = true;
  }
  pthread_mutex_unlock(&instanceMutex);

  return taken;
}



// -----------------------------------------------------------------------------
//
// mqttBridgeAdd - a Bridge made over the broker's API: its own connection, to the server of its bridgeOptions
//
static int mqttBridgeAdd(const char* alias, const char* configJson, void** instancePP, char* errBuf, int errBufLen)
{
  MqttUri u;
  char    clientId[128];
  int     version;

  memset(&u, 0, sizeof(u));

  if (optionsServer(configJson, &u, clientId, sizeof(clientId), &version, errBuf, errBufLen) == false)
    return BRIDGE_BAD_INPUT;

  if (clientIdTaken(NULL, &u, clientId) == true)
  {
    snprintf(errBuf, errBufLen, "another Bridge is client '%s' of %s:%d already - give this one a clientId of its own", clientId, u.host, u.port);
    free(u.buf);
    return BRIDGE_BAD_INPUT;
  }

  MqttConn* cnP = calloc(1, sizeof(MqttConn));

  if ((cnP == NULL) || ((cnP->alias = strdup(alias)) == NULL))
  {
    free(cnP);
    free(u.buf);
    snprintf(errBuf, errBufLen, "out of memory");
    return BRIDGE_ERR;
  }

  pthread_mutex_init(&cnP->mtx, NULL);

  MqttLink* linkP = linkNew(cnP, &u, clientId, version, errBuf, errBufLen);

  if (linkP == NULL)
  {
    free(u.buf);
    pthread_mutex_destroy(&cnP->mtx);
    free(cnP->alias);
    free(cnP);
    return BRIDGE_ERR;
  }

  linkInstall(cnP, linkP, &u, clientId, version);
  free(u.buf);

  pthread_mutex_lock(&instanceMutex);
  cnP->next = instances;
  instances = cnP;
  pthread_mutex_unlock(&instanceMutex);

  *instancePP = cnP;
  return BRIDGE_OK;
}



// -----------------------------------------------------------------------------
//
// mqttBridgeUpdate - the Bridge's connection rebuilt with new bridgeOptions: the new one made first, so a server
// that cannot be used leaves the Bridge as it was; on BRIDGE_OK it carries no Channel (the broker hands them over)
//
static int mqttBridgeUpdate(void* instanceP, const char* configJson, char* errBuf, int errBufLen)
{
  MqttConn* cnP = (MqttConn*) instanceP;
  MqttUri   u;
  char      clientId[128];
  int       version;

  memset(&u, 0, sizeof(u));

  if (optionsServer(configJson, &u, clientId, sizeof(clientId), &version, errBuf, errBufLen) == false)
    return BRIDGE_BAD_INPUT;

  if (clientIdTaken(cnP, &u, clientId) == true)
  {
    snprintf(errBuf, errBufLen, "another Bridge is client '%s' of %s:%d already - give this one a clientId of its own", clientId, u.host, u.port);
    free(u.buf);
    return BRIDGE_BAD_INPUT;
  }

  MqttLink* linkP = linkNew(cnP, &u, clientId, version, errBuf, errBufLen);

  if (linkP != NULL)
    linkInstall(cnP, linkP, &u, clientId, version);

  free(u.buf);
  return (linkP != NULL) ? BRIDGE_OK : BRIDGE_ERR;
}



// -----------------------------------------------------------------------------
//
// mqttBridgeDel - the Bridge's connection closed and the Bridge gone
//
static void mqttBridgeDel(void* instanceP)
{
  MqttConn* cnP = (MqttConn*) instanceP;

  pthread_mutex_lock(&instanceMutex);
  for (MqttConn** prevPP = &instances; *prevPP != NULL; prevPP = &(*prevPP)->next)
  {
    if (*prevPP == cnP)
    {
      *prevPP = cnP->next;
      break;
    }
  }
  pthread_mutex_unlock(&instanceMutex);

  linkInstall(cnP, NULL, NULL, NULL, 0);
  pthread_mutex_destroy(&cnP->mtx);
  free(cnP->alias);
  free(cnP);
}



// -----------------------------------------------------------------------------
//
// A Bridge's slots - as the plugin's own Bridge's
//
static int mqttInstChannelAdd(void* instanceP, const char* endpoint, BridgeChannelType type, BridgeChannelKind kind, BridgeDirection direction, const char* info)
{
  (void) type;
  return connChannelAdd((MqttConn*) instanceP, endpoint, kind, direction, info);
}

static int mqttInstChannelDel(void* instanceP, const char* endpoint)
{
  return connChannelDel((MqttConn*) instanceP, endpoint);
}

static int mqttInstPublish(void* instanceP, const char* endpoint, const char* json)
{
  return connPublish((MqttConn*) instanceP, endpoint, json);
}
#endif



// -----------------------------------------------------------------------------
//
// mqttInit -
//
// Notifications need no configuration - each Subscription carries its own server. The library is
// initialised here so a failure says so at startup, not on the first notification. Channels need
// the Bridge's server, mqtt.server in the bridge configuration.
//
static int mqttInit(const char* configFile, const BridgeBroker* _brokerP)
{
  brokerP = _brokerP;

  if (libInit() != 0)
  {
    COR_E("mqtt: mosquitto_lib_init failed");
    return BRIDGE_ERR;
  }

  //
  // A server configured: the Bridge's own connection, for its Channels. None: notifications only.
  //
  MqttUri u;
  char    clientId[128];
  char    why[512];
  int     version;
  bool    error;

  memset(&u, 0, sizeof(u));
  if (serverConfig(configFile, &u, clientId, sizeof(clientId), &version, &error) == false)
    return BRIDGE_OK;

  if (error == true)
  {
    free(u.buf);
    return BRIDGE_ERR;
  }

  MqttLink* linkP = linkNew(&fileConn, &u, clientId, version, why, sizeof(why));

  if (linkP != NULL)
    linkInstall(&fileConn, linkP, &u, clientId, version);
  else
    COR_E("mqtt: %s", why);

  free(u.buf);
  return (linkP != NULL) ? BRIDGE_OK : BRIDGE_ERR;
}



// -----------------------------------------------------------------------------
//
// mqttClose - the broker has taken every Bridge made over its API down already (bridgeDel)
//
static void mqttClose(void)
{
  linkInstall(&fileConn, NULL, NULL, NULL, 0);

  if (libInitResult == 0)
    mosquitto_lib_cleanup();

  brokerP = NULL;
}



// -----------------------------------------------------------------------------
//
// mqttVersionInfo -
//
static const char* mqttVersionInfo(void)
{
  static char info[64];
  int         major, minor, revision;

  mosquitto_lib_version(&major, &minor, &revision);
  snprintf(info, sizeof(info), "mqtt 0.1.0 (libmosquitto %d.%d.%d)", major, minor, revision);

  return info;
}



// -----------------------------------------------------------------------------
//
// bridgeRegister - the one symbol the broker looks for
//
void bridgeRegister(BridgeDriver* driverP)
{
  if (driverP->abiVersion < 1)
    driverP->abiVersion = 1;                         // a host from before the handshake

  driverP->alias       = "mqtt";
  driverP->version     = "0.1.0";
  driverP->args        = NULL;
  driverP->init        = mqttInit;
  driverP->close       = mqttClose;
  driverP->versionInfo = mqttVersionInfo;
  driverP->channelAdd  = mqttChannelAdd;
  driverP->channelDel  = mqttChannelDel;
  driverP->publish     = mqttPublish;

  if (driverP->abiVersion >= 9)
    driverP->channelAddInfo = mqttChannelAddInfo;

  //
  // ABI 10 - only where the HOST has the slots: it allocated this struct at its own size
  //
  if (driverP->abiVersion >= 10)
  {
    driverP->notifySchemes = "mqtt,mqtts";
    driverP->notify        = mqttNotify;
  }

#if BRIDGE_ABI_VERSION >= 17
  //
  // ABI 17 - more Bridges than the file's: one connection each, to the server of their bridgeOptions
  //
  if (driverP->abiVersion >= 17)
  {
    driverP->bridgeAdd      = mqttBridgeAdd;
    driverP->bridgeUpdate   = mqttBridgeUpdate;
    driverP->bridgeDel      = mqttBridgeDel;
    driverP->instChannelAdd = mqttInstChannelAdd;
    driverP->instChannelDel = mqttInstChannelDel;
    driverP->instPublish    = mqttInstPublish;
  }
#endif

  driverP->abiVersion  = BRIDGE_ABI_VERSION;
}
