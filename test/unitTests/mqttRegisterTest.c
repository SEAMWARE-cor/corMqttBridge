//
// FILE            mqttRegisterTest.c
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The plugin driven as the broker does it, against fakeMosquitto. The options of a subscription, the reason codes and the
// protocol numbers are MQTT 5's and 3.1.1's own: no-local is 4 (MQTT 5.0 § 3.8.3.1), a refusal is 0x80 and up (§ 2.4)
//
#include <stdio.h>                                    // snprintf
#include <stdlib.h>                                   // malloc, free
#include <string.h>                                   // memset

#include "mocks.h"                                    // mallocMock, strdupMock, callocMock, freadMock
#include "fakeMosquitto.h"                            // driver, driverStart, fake*

extern void bridgeRegister(BridgeDriver* driverP);

#define V5    "{ \"mqtt\": { \"server\": { \"uri\": \"mqtt://plant:1884\", \"clientId\": \"c1\" } } }"
#define V311  "{ \"mqtt\": { \"server\": { \"uri\": \"mqtt://plant\", \"MQTT-Version\": \"mqtt3.1.1\" } } }"



// -----------------------------------------------------------------------------
//
// Failures of the system: the n:th call fails, the others do not
//
static int failAt = 0;                                // 1: the next one

static void* mallocFails(size_t size)
{
  return (--failAt == 0) ? NULL : __real_malloc(size);
}

static void* callocFails(size_t n, size_t size)
{
  return (--failAt == 0) ? NULL : __real_calloc(n, size);
}

static char* strdupFails(const char* s)
{
  return (--failAt == 0) ? NULL : __real_strdup(s);
}

static size_t halfRead(void* buf, size_t size, size_t n, FILE* fP)
{
  (void) buf;
  (void) size;
  (void) fP;
  return n / 2;
}



COR_TEST(registerFillsWhatTheBrokerHas)
{
  BridgeDriver old = { 0 };

  bridgeRegister(&old);                               // a broker from before the handshake
  COR_CHECK_STR(old.alias, "mqtt");
  COR_CHECK_INT(old.abiVersion, BRIDGE_ABI_VERSION);
  COR_CHECK(old.channelAdd != NULL);
  COR_CHECK(old.channelAddInfo == NULL);
  COR_CHECK(old.notify == NULL);
  COR_CHECK(old.bridgeAdd == NULL);
  COR_CHECK_INT(strncmp(old.versionInfo(), "mqtt 0.1.0 (libmosquitto ", 25), 0);

  BridgeDriver ten = { .abiVersion = 10 };
  bridgeRegister(&ten);
  COR_CHECK(ten.channelAddInfo != NULL);
  COR_CHECK_STR(ten.notifySchemes, "mqtt,mqtts");
  COR_CHECK(ten.bridgeAdd == NULL);

  BridgeDriver current = { .abiVersion = BRIDGE_ABI_VERSION };
  bridgeRegister(&current);
  COR_CHECK(current.bridgeAdd != NULL);
}



// -----------------------------------------------------------------------------
//
// Notifications
//
COR_TEST(aNotification)
{
  fakeStart();
  COR_CHECK_INT(driverStart(NULL), BRIDGE_OK);
  COR_CHECK_STR(fakeSaid(), "");                      // no server: notifications only

  //
  // QoS 0: published, then the barrier - and mqtt5.0 (5) by default
  //
  COR_CHECK_INT(driver.notify("mqtt://plant/a/b", "{}", NULL, false), BRIDGE_OK);
  COR_CHECK_STR(fakeSaid(), "0 new - clean\n"
                            "0 option version 5\n"
                            "0 connect plant 1883\n"
                            "0 publish a/b {} qos0\n"
                            "0 unsubscribe $coraine/notify-barrier\n"
                            "0 disconnect\n"
                            "0 destroy\n");

  //
  // QoS 1: the acknowledgement is enough. 3.1.1 is protocol 4; keys in any case
  //
  fakeLoops = 0;
  COR_CHECK_INT(driver.notify("mqtt://u:p@plant:1884/t", "1",
                              "[{\"key\":\"mqtt-qos\",\"value\":\"1\"},{\"key\":\"MQTT-Version\",\"value\":\"mqtt3.1.1\"},{\"key\":\"MQTT-Retain\",\"value\":\"true\"}]",
                              false), BRIDGE_OK);
  COR_CHECK_STR(fakeSaid(), "1 new - clean\n"
                            "1 option version 4\n"
                            "1 user u p\n"
                            "1 connect plant 1884\n"
                            "1 publish t 1 qos1 retain\n"
                            "1 disconnect\n"
                            "1 destroy\n");

  //
  // TLS: the default port is another, the certificate is verified; --insecureNotif: it is not
  //
  fakeLoops = 0;
  COR_CHECK_INT(driver.notify("mqtts://u@plant/t", "1", "[{\"key\":\"MQTT-QoS\",\"value\":\"2\"},{\"key\":\"MQTT-Version\",\"value\":\"mqtt5.0\"}]", false), BRIDGE_OK);
  COR_CHECK_STR(fakeSaid(), "2 new - clean\n"
                            "2 option version 5\n"
                            "2 user u -\n"
                            "2 tls - /etc/ssl/certs\n"
                            "2 connect plant 8883\n"
                            "2 publish t 1 qos2\n"
                            "2 disconnect\n"
                            "2 destroy\n");
  fakeLoops = 0;
  COR_CHECK_INT(driver.notify("mqtts://plant/t", "1", NULL, true), BRIDGE_OK);
  COR_CHECK(strstr(fakeSaid(), "3 tls - /etc/ssl/certs\n3 tls_opts 0\n3 tls_insecure 1\n") != NULL);

  driver.close();
}



COR_TEST(notifierInfoThatIsNotForUs)
{
  static const char* infoV[] =
  {
    "not json",
    "{}",
    "[{\"key\":\"MQTT-QoS\",\"value\":\"3\"}]",
    "[{\"key\":\"MQTT-QoS\",\"value\":\"-1\"}]",
    "[{\"key\":\"MQTT-QoS\",\"value\":1}]",
    "[{\"key\":\"MQTT-QoS\"}]",
    "[{\"key\":7,\"value\":\"1\"}]",
    "[{\"value\":\"1\"}]",
    "[{\"key\":\"MQTT-Version\",\"value\":\"mqtt9\"},{\"key\":\"X\",\"value\":\"1\"},{\"key\":\"MQTT-Retain\",\"value\":\"no\"}]"
  };

  fakeStart();
  driverStart(NULL);

  for (unsigned int ix = 0; ix < sizeof(infoV) / sizeof(infoV[0]); ix++)
  {
    fakeConns = 0;
    fakeLoops = 0;
    COR_CHECK_INT(driver.notify("mqtt://h/t", "1", infoV[ix], false), BRIDGE_OK);

    const char* said = fakeSaid();
    COR_CHECK(strstr(said, "0 publish t 1 qos0\n") != NULL);
    COR_CHECK(strstr(said, "0 option version 5\n") != NULL);
  }

  fakeConns  = 0;
  fakeLoops  = 0;
  strdupMock = strdupFails;                           // 1: the URI, 2: the info - the defaults then
  failAt     = 2;
  COR_CHECK_INT(driver.notify("mqtt://h/t", "1", "[{\"key\":\"MQTT-QoS\",\"value\":\"1\"}]", false), BRIDGE_OK);
  COR_CHECK(strstr(fakeSaid(), "0 publish t 1 qos0\n") != NULL);
  driver.close();
}



COR_TEST(theUri)
{
  static const struct { const char* uri; const char* connect; } okV[] =
  {
    { "mqtt://h/t",                     "0 connect h 1883\n"      },
    { "mqtt://h:/t",                    "0 connect h 1883\n"      },    // RFC 3986 § 3.2.3: an empty port is the default
    { "mqtt://h:1/t",                   "0 connect h 1\n"         },
    { "mqtts://h:65535/t",              "0 connect h 65535\n"     },
    { "mqtt://[::1]/t",                 "0 connect ::1 1883\n"    },    // § 3.2.2: IPv6 in brackets
    { "mqtt://[fe80::2]:1884/t",        "0 connect fe80::2 1884\n"},
    { "mqtt://u:p@ss@[::1]:7/t",        "0 user u p@ss\n0 connect ::1 7\n" },
    { "mqtt://u:p:q@10.0.0.1/t/u",      "0 user u p:q\n0 connect 10.0.0.1 1883\n" }
  };
  static const char* badV[] =
  {
    "http://h/t", "mqtt:/h/t", "mqtt://h", "mqtt://h/", "mqtt:///t", "mqtt://:1883/t", "mqtt://u@/t", "mqtt://h:0/t", "mqtt://h:65536/t",
    "mqtt://h:x/t", "mqtt://h:1883x/t", "mqtt://h:-1/t", "mqtt://h: 1/t", "mqtt://::1/t", "mqtt://[::1/t", "mqtt://[::1]x/t", "mqtt://[]/t"
  };

  fakeStart();
  driverStart(NULL);

  for (unsigned int ix = 0; ix < sizeof(okV) / sizeof(okV[0]); ix++)
  {
    fakeConns = 0;
    fakeLoops = 0;
    COR_CHECK_INT(driver.notify(okV[ix].uri, "1", NULL, false), BRIDGE_OK);
    if (COR_CHECK(strstr(fakeSaid(), okV[ix].connect) != NULL) == false)
      COR_CHECK_STR(okV[ix].uri, okV[ix].connect);
  }

  for (unsigned int ix = 0; ix < sizeof(badV) / sizeof(badV[0]); ix++)
  {
    if (COR_CHECK_INT(driver.notify(badV[ix], "1", NULL, false), BRIDGE_BAD_INPUT) == false)
      COR_CHECK_STR(badV[ix], "refused");
    COR_CHECK_STR(fakeSaid(), "");
  }

  strdupMock = strdupFails;
  failAt     = 1;
  COR_CHECK(driver.notify("mqtt://h/t", "1", NULL, false) != BRIDGE_OK);
  driver.close();
}



COR_TEST(aNotificationThatFails)
{
  static const char* callV[] = { "new", "option", "user", "tls", "connect", "publish", "unsubscribe", "loop" };

  fakeStart();
  driverStart(NULL);

  for (unsigned int ix = 0; ix < sizeof(callV) / sizeof(callV[0]); ix++)
  {
    fakeConns = 0;
    fakeLoops = 0;
    fakeFail(callV[ix], MOSQ_ERR_INVAL);
    if (COR_CHECK_INT(driver.notify("mqtts://u:p@h/t", "1", NULL, false), BRIDGE_ERR) == false)
      COR_CHECK_STR(callV[ix], "failed");
    fakeFail(NULL, 0);

    if (ix > 0)
      COR_CHECK(strstr(fakeSaid(), "0 destroy\n") != NULL);
  }

  fakeConns    = 0;
  fakeLoops    = 0;
  fakeUnsubAck = 0;                                   // the barrier is never answered: 5 seconds, no more
  COR_CHECK_INT(driver.notify("mqtt://h/t", "1", NULL, false), BRIDGE_ERR);
  COR_CHECK(fakeLoops * fakeLoopMs <= 7000);
  driver.close();
}



//
// 0x87: not authorized. The server has acknowledged the message, and not taken it
//
COR_TEST(aNotificationTheServerRefuses)
{
  fakeStart();
  driverStart(NULL);

  fakeAckCode = 0x87;
  COR_CHECK_INT(driver.notify("mqtt://h/t", "1", "[{\"key\":\"MQTT-QoS\",\"value\":\"1\"}]", false), BRIDGE_ERR);
  COR_CHECK(fakeLoops < 5);                           // known at once, not after a timeout

  fakeConns   = 0;
  fakeLoops   = 0;
  fakeAckCode = 0x10;                                 // no matching subscribers: a success
  COR_CHECK_INT(driver.notify("mqtt://h/t", "1", "[{\"key\":\"MQTT-QoS\",\"value\":\"1\"}]", false), BRIDGE_OK);
  driver.close();
}



//
// A loop returns as soon as something was read or written: many are not much time. And slow ones are not to be counted either
//
COR_TEST(aNotificationIsWaitedForByTheClock)
{
  fakeStart();
  driverStart(NULL);

  fakeAckAt = 200;                                    // 200 loops of 1 ms
  fakeLoopMs = 1;
  COR_CHECK_INT(driver.notify("mqtt://h/t", "1", "[{\"key\":\"MQTT-QoS\",\"value\":\"1\"}]", false), BRIDGE_OK);

  fakeLoops  = 0;
  fakeAckAt  = -1;
  fakeLoopMs = 1000;
  COR_CHECK_INT(driver.notify("mqtt://h/t", "1", "[{\"key\":\"MQTT-QoS\",\"value\":\"1\"}]", false), BRIDGE_ERR);
  COR_CHECK_INT(fakeLoops, 5 + 2);                    // 5 s for the acknowledgement, 2 s for the close
  driver.close();
}



// -----------------------------------------------------------------------------
//
// Channels
//
COR_TEST(aChannelMqtt5)
{
  fakeStart();
  COR_CHECK_INT(driverStart(V5), BRIDGE_OK);
  COR_CHECK_STR(fakeSaid(), "0 new c1 clean\n0 threaded 1\n0 option version 5\n0 connect_async plant 1884\n0 thread\n");

  fakeFail("subscribe_v5", MOSQ_ERR_NO_CONN);         // not connected yet
  COR_CHECK_INT(driver.channelAdd("in", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAddInfo("both", BridgeChannelTopic, BridgeDirectionBoth, "[{\"key\":\"mqtt-qos\",\"value\":\"1\"}]"), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAddInfo("out", BridgeChannelTopic, BridgeDirectionOut, "[{\"key\":\"MQTT-QoS\",\"value\":\"2\"}]"), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("in", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);      // it is there already
  fakeFail(NULL, 0);
  fakeSaid();

  fakeConnected(0, 0x87);                             // refused: nothing to subscribe
  COR_CHECK_STR(fakeSaid(), "");
  fakeConnected(0, 0);
  COR_CHECK_STR(fakeSaid(), "0 subscribe_v5 both qos1 options4\n0 subscribe_v5 in qos0 options4\n");

  fakeMessage(0, "in", "42.5");
  fakeMessage(0, "both", "{\"a\":1}");
  fakeMessage(0, "out", "1");                         // not one to listen to
  fakeMessage(0, "other", "1");
  COR_CHECK_STR(testBrokerSaid(), "sampleIn mqtt in 42.5 1000000000000\n"
                                  "sampleIn mqtt both {\"a\":1} 1000000000000\n");
  testBrokerForget();

  COR_CHECK_INT(driver.publish("both", "7"), BRIDGE_OK);
  COR_CHECK_INT(driver.publish("out", "8"), BRIDGE_OK);
  COR_CHECK_INT(driver.publish("in", "9"), BRIDGE_NOT_FOUND);
  COR_CHECK_INT(driver.publish("other", "9"), BRIDGE_NOT_FOUND);
  COR_CHECK_STR(fakeSaid(), "0 publish both 7 qos1\n0 publish out 8 qos2\n");
  fakeMessage(0, "both", "7");                        // MQTT 5's no-local: what comes is from somebody else
  COR_CHECK_STR(testBrokerSaid(), "sampleIn mqtt both 7 1000000000000\n");

  fakeFail("publish", MOSQ_ERR_NO_CONN);
  COR_CHECK_INT(driver.publish("out", "8"), BRIDGE_ERR);
  fakeFail("subscribe_v5", MOSQ_ERR_INVAL);           // a subscription that cannot be made is said in the log
  COR_CHECK_INT(driver.channelAdd("late", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);
  fakeFail(NULL, 0);
  fakeSaid();

  COR_CHECK_INT(driver.channelDel("in"), BRIDGE_OK);
  COR_CHECK_INT(driver.channelDel("in"), BRIDGE_NOT_FOUND);
  COR_CHECK_INT(driver.channelDel("out"), BRIDGE_OK);
  COR_CHECK_STR(fakeSaid(), "0 unsubscribe in\n");

  fakeDisconnected(0, 0);
  driver.close();
  COR_CHECK_STR(fakeSaid(), "0 disconnect\n0 join\n0 destroy\n");
}



COR_TEST(whatAPayloadBecomes)
{
  static const struct { const char* payload; int len; const char* json; } payloadV[] =
  {
    { "running",               7, "\"running\""                    },
    { "",                      0, "\"\""                           },
    { "a\"b\\c\nd\re\tf\x01",  12, "\"a\\\"b\\\\c\\nd\\re\\tf\\u0001\"" },
    { "1;2",                   3, "\"1;2\""                        },
    { "1\0002",                3, "\"1\\u00002\""                  },    // the number 1 is not what was sent
    { "null",                  4, "null"                           },
    { "[1,2",                  4, "\"[1,2\""                       }
  };

  fakeStart();
  driverStart(V5);
  driver.channelAdd("t", BridgeChannelTopic, BridgeDirectionIn);

  for (unsigned int ix = 0; ix < sizeof(payloadV) / sizeof(payloadV[0]); ix++)
  {
    char expected[128];

    testBrokerForget();
    fakeMessageBytes(0, "t", (payloadV[ix].len > 0) ? payloadV[ix].payload : NULL, payloadV[ix].len);
    snprintf(expected, sizeof(expected), "sampleIn mqtt t %s 1000000000000\n", payloadV[ix].json);
    COR_CHECK_STR(testBrokerSaid(), expected);
  }

  //
  // Without memory the message is lost - it does not come in as something else
  //
  testBrokerForget();
  mallocMock = mallocFails;
  failAt     = 1;
  fakeMessage(0, "t", "42");
  failAt     = 2;
  fakeMessage(0, "t", "42");
  failAt     = 3;
  fakeMessage(0, "t", "word");
  COR_CHECK_STR(testBrokerSaid(), "");
  mallocMock = NULL;
  driver.close();
}



//
// MQTT 3.1.1 has no no-local: every publication on a topic subscribed to comes back
//
COR_TEST(theEchoOf311)
{
  fakeStart();
  COR_CHECK_INT(driverStart(V311), BRIDGE_OK);
  COR_CHECK_STR(fakeSaid(), "0 new - clean\n0 threaded 1\n0 option version 4\n0 connect_async plant 1883\n0 thread\n");

  driver.channelAdd("t", BridgeChannelTopic, BridgeDirectionBoth);
  driver.channelAdd("out", BridgeChannelTopic, BridgeDirectionOut);
  driver.channelAddInfo("q1", BridgeChannelTopic, BridgeDirectionBoth, "[{\"key\":\"MQTT-QoS\",\"value\":\"1\"}]");
  COR_CHECK_STR(fakeSaid(), "0 subscribe t qos0\n0 subscribe q1 qos1\n");
  fakeConnected(0, 5);                                // not authorized

  COR_CHECK_INT(driver.publish("t", "70"), BRIDGE_OK);
  fakeMessage(0, "t", "70");                          // ours
  COR_CHECK_STR(testBrokerSaid(), "");
  fakeMessage(0, "t", "70");                          // a device's
  COR_CHECK_STR(testBrokerSaid(), "sampleIn mqtt t 70 1000000000000\n");
  testBrokerForget();

  //
  // Two writes before the first is back: both are ours - or the attribute would go back to the first
  //
  driver.publish("t", "1");
  driver.publish("t", "2");
  fakeMessage(0, "t", "1");
  fakeMessage(0, "t", "2");
  COR_CHECK_STR(testBrokerSaid(), "");
  fakeMessage(0, "t", "1");
  COR_CHECK_STR(testBrokerSaid(), "sampleIn mqtt t 1 1000000000000\n");
  testBrokerForget();

  //
  // The echo of 3 was lost: that of 4 says so, and a device's 3 is one
  //
  driver.publish("t", "3");
  driver.publish("t", "4");
  fakeMessage(0, "t", "4");
  fakeMessage(0, "t", "3");
  COR_CHECK_STR(testBrokerSaid(), "sampleIn mqtt t 3 1000000000000\n");
  testBrokerForget();

  //
  // Not published: nothing comes back, and a device's 5 is one
  //
  fakeFail("publish", MOSQ_ERR_NO_CONN);
  COR_CHECK_INT(driver.publish("t", "5"), BRIDGE_ERR);
  fakeFail(NULL, 0);
  fakeMessage(0, "t", "5");
  COR_CHECK_STR(testBrokerSaid(), "sampleIn mqtt t 5 1000000000000\n");
  testBrokerForget();

  //
  // The connection lost: QoS 0 is not sent again, QoS 1 is
  //
  driver.publish("t", "6");
  driver.publish("q1", "6");
  fakeDisconnected(0, 7);
  fakeConnected(0, 0);
  fakeMessage(0, "t", "6");
  fakeMessage(0, "q1", "6");
  COR_CHECK_STR(testBrokerSaid(), "sampleIn mqtt t 6 1000000000000\n");
  testBrokerForget();

  //
  // No more than 1000 are waited for: of 1001, the first is forgotten
  //
  for (int ix = 0; ix <= 1000; ix++)
  {
    char value[16];
    snprintf(value, sizeof(value), "%d", ix);
    driver.publish("t", value);
  }
  fakeSaid();
  fakeMessage(0, "t", "0");
  fakeMessage(0, "t", "1");
  COR_CHECK_STR(testBrokerSaid(), "sampleIn mqtt t 0 1000000000000\n");
  testBrokerForget();

  driver.channelDel("t");                             // with 999 waiting: freed (valgrind)

  mallocMock = mallocFails;                           // published all the same
  failAt     = 1;
  COR_CHECK_INT(driver.publish("q1", "9"), BRIDGE_OK);
  mallocMock = NULL;
  driver.publish("q1", "10");
  driver.close();                                     // with one waiting
}



COR_TEST(aChannelThatIsRefused)
{
  static const char* badV[] =
  {
    "{}", "not json", "[{\"key\":\"MQTT-QoS\",\"value\":\"3\"}]", "[{\"key\":\"MQTT-QoS\",\"value\":1}]", "[{\"key\":\"qos\",\"value\":\"1\"}]",
    "[{\"key\":1,\"value\":\"1\"}]", "[{\"value\":\"1\"}]"
  };

  fakeStart();
  COR_CHECK_INT(driverStart(NULL), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("t", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_BAD_INPUT);     // no server
  driver.close();

  COR_CHECK_INT(driverStart(V5), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("t", BridgeChannelService, BridgeDirectionIn), BRIDGE_UNSUPPORTED);
  COR_CHECK_INT(driver.channelAdd("", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_BAD_INPUT);
  COR_CHECK_INT(driver.channelAdd("a/+", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_BAD_INPUT);
  COR_CHECK_INT(driver.channelAdd("a/#", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_BAD_INPUT);

  for (unsigned int ix = 0; ix < sizeof(badV) / sizeof(badV[0]); ix++)
    COR_CHECK_INT(driver.channelAddInfo("t", BridgeChannelTopic, BridgeDirectionIn, badV[ix]), BRIDGE_BAD_INPUT);

  //
  // No memory is not a Channel that is wrong
  //
  strdupMock = strdupFails;
  failAt     = 1;
  COR_CHECK_INT(driver.channelAddInfo("t", BridgeChannelTopic, BridgeDirectionIn, "[]"), BRIDGE_ERR);
  failAt     = 1;
  COR_CHECK_INT(driver.channelAdd("t", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_ERR);
  strdupMock = NULL;
  callocMock = callocFails;
  failAt     = 1;
  COR_CHECK_INT(driver.channelAdd("t", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_ERR);
  callocMock = NULL;

  COR_CHECK_INT(driver.channelDel("t"), BRIDGE_NOT_FOUND);
  driver.close();
}



// -----------------------------------------------------------------------------
//
// The file's server
//
COR_TEST(theFilesServer)
{
  static const char* badV[] =
  {
    "{ \"mqtt\": { \"server\": {} } }",
    "{ \"mqtt\": { \"server\": { \"uri\": 1 } } }",
    "{ \"mqtt\": { \"server\": { \"uri\": \"plant\" } } }",
    "{ \"mqtt\": { \"server\": { \"uri\": \"mqtt://plant/topic\" } } }",
    "{ \"mqtt\": { \"server\": { \"uri\": \"mqtt://:1883\" } } }",
    "{ \"mqtt\": { \"server\": { \"uri\": \"mqtt://plant:99999\" } } }",
    "{ \"mqtt\": { \"server\": { \"uri\": \"mqtt://plant\", \"MQTT-Version\": \"3\" } } }"
  };

  fakeStart();
  for (unsigned int ix = 0; ix < sizeof(badV) / sizeof(badV[0]); ix++)
  {
    if (COR_CHECK_INT(driverStart(badV[ix]), BRIDGE_ERR) == false)
      COR_CHECK_STR(badV[ix], "refused");
    COR_CHECK_STR(fakeSaid(), "");
  }

  //
  // None: a Bridge for notifications
  //
  COR_CHECK_INT(driverStart("{}"), BRIDGE_OK);
  COR_CHECK_INT(driverStart("{ \"mqtt\": {} }"), BRIDGE_OK);
  COR_CHECK_INT(driverStart("not json"), BRIDGE_OK);
  COR_CHECK_INT(driver.init("/no/such/file", &testBroker), BRIDGE_OK);
  mallocMock = mallocFails;
  failAt     = 1;
  COR_CHECK_INT(driverStart(NULL), BRIDGE_OK);
  mallocMock = NULL;
  freadMock  = halfRead;
  COR_CHECK_INT(driverStart(V5), BRIDGE_OK);
  freadMock  = NULL;
  COR_CHECK_STR(fakeSaid(), "");

  //
  // TLS and a user
  //
  COR_CHECK_INT(driverStart("{ \"mqtt\": { \"server\": { \"uri\": \"mqtts://u:p@plant\", \"MQTT-Version\": \"mqtt5.0\", \"clientId\": 7 } } }"), BRIDGE_OK);
  COR_CHECK_STR(fakeSaid(), "0 new - clean\n0 threaded 1\n0 option version 5\n0 user u p\n0 tls - /etc/ssl/certs\n0 connect_async plant 8883\n0 thread\n");
  driver.close();
}



COR_TEST(aServerThatIsNotUpYet)
{
  static const int laterV[] = { MOSQ_ERR_ERRNO, MOSQ_ERR_EAI };   // nobody listens; the name has no address

  fakeStart();
  for (int ix = 0; ix < 2; ix++)
  {
    fakeConns = 0;
    fakeFail("connect_async", laterV[ix]);
    COR_CHECK_INT(driverStart(V5), BRIDGE_OK);
    COR_CHECK(strstr(fakeSaid(), "0 thread\n") != NULL);
    driver.close();
  }

  fakeFail("connect_async", MOSQ_ERR_INVAL);
  COR_CHECK_INT(driverStart(V5), BRIDGE_ERR);
  fakeFail("new", 0);
  COR_CHECK_INT(driverStart(V5), BRIDGE_ERR);
  fakeSaid();
  fakeConns = 0;
  fakeFail("thread", MOSQ_ERR_ERRNO);
  COR_CHECK_INT(driverStart(V5), BRIDGE_ERR);
  COR_CHECK_STR(fakeSaid(), "0 new c1 clean\n0 threaded 1\n0 option version 5\n0 connect_async plant 1884\n0 thread\n0 destroy\n");
}



//
// The attempts: 1 s, 2, 4, ... 30 at most, and from 1 again when one has worked - until the Bridge is closed
//
COR_TEST(theConnectionsThread)
{
  fakeStart();
  fakeThread("nnnnnnnncsn", 10);
  COR_CHECK_INT(driverStart(V5), BRIDGE_OK);
  driver.channelAdd("t", BridgeChannelTopic, BridgeDirectionIn);
  fakeThreadWaits();
  driver.close();

  const char* waitsP = strstr(fakeSaid(), "0 wait");

  COR_CHECK_STR(waitsP, "0 wait 1\n0 reconnect_async\n"
                        "0 wait 2\n0 reconnect_async\n"
                        "0 wait 4\n0 reconnect_async\n"
                        "0 wait 8\n0 reconnect_async\n"
                        "0 wait 16\n0 reconnect_async\n"
                        "0 wait 30\n0 reconnect_async\n"
                        "0 wait 30\n0 reconnect_async\n"
                        "0 wait 30\n0 reconnect_async\n"
                        "0 subscribe_v5 t qos0 options4\n"
                        "0 wait 1\n0 reconnect_async\n"
                        "0 wait 2\n"
                        "0 disconnect\n"
                        "0 destroy\n");
}



//
// A server that does not take the DISCONNECT holds the broker's end up for 2 s, no more
//
COR_TEST(theConnectionsThreadAndAServerThatDoesNotListen)
{
  fakeStart();
  fakeThread("S", 1);
  COR_CHECK_INT(driverStart(V5), BRIDGE_OK);
  fakeThreadWaits();
  driver.close();
  COR_CHECK(strstr(fakeSaid(), "0 disconnect\n0 destroy\n") != NULL);
}



static int noLib(void)
{
  return MOSQ_ERR_UNKNOWN;
}

COR_TEST(noLibmosquitto)
{
  mosquitto_lib_initMock = noLib;
  COR_CHECK_INT(driverStart(NULL), BRIDGE_ERR);
  COR_CHECK_INT(driver.notify("mqtt://h/t", "1", NULL, false), BRIDGE_ERR);
  driver.close();
}



// -----------------------------------------------------------------------------
//
// Bridges over the broker's API
//
#define SITE2      "{ \"server\": { \"uri\": \"mqtt://site2\", \"clientId\": \"c1\" } }"
#define SITE2_NEW  "{ \"server\": { \"uri\": \"mqtt://site2\", \"clientId\": \"c2\" } }"

COR_TEST(aBridgeOverTheApi)
{
  void* m2P = NULL;
  void* m3P = NULL;
  char  why[256];

  fakeStart();
  driverStart(V5);
  fakeSaid();

  COR_CHECK_INT(driver.bridgeAdd("m2", SITE2, &m2P, why, sizeof(why)), BRIDGE_OK);       // the same client id, of another server
  COR_CHECK_STR(fakeSaid(), "1 new c1 clean\n1 threaded 1\n1 option version 5\n1 connect_async site2 1883\n1 thread\n");

  COR_CHECK_INT(driver.instChannelAdd(m2P, "t", BridgeChannelTypeChannel, BridgeChannelTopic, BridgeDirectionBoth, NULL), BRIDGE_OK);
  COR_CHECK_INT(driver.instPublish(m2P, "t", "1"), BRIDGE_OK);
  COR_CHECK_STR(fakeSaid(), "1 subscribe_v5 t qos0 options4\n1 publish t 1 qos0\n");
  fakeMessage(1, "t", "5");
  fakeMessage(0, "t", "6");                           // the file's Bridge has no such Channel
  COR_CHECK_STR(testBrokerSaid(), "sampleIn m2 t 5 1000000000000\n");
  testBrokerForget();

  //
  // One client id per server - the file's Bridge and the others
  //
  COR_CHECK_INT(driver.bridgeAdd("m3", SITE2, &m3P, why, sizeof(why)), BRIDGE_BAD_INPUT);
  COR_CHECK_STR(why, "another Bridge is client 'c1' of site2:1883 already - give this one a clientId of its own");
  COR_CHECK_INT(driver.bridgeAdd("m3", "{ \"server\": { \"uri\": \"mqtt://plant:1884\", \"clientId\": \"c1\" } }", &m3P, why, sizeof(why)), BRIDGE_BAD_INPUT);
  COR_CHECK_STR(why, "another Bridge is client 'c1' of plant:1884 already - give this one a clientId of its own");
  COR_CHECK_INT(driver.bridgeAdd("m3", "{ \"server\": { \"uri\": \"mqtt://site2\" } }", &m3P, why, sizeof(why)), BRIDGE_OK);
  COR_CHECK_INT(driver.bridgeUpdate(m3P, SITE2, why, sizeof(why)), BRIDGE_BAD_INPUT);
  COR_CHECK_STR(fakeSaid(), "2 new - clean\n2 threaded 1\n2 option version 5\n2 connect_async site2 1883\n2 thread\n");

  //
  // An update: the new connection first, the old one after, and no Channel - the broker hands them over again. What the
  // old connection still says is not the Bridge's any more
  //
  fakeLastWords = "t";
  COR_CHECK_INT(driver.bridgeUpdate(m2P, SITE2_NEW, why, sizeof(why)), BRIDGE_OK);
  COR_CHECK_STR(fakeSaid(), "3 new c2 clean\n3 threaded 1\n3 option version 5\n3 connect_async site2 1883\n3 thread\n1 disconnect\n1 join\n1 destroy\n");
  COR_CHECK_STR(testBrokerSaid(), "");
  fakeLastWords = NULL;
  COR_CHECK_INT(driver.instChannelDel(m2P, "t"), BRIDGE_NOT_FOUND);
  driver.instChannelAdd(m2P, "t", BridgeChannelTypeChannel, BridgeChannelTopic, BridgeDirectionIn, NULL);
  fakeSaid();

  driver.bridgeDel(m2P);
  COR_CHECK_STR(fakeSaid(), "3 disconnect\n3 join\n3 destroy\n");
  driver.bridgeDel(m3P);
  driver.close();
}



//
// BridgeDriver.h: "On failure the instance must be as it was before the call, channels included"
//
COR_TEST(anUpdateThatFailsChangesNothing)
{
  static const char* callV[] = { "new", "eventfd", "connect_async", "thread" };
  void*              m2P     = NULL;
  char               why[256];

  fakeStart();
  driverStart(NULL);
  COR_CHECK_INT(driver.bridgeAdd("m2", SITE2, &m2P, why, sizeof(why)), BRIDGE_OK);
  driver.instChannelAdd(m2P, "t", BridgeChannelTypeChannel, BridgeChannelTopic, BridgeDirectionBoth, NULL);

  for (int ix = 0; ix < 4; ix++)
  {
    fakeFail(callV[ix], MOSQ_ERR_INVAL);
    COR_CHECK_INT(driver.bridgeUpdate(m2P, SITE2_NEW, why, sizeof(why)), BRIDGE_ERR);
    fakeFail(NULL, 0);
    fakeSaid();
    COR_CHECK_INT(driver.instPublish(m2P, "t", "1"), BRIDGE_OK);
    COR_CHECK_STR(fakeSaid(), "0 publish t 1 qos0\n");
  }
  COR_CHECK_STR(why, "cannot start the connection's thread");
  COR_CHECK_INT(driver.bridgeUpdate(m2P, "{}", why, sizeof(why)), BRIDGE_BAD_INPUT);
  driver.bridgeDel(m2P);
  driver.close();
}



COR_TEST(aBridgeOverTheApiThatIsRefused)
{
  void* m2P = NULL;
  char  why[256];

  fakeStart();
  driverStart(NULL);

  COR_CHECK_INT(driver.bridgeAdd("m2", "{}", &m2P, why, sizeof(why)), BRIDGE_BAD_INPUT);
  COR_CHECK_STR(why, "bridgeOptions.server is missing - { \"server\": { \"uri\": \"mqtt[s]://[user[:pass]@]host[:port]\" } }");
  COR_CHECK_INT(driver.bridgeAdd("m2", "[]", &m2P, why, sizeof(why)), BRIDGE_BAD_INPUT);
  COR_CHECK_INT(driver.bridgeAdd("m2", "{ \"server\": 1 }", &m2P, why, sizeof(why)), BRIDGE_BAD_INPUT);
  COR_CHECK_INT(driver.bridgeAdd("m2", "{ \"server\": {} }", &m2P, why, sizeof(why)), BRIDGE_BAD_INPUT);
  COR_CHECK_STR(why, "server.uri is missing - mqtt[s]://[user[:pass]@]host[:port]");

  //
  // The API has somebody to read that the name has no address
  //
  fakeFail("connect_async", MOSQ_ERR_EAI);
  COR_CHECK_INT(driver.bridgeAdd("m2", SITE2, &m2P, why, sizeof(why)), BRIDGE_ERR);
  COR_CHECK_INT(strncmp(why, "cannot connect to site2:1883: ", 30), 0);
  fakeFail("thread", MOSQ_ERR_ERRNO);
  COR_CHECK_INT(driver.bridgeAdd("m2", SITE2, &m2P, why, sizeof(why)), BRIDGE_ERR);
  COR_CHECK_STR(why, "cannot start the connection's thread");
  fakeFail(NULL, 0);

  strdupMock = strdupFails;
  for (int at = 1; at <= 3; at++)                     // the options, the URI, the alias
  {
    failAt = at;
    COR_CHECK(driver.bridgeAdd("m2", SITE2, &m2P, why, sizeof(why)) != BRIDGE_OK);
    if (at != 2)
      COR_CHECK_STR(why, "out of memory");
  }
  strdupMock = NULL;
  callocMock = callocFails;
  failAt     = 1;
  COR_CHECK_INT(driver.bridgeAdd("m2", SITE2, &m2P, why, sizeof(why)), BRIDGE_ERR);
  COR_CHECK_STR(why, "out of memory");
  why[0]     = 0;
  failAt     = 2;                                     // the Bridge, its connection
  COR_CHECK_INT(driver.bridgeAdd("m2", SITE2, &m2P, why, sizeof(why)), BRIDGE_ERR);
  COR_CHECK_STR(why, "out of memory");
  callocMock = NULL;

  COR_CHECK(m2P == NULL);
  driver.close();
}
