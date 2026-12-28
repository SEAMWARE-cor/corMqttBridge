#ifndef TEST_FAKEMOSQUITTO_H_
#define TEST_FAKEMOSQUITTO_H_

//
// FILE            fakeMosquitto.h
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// libmosquitto played by the test: no server and no thread, every call that matters written down, and what the server
// says said by the test - on the test's own thread, when the test wants it
//
#include <mosquitto.h>                                // struct mosquitto, mosquitto_property

#include "corBase/corUnitTest.h"                      // COR_TEST, COR_CHECK*
#include "corBridge/BridgeDriver.h"                   // BridgeDriver
#include "corBridge/bridgeTestBroker.h"               // testBroker, testBrokerSaid



// -----------------------------------------------------------------------------
//
// struct mosquitto - a connection of the fake's; the n:th one made is fakeConn[n]
//
struct mosquitto
{
  int     ix;
  void*   obj;
  void  (*onConnect)(struct mosquitto*, void*, int);
  void  (*onDisconnect)(struct mosquitto*, void*, int);
  void  (*onMessage)(struct mosquitto*, void*, const struct mosquitto_message*);
  void  (*onPublish)(struct mosquitto*, void*, int, int, const mosquitto_property*);
  void  (*onUnsubscribe)(struct mosquitto*, void*, int);
};

extern struct mosquitto  fakeConn[8];
extern int               fakeConns;

extern void         fakeStart(void);                  // libmosquitto replaced, from here to the end of the test
extern const char*  fakeSaid(void);                   // the calls since the last fakeSaid, a line each: "<connection> <function> <arguments>"
extern void         fakeFail(const char* function, int rc);   // the function answers this from now on (mosquitto_new: NULL); NULL: none does

extern void         fakeConnected(int conn, int reasonCode);
extern void         fakeDisconnected(int conn, int reasonCode);
extern void         fakeMessage(int conn, const char* topic, const char* payload);
extern void         fakeMessageBytes(int conn, const char* topic, const char* payload, int len);

extern const char*  fakeLastWords;                    // a topic: a connection told to disconnect first connects and has a message on it

//
// A notification's server, in the plugin's loop: the PUBLISH is answered in loop number fakeAckAt (-1: never) with
// fakeAckCode, and the UNSUBSCRIBE in the one after it is sent; each loop takes fakeLoopMs of the clock
//
extern int          fakeAckAt;
extern int          fakeAckCode;
extern int          fakeUnsubAck;                     // 0: never
extern int          fakeLoopMs;
extern int          fakeLoops;                        // how many so far

//
// A connection's thread: not started, unless fakeThread is called. It then runs, its loops answering by the script, a
// letter each: 'n' no connection, 'c' connected now, 's' nothing special, 'S' the same for ever. After the last: 'n'.
// A wait for the next attempt takes no time - "wait <seconds>" among the calls - but the last, which ends with the thread
//
extern void         fakeThread(const char* script, int waits);
extern void         fakeThreadWaits(void);            // the thread starts now; returns when it is in its last wait, or in 'S'

extern BridgeDriver driver;                           // the plugin's, once driverStart is called
extern int          driverStart(const char* config);  // bridgeRegister, and init with a file that holds config (NULL: no file)

#endif  // TEST_FAKEMOSQUITTO_H_
