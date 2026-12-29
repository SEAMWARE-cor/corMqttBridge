//
// FILE            mqttPeer.c
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// mqttPeer - the devices and the subscribers of the functional tests
//
//   mqttPeer <port> publish <topic> <payload> [retain]           one message, QoS 1: it is on the server when this ends
//   mqttPeer <port> listen <filter> <file> [<user> <password>]   every message to <file>, a line each:
//                                                                "<topic> qos<n>[ retained] <payload>" - until it is killed.
//                                                                <file> is there when the server has confirmed the subscription
//
#include <stdio.h>                                    // fopen, fprintf
#include <stdlib.h>                                   // atoi
#include <string.h>                                   // strcmp, strlen

#include <mosquitto.h>                                // mosquitto_*



static FILE*       outP     = NULL;
static const char* fileName = NULL;



static void onPublish(struct mosquitto* mosq, void* obj, int mid)
{
  mosquitto_disconnect(mosq);
}

static void onSubscribe(struct mosquitto* mosq, void* obj, int mid, int qosCount, const int* grantedQos)
{
  outP = fopen(fileName, "w");
}

static void onMessage(struct mosquitto* mosq, void* obj, const struct mosquitto_message* msgP)
{
  fprintf(outP, "%s qos%d%s %.*s\n", msgP->topic, msgP->qos, (msgP->retain == true) ? " retained" : "", msgP->payloadlen, (char*) msgP->payload);
  fflush(outP);
}



int main(int argC, char* argV[])
{
  if (argC < 5)
  {
    fprintf(stderr, "usage: mqttPeer <port> publish <topic> <payload> [retain] | listen <filter> <file> [<user> <password>]\n");
    return 1;
  }

  mosquitto_lib_init();

  struct mosquitto* mosq = mosquitto_new(NULL, true, NULL);
  bool              pub  = (strcmp(argV[2], "publish") == 0);

  mosquitto_publish_callback_set(mosq, onPublish);
  mosquitto_subscribe_callback_set(mosq, onSubscribe);
  mosquitto_message_callback_set(mosq, onMessage);

  if ((pub == false) && (argC == 7))
    mosquitto_username_pw_set(mosq, argV[5], argV[6]);

  if (mosquitto_connect(mosq, "127.0.0.1", atoi(argV[1]), 30) != MOSQ_ERR_SUCCESS)
  {
    fprintf(stderr, "mqttPeer: no server on port %s\n", argV[1]);
    return 1;
  }

  fileName = argV[4];
  if (pub == true)
    mosquitto_publish(mosq, NULL, argV[3], strlen(argV[4]), argV[4], 1, (argC == 6));
  else
    mosquitto_subscribe(mosq, NULL, argV[3], 2);

  mosquitto_loop_forever(mosq, 100, 1);
  mosquitto_destroy(mosq);
  mosquitto_lib_cleanup();
  return 0;
}
