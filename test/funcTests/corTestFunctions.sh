# SPDX-License-Identifier: Apache-2.0
#
# corTestFunctions.sh - the verbs this repo's tests use; corTest sources it into every section
#
# A test starts a broker that loads THIS build of the plugin (by path - nothing is installed), on a port
# of its own, with ramDB as its store: no database server is needed. A test waits on and asserts on what
# the API says, never on the broker's log - the log is kept for reading when a test fails.
#
#   MQTT_BROKER   the broker binary (default: coraine on PATH - the coraine package, or
#                 `. <dir>/install/env` after coraine-build)
#   MQTT_PORT     its port (default 19151 - clear of a broker on 1026 and of coraine's own test ports)
#   MQTT_PLUGIN   the plugin under test (default: mqtt.so in this repo)
#   MQTT_SERVER_PORT  the MQTT server's port (default 19152): a mosquitto of the test's own
#   MQTT_TEST_DIR scratch directory: the bridge configuration, the pids and the logs
#
MQTT_BROKER="${MQTT_BROKER:-coraine}"
MQTT_PORT="${MQTT_PORT:-19151}"
MQTT_SERVER_PORT="${MQTT_SERVER_PORT:-19152}"
export PATH="$PATH:/usr/sbin"                         # mosquitto
MQTT_PLUGIN="${MQTT_PLUGIN:-${REPO_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}/mqtt.so}"
MQTT_TEST_DIR="${MQTT_TEST_DIR:-/tmp/mqtt-bridge-test}"


# -----------------------------------------------------------------------------
#
# brokerStart [broker options...] - start the broker with the plugin and $MQTT_TEST_DIR/bridges.json
#
# Returns once the port answers; 1 (with the log's tail on stderr) if the broker died on the way.
#
brokerStart() {
  brokerStop

  "$MQTT_BROKER" --port "$MQTT_PORT" --pretty-print 2 --httpEndpoint "http://localhost:$MQTT_PORT" \
                 --database ramDB --bridges "$MQTT_PLUGIN" --bridgeConfig "$MQTT_TEST_DIR/bridges.json" "$@" \
                 > "$MQTT_TEST_DIR/broker.log" 2>&1 &
  echo $! > "$MQTT_TEST_DIR/broker.pid"

  local i
  for ((i = 0; i < 100; i++)); do
    curl -s -o /dev/null "localhost:$MQTT_PORT/ngsi-ld/v1/types" && return 0
    if ! kill -0 "$(cat "$MQTT_TEST_DIR/broker.pid")" 2>/dev/null; then
      echo "brokerStart: the broker died - $MQTT_TEST_DIR/broker.log:" >&2
      tail -20 "$MQTT_TEST_DIR/broker.log" >&2
      return 1
    fi
    sleep 0.1
  done

  echo "brokerStart: no answer on port $MQTT_PORT after 10s" >&2
  return 1
}


# -----------------------------------------------------------------------------
#
# brokerStop - stop the broker brokerStart started (by its pid, never by name)
#
brokerStop() {
  local pidFile="$MQTT_TEST_DIR/broker.pid"
  [ -f "$pidFile" ] || return 0

  local pid i
  pid=$(cat "$pidFile")
  kill "$pid" 2>/dev/null
  for ((i = 0; i < 50; i++)); do
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
  done
  kill -9 "$pid" 2>/dev/null
  rm -f "$pidFile"
}


# -----------------------------------------------------------------------------
#
# serverStart [configuration line...] - start mosquitto on $MQTT_SERVER_PORT, and build the client that plays the
# devices and the subscribers: tools/mqttPeer.c, libmosquitto as the bridge - no other package is needed
#
serverStart() {
  mkdir -p "$MQTT_TEST_DIR"
  [ -x "$MQTT_TEST_DIR/mqttPeer" ] ||
    gcc -o "$MQTT_TEST_DIR/mqttPeer" "${REPO_ROOT:-.}/test/funcTests/tools/mqttPeer.c" -lmosquitto || return 1

  # Started as root (the CI container), mosquitto drops to the user 'mosquitto', which cannot read the test's own
  # key file or password file (openssl writes a key 0600, the owner the test runs as): it stays that user instead.
  { echo "user $(id -un)"; echo "listener $MQTT_SERVER_PORT 127.0.0.1"; [ $# -gt 0 ] || echo "allow_anonymous true"; printf '%s\n' "$@"; } > "$MQTT_TEST_DIR/mosquitto.conf"
  mosquitto -c "$MQTT_TEST_DIR/mosquitto.conf" > "$MQTT_TEST_DIR/mosquitto.log" 2>&1 &
  echo $! > "$MQTT_TEST_DIR/mosquitto.pid"

  local i
  for ((i = 0; i < 100; i++)); do
    (exec 3<> "/dev/tcp/127.0.0.1/$MQTT_SERVER_PORT") 2>/dev/null && return 0
    sleep 0.05
  done

  echo "serverStart: mosquitto does not listen on $MQTT_SERVER_PORT:" >&2
  cat "$MQTT_TEST_DIR/mosquitto.log" >&2
  return 1
}


# -----------------------------------------------------------------------------
#
# pidStop <name> - stop what $MQTT_TEST_DIR/<name>.pid says, and wait until it is gone
#
pidStop() {
  local pidFile="$MQTT_TEST_DIR/$1.pid" pid i
  [ -f "$pidFile" ] || return 0

  pid=$(cat "$pidFile")
  kill "$pid" 2>/dev/null
  for ((i = 0; i < 100; i++)); do
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.05
  done
  rm -f "$pidFile"
}

serverStop() { pidStop listener; pidStop mosquitto; }


# -----------------------------------------------------------------------------
#
# devicePublish <topic> <payload> [retain] - a device says something. With retain, a bridge that subscribes later gets it
#
devicePublish() {
  "$MQTT_TEST_DIR/mqttPeer" "$MQTT_SERVER_PORT" publish "$@"
}


# -----------------------------------------------------------------------------
#
# listenerStart <topic filter> [user password] - from here on, every message goes to a file, a line each:
# "<topic> qos<n>[ retained] <payload>". Returns when the server has confirmed the subscription
#
listenerStart() {
  pidStop listener
  rm -f "$MQTT_TEST_DIR/messages"
  "$MQTT_TEST_DIR/mqttPeer" "$MQTT_SERVER_PORT" listen "$1" "$MQTT_TEST_DIR/messages" "${@:2}" &
  echo $! > "$MQTT_TEST_DIR/listener.pid"

  local i
  for ((i = 0; i < 100; i++)); do
    [ -f "$MQTT_TEST_DIR/messages" ] && return 0
    sleep 0.05
  done
  echo "listenerStart: no subscription to $1" >&2
  return 1
}


# -----------------------------------------------------------------------------
#
# messagesAwait <n> [seconds] - wait until n messages have come, then print them all
#
messagesAwait() {
  local i secs="${2:-10}"
  for ((i = 0; i < secs * 20; i++)); do
    [ "$(wc -l < "$MQTT_TEST_DIR/messages")" -ge "$1" ] && break
    sleep 0.05
  done
  cat "$MQTT_TEST_DIR/messages"
}


# -----------------------------------------------------------------------------
#
# entityAwait <entityId> <attr> <text> [seconds] - wait until GET the attribute (keyValues) contains <text>
#
entityAwait() {
  local url="localhost:$MQTT_PORT/ngsi-ld/v1/entities/$1?options=keyValues&attrs=$2" secs="${4:-10}" i

  for ((i = 0; i < secs * 10; i++)); do
    curl -s "$url" | grep -qF -- "$3" && return 0
    sleep 0.1
  done

  echo "entityAwait: $1/$2 is $(curl -s "$url"), without '$3', after ${secs}s" >&2
  return 1
}


# -----------------------------------------------------------------------------
#
# entityGet <entityId> <attrs> [options] - the entity's attributes, JSON with sorted members
#
entityGet() {
  curl -s "localhost:$MQTT_PORT/ngsi-ld/v1/entities/$1?attrs=$2${3:+&options=$3}" \
    | python3 -c 'import sys, json; print(json.dumps(json.load(sys.stdin), indent=2, sort_keys=True))'
}


# -----------------------------------------------------------------------------
#
# attrPatch <entityId> <attr> <body> - PATCH one attribute; prints the HTTP status
#
attrPatch() {
  curl -s -o /dev/null -w "%{http_code}\n" -X PATCH "localhost:$MQTT_PORT/ngsi-ld/v1/entities/$1/attrs/$2" \
       -H 'Content-Type: application/json' -d "$3"
}


# -----------------------------------------------------------------------------
#
# channels - one line per Channel: endpoint, status, counters - and why, when it is dormant
#
channels() {
  curl -s "localhost:$MQTT_PORT/ngsi-ld/v1/channels" | python3 -c 'import sys, json
for c in sorted(json.load(sys.stdin), key=lambda c: c["channelTarget"]):
  line = "%s %s samplesIn=%s samplesOut=%s" % (c["channelTarget"], c["status"], c.get("samplesIn"), c.get("samplesOut"))
  print(line if c["status"] == "available" else "%s - %s" % (line, c.get("statusReason")))'
}


# -----------------------------------------------------------------------------
#
# api <verb> <path> [body] - a request to the broker; prints the HTTP status, and the detail of an error
#
api() {
  curl -s -w '\n%{http_code}\n' -X "$1" "localhost:$MQTT_PORT/ngsi-ld/$2" -H 'Content-Type: application/json' ${3:+-d "$3"} |
    python3 -c 'import sys, json
*body, status = sys.stdin.read().rstrip("\n").split("\n")
body = "".join(body)
print(status if status[0] == "2" else "%s %s" % (status, json.loads(body).get("detail")))'
}


# -----------------------------------------------------------------------------
#
# notificationAwait <subscription id> <member> <n> - wait until timesSent or timesFailed is n, then print the outcome
#
notificationAwait() {
  local i
  for ((i = 0; i < 100; i++)); do
    curl -s "localhost:$MQTT_PORT/ngsi-ld/v1/subscriptions/$1" | python3 -c 'import sys, json
sys.exit(json.load(sys.stdin)["notification"].get(sys.argv[1], 0) != int(sys.argv[2]))' "$2" "$3" && break
    sleep 0.1
  done
  curl -s "localhost:$MQTT_PORT/ngsi-ld/v1/subscriptions/$1" | python3 -c 'import sys, json
n = json.load(sys.stdin)["notification"]
print(n["status"], "timesSent=%s timesFailed=%s" % (n.get("timesSent", 0), n.get("timesFailed", 0)))'
}
