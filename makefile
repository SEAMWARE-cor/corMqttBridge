#
# FILE            makefile
#
# AUTHOR          Ken Zangelin
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# corMqttBridge is a PLUGIN - mqtt.so, dlopen'd by the broker, linked by
# nothing. It lives in its own repo for the same reason every bridge does: the
# broker's own tree should not grow one directory, or one library, per protocol
# it can speak. Until it moved here, libmosquitto was linked into every broker.
#
# libmosquitto is its one dependency (Debian/Ubuntu: libmosquitto-dev). It is
# not gated the way corDdsBridge's 21 MiB stack is: it is small, packaged
# everywhere, and was a hard dependency of the broker itself until this repo.
#
PLUGIN        = mqtt.so
CC            = gcc
#
# The directory the sibling repos live in - the parent, on a workstation
# (~/git/...) and on a CI runner (<workspace>/stack/...) alike.
#
COR_LIBS     ?= ..
PLUGIN_DIR   ?= /opt/seamware/plugins/bridge

INCLUDE       = -I$(COR_LIBS)
CFLAGS        = -std=gnu11 -O2 -Wall -Werror -fPIC $(INCLUDE) -MMD -MP

#
# BUILD - debug (the default) or release, as every cor lib; corLibs passes it down.
# Traces (COR_T) are compiled in for a debug build only - see corLog.h.
#
BUILD        ?= debug

ifeq ($(BUILD),debug)
CFLAGS       += -DCOR_T_ON
endif

#
# The broker is linked rdynamic, so corLog, corAlloc, corJson and corTree
# resolve from the running process at dlopen. Only the transport library is
# linked here.
#
LIBS          = -lmosquitto -lpthread

SOURCES       = mqttRegister.c
OBJS          = $(SOURCES:.c=.o)
DEPS          = $(SOURCES:.c=.d)

all: $(PLUGIN)

$(PLUGIN): $(OBJS)
	$(CC) -shared $(OBJS) -o $(PLUGIN) $(LIBS)

#
# The objects sit beside the sources, one flavour at a time: .flags holds the
# compile line they were built with, and a different one (BUILD=release after a
# debug build) rebuilds them instead of installing the other flavour's.
#
.flags: FORCE
	@echo '$(CFLAGS)' | cmp -s - $@ || echo '$(CFLAGS)' > $@

FORCE:

%.o: %.c .flags
	$(CC) $(CFLAGS) -c $< -o $@

#
# install - a NEW file, renamed over the installed one: never `cp` onto it. cp rewrites the file in
# place (the same inode), and a running broker has the plugin mapped (dlopen) - its code changes under
# the broker, which dies of SIGSEGV or SIGILL within seconds. The rename leaves a running broker the
# old file; its next start loads the new one.
#
install: all
	mkdir -p $(PLUGIN_DIR)
	cp -p $(PLUGIN) $(PLUGIN_DIR)/.$(PLUGIN).new && mv -f $(PLUGIN_DIR)/.$(PLUGIN).new $(PLUGIN_DIR)/$(PLUGIN)

di: install
ci: clean install

#
# contract - does this still satisfy corBridge's BridgeDriver.h? The whole
# plugin is one file, so this is simply its compile.
#
contract:
	@$(CC) -std=gnu11 -Wall -Werror -fPIC -I$(COR_LIBS) -c mqttRegister.c -o /tmp/corMqttBridge-contract.o
	@rm -f /tmp/corMqttBridge-contract.o
	@echo "corMqttBridge: contract OK - BridgeDriver.h is still satisfied"

#
# test - the functional tests in test/funcTests/cases: a broker (coraine on PATH) loads this build of
# the plugin, on a port of its own. corTest is the cor stack's test runner (corLibs/bin).
#
CORTEST      ?= $(shell command -v corTest || echo $(COR_LIBS)/corTest/corTest)

# COR_TEST_NO_REAP=on: corTest's start-up reaping (killall -9 coraine, and coraine's mock clients) is
# for coraine's own suite - here it would take down every broker on the host. These tests stop their
# own broker by pid.
#
test: all
	COR_TEST_NO_REAP=on $(CORTEST) --noColor

#
# The unit tests - test/unitTests/<source>Test.c, one per source file: the plugin's sources with the broker's side of the
# contract played by corBridge's bridgeTestBroker.c, and the runner of every cor library, corBase's corUnitTest.c.
# test/unitTests/mocks.h names the system's functions that a test can replace: the linker sends the calls to them.
# They need the cor libs as siblings, built (corLibs' bootstrap.sh).
#
# unit            build and run them; T="<text> ..." - only those with the text in their name
# unit-san        under the address and undefined-behaviour sanitizers
# unit-valgrind   under valgrind: an error or a leak fails the test it is in
# coverage        the lines of each source file, and how many of them the unit tests and the functional tests ran together.
#                 The counts are kept in obj/cov, and add up from one run to the next while a source stays as it is
#
UNIT_DIR      ?= obj/unit
UNIT_CFLAGS   ?= -DCOR_T_ON -U_FORTIFY_SOURCE
UNIT_TEST      = $(UNIT_DIR)/unitTest
UNIT_SOURCES   = $(wildcard test/unitTests/*.c)
UNIT_OBJECTS   = $(SOURCES:%.c=$(UNIT_DIR)/%.o) $(UNIT_SOURCES:%.c=$(UNIT_DIR)/%.o) $(UNIT_DIR)/corUnitTest.o $(UNIT_DIR)/bridgeTestBroker.o
UNIT_LIBS      = $(foreach l,corJson corTree corAlloc corLog corHash corBase,$(COR_LIBS)/$(l)/lib$(l).a) $(LIBS) -lm
UNIT_MOCKS     = $(shell awk -F', *' '/^COR_MOCK/ { print $$2 }' test/unitTests/mocks.h)

$(UNIT_DIR)/.flags: FORCE
	@mkdir -p $(@D)
	@echo '$(CC) $(CFLAGS) $(UNIT_CFLAGS)' | cmp -s - $@ || echo '$(CC) $(CFLAGS) $(UNIT_CFLAGS)' > $@

$(UNIT_DIR)/%.o: %.c $(UNIT_DIR)/.flags
	@mkdir -p $(@D)
	$(CC) $(CFLAGS) $(UNIT_CFLAGS) -c $< -o $@

$(UNIT_DIR)/corUnitTest.o: $(COR_LIBS)/corBase/corUnitTest.c $(UNIT_DIR)/.flags
	$(CC) $(CFLAGS) $(UNIT_CFLAGS) -D_GNU_SOURCE -c $< -o $@

$(UNIT_DIR)/bridgeTestBroker.o: $(COR_LIBS)/corBridge/bridgeTestBroker.c $(UNIT_DIR)/.flags
	$(CC) $(CFLAGS) $(UNIT_CFLAGS) -c $< -o $@

$(UNIT_TEST): $(UNIT_OBJECTS)
	$(CC) $(UNIT_CFLAGS) -o $@ $(UNIT_OBJECTS) $(UNIT_LIBS) $(UNIT_MOCKS:%=-Wl,--wrap=%)

$(UNIT_DIR)/$(PLUGIN): $(SOURCES:%.c=$(UNIT_DIR)/%.o)
	$(CC) $(UNIT_CFLAGS) -shared -o $@ $^ $(LIBS)

unit: $(UNIT_TEST)
	$(UNIT_TEST) $(T)

unit-san:
	$(MAKE) UNIT_DIR=obj/san UNIT_CFLAGS="-DCOR_T_ON -g -U_FORTIFY_SOURCE -fsanitize=address,undefined -fno-sanitize-recover=undefined" unit

unit-valgrind: $(UNIT_TEST)
	COR_TREE_HEAP=malloc valgrind -q --leak-check=full --errors-for-leak-kinds=definite,indirect --error-exitcode=9 $(UNIT_TEST) $(T)

coverage:
	$(MAKE) UNIT_DIR=obj/cov UNIT_CFLAGS="-DCOR_T_ON -U_FORTIFY_SOURCE --coverage -O0" obj/cov/unitTest obj/cov/$(PLUGIN)
	obj/cov/unitTest > obj/cov/unit.log || { cat obj/cov/unit.log; exit 1; }
	MQTT_PLUGIN=$(CURDIR)/obj/cov/$(PLUGIN) COR_TEST_NO_REAP=on $(CORTEST) --noColor > obj/cov/funcTests.log || { cat obj/cov/funcTests.log; exit 1; }
	@for f in $(SOURCES); do                                                                     \
	   gcov -n -o obj/cov/$${f%.c}.o $$f 2> /dev/null | grep -A1 "^File '$$f'" |                 \
	   sed -n "s;^Lines executed:\([0-9.]*\)% of \([0-9]*\);\1 \2 $$f;p";                        \
	 done | awk '{ printf "%6.1f %% %5d  %s\n", $$1, $$2, $$3; hit += $$1 * $$2 / 100; all += $$2 }  \
	             END { if (all > 0) printf "%6.1f %% %5d  all\n", 100 * hit / all, all }'

clean:
	rm -f *.o *.d *.so *~ .flags

-include $(DEPS) $(UNIT_OBJECTS:.o=.d)

.PHONY: all install di ci clean contract test unit unit-san unit-valgrind coverage FORCE
