CC = gcc
AR ?= ar
CFLAGS ?= -O2 -Wall -Wextra
CPPFLAGS += -D_GNU_SOURCE -DHASH_FIELD_BUCKETS=16U -DSHM_DEBUG_LEVEL=1
LDLIBS += -lrt -lpthread -lm
JDK_HOME ?= $(JAVA_HOME)
PREFIX ?= /usr/local

CORE_SRCS = mredis_api.c mredis_log.c pubsub_bus.c latest_record.c subscribex.c net_pubsub.c hash_field_dict.c mredis_command.c direct_pubsub.c mredis_core.c mredis_reply.c siphash.c skiplist.c mredis_audit.c rdb.c
CMD_SRCS  = cmd_help.c cmd_hjoin.c cmd_stats.c cmd_mlhset.c cmd_kv.c cmd_zset.c cmd_hash.c cmd_keys.c cmd_del.c \
            cmd_bset.c cmd_cset.c cmd_set.c cmd_hiset.c cmd_bhset.c \
            cmd_lset.c cmd_lhset.c cmd_zhset.c cmd_chset.c field_schema.c cmd_fields.c \
            cmdjson_lset.c cmdjson_bset.c cmdjson_cset.c \
            cmdjson_bhset.c cmdjson_lhset.c cmdjson_chset.c \
            cmd_pubsub.c cmd_dispatch.c
LIB_SRCS  = $(CORE_SRCS) $(CMD_SRCS)
LIB_OBJS  = $(LIB_SRCS:.c=.o)

.PHONY: all shared java install clean
all: libmredis.a libmredis.so mredismgr mredis_resp_server
shared: libmredis.so

%.o: %.c
	$(CC) $(CPPFLAGS) $(CFLAGS) -std=c11 -fPIC -MMD -MP -c -o $@ $<

-include $(LIB_OBJS:.o=.d) r_server.d mredismgr.d salvage.d

libmredis.a: $(LIB_OBJS) Makefile
	$(RM) $@.tmp
	$(AR) rcs $@.tmp $(LIB_OBJS)
	mv -f $@.tmp $@

libmredis.so.1: $(LIB_OBJS) mredis.map
	$(CC) $(LDFLAGS) -shared -Wl,-z,defs -Wl,-soname,libmredis.so.1 -Wl,--version-script=mredis.map -o $@ $(LIB_OBJS) $(LDLIBS)

libmredis.so: libmredis.so.1
	ln -sf libmredis.so.1 $@

mredismgr: mredismgr.o salvage.o libmredis.a
	$(CC) $(LDFLAGS) -o $@ $^ $(LDLIBS)

mredis_resp_server: r_server.o libmredis.a
	$(CC) $(LDFLAGS) -o $@ $^ $(LDLIBS)

java: mredis-java.jar libmredis_jni.so

build/java/.compiled: MRedis.java
	@test -x "$(JDK_HOME)/bin/javac" || { echo "Set JDK_HOME to a JDK installation"; exit 1; }
	mkdir -p build/java/classes build/java/include
	"$(JDK_HOME)/bin/javac" --release 8 -encoding UTF-8 -h build/java/include -d build/java/classes $<
	touch $@

mredis-java.jar: build/java/.compiled
	"$(JDK_HOME)/bin/jar" cf $@ -C build/java/classes com/mredis

libmredis_jni.so: MRedisNative.c build/java/.compiled libmredis.so $(wildcard *.h) include/mredis/mredis.h
	$(CC) $(CPPFLAGS) $(CFLAGS) -std=c11 -fPIC -I"$(JDK_HOME)/include" -I"$(JDK_HOME)/include/linux" -Ibuild/java/include $(LDFLAGS) -shared -Wl,-z,defs -o $@ $< -L. -Wl,-rpath,'$$ORIGIN' -lmredis $(LDLIBS)

install: all
	install -d "$(DESTDIR)$(PREFIX)/bin" "$(DESTDIR)$(PREFIX)/lib" "$(DESTDIR)$(PREFIX)/include/mredis"
	install -m 755 mredismgr mredis_resp_server "$(DESTDIR)$(PREFIX)/bin/"
	install -m 755 libmredis.so.1 "$(DESTDIR)$(PREFIX)/lib/"
	ln -sf libmredis.so.1 "$(DESTDIR)$(PREFIX)/lib/libmredis.so"
	install -m 644 libmredis.a "$(DESTDIR)$(PREFIX)/lib/"
	install -m 644 include/mredis/mredis.h "$(DESTDIR)$(PREFIX)/include/mredis/"

clean:
	$(RM) *.o *.d libmredis.a libmredis.so libmredis.so.1 mredismgr mredis_resp_server mredis-java.jar libmredis_jni.so
	$(RM) -r build/java
