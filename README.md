# mredis

mredis is a Linux database for memory-mapped files and POSIX shared memory. C, Python and Java applications can open a store directly. A RESP server provides TCP access to the same data.

## Build and try it

Build with GCC and GNU Make. Run these commands at the repository root.

```sh
make -j4
work=$(mktemp -d)
./mredismgr create --file "$work/example.db" 16M 256
./mredismgr --file "$work/example.db" --run SET greeting hello
./mredismgr --file "$work/example.db" --run GET greeting
```

To serve this file locally, run `./mredis_resp_server --bind 127.0.0.1 --port 6389 --file "$work/example.db"`.

The default store format is v7. The optional v8 journal provides process-crash recovery for selected HASH and CSET writes and can substantially increase write latency.

## Bindings

The [C header](include/mredis/mredis.h) defines the native API. Run `make install PREFIX=/your/prefix` to install the native binaries, libraries and header. For Python, see the [binding instructions](python/README.rst). For JNI, set `JDK_HOME` to a JDK with `javac --release 8` support and run `make java`.
