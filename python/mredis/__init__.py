"""Binary-safe local FILE/SHM access to libmredis (Linux, Python 3.8+)."""

import ctypes as C
import os
from pathlib import Path
import threading

__all__ = ['MRedis', 'MRedisError', 'CommandError']


class MRedisError(RuntimeError):
    """Local handle or library failure."""


class CommandError(MRedisError):
    """An ERROR reply returned by mredis."""


def _library(path):
    if path is None:
        path = os.environ.get('MREDIS_LIBRARY')
    if path is None:
        root = Path(__file__).resolve().parents[2]
        path = root / 'lib' / 'libmredis.so.1'
        if not path.is_file():
            path = root / 'libmredis.so.1'
    lib = C.CDLL(os.fspath(path), use_errno=True)
    signatures = {
        'mredisOpenLocal': ([C.c_char_p, C.c_int, C.c_uint64, C.c_uint32], C.c_void_p),
        'mredis_close': ([C.c_void_p], None),
        'mredisCommandArgv': ([C.c_void_p, C.c_int, C.POINTER(C.c_char_p),
                               C.POINTER(C.c_size_t)], C.c_void_p),
        'mredisReplyType': ([C.c_void_p], C.c_int),
        'mredisReplyInteger': ([C.c_void_p], C.c_int64),
        'mredisReplyDouble': ([C.c_void_p], C.c_double),
        'mredisReplyData': ([C.c_void_p, C.POINTER(C.c_size_t)], C.c_void_p),
        'mredisReplyCount': ([C.c_void_p], C.c_size_t),
        'mredisReplyElement': ([C.c_void_p, C.c_size_t], C.c_void_p),
        'reply_free': ([C.c_void_p], None),
        'mredis_sync': ([C.c_void_p, C.c_int], C.c_int),
        'mredis_resync_mapping': ([C.c_void_p], C.c_int),
    }
    for name, (args, result) in signatures.items():
        function = getattr(lib, name)
        function.argtypes = args
        function.restype = result
    return lib


class MRedis:
    """Open an existing store, or explicitly create a missing store.

    backend='file' resolves paths to absolute paths; backend='shm' requires
    a POSIX /name. A handle serializes its calls and must not cross fork.
    Returned bytes/containers own their memory independently of the handle.
    """

    def __init__(self, path, *, backend='file', create=False,
                 size=64 * 1024 * 1024, buckets=4096,
                 decode_responses=False, encoding='utf-8', library=None):
        self._handle = None
        self._pid = os.getpid()
        self._lock = threading.RLock()
        if backend not in ('file', 'shm'):
            raise ValueError("backend must be 'file' or 'shm'")
        path = os.fsdecode(os.fspath(path))
        if not path or '\x00' in path:
            raise ValueError('store path must be nonempty and contain no NUL')
        if backend == 'file':
            path = os.path.abspath(path)
            if '/' not in path[1:]:
                raise ValueError('FILE path must include a directory, for example /tmp/store')
        elif not path.startswith('/') or len(path) == 1 or '/' in path[1:]:
            raise ValueError('SHM name must have the form /name')
        if not isinstance(size, int) or not 16 * 1024 * 1024 <= size <= (1 << 63) - 4096:
            raise ValueError('size must be an integer of at least 16 MiB')
        if not isinstance(buckets, int) or not 1 <= buckets <= 0xffffffff:
            raise ValueError('buckets must be in 1..UINT32_MAX')
        self.path = path
        self.decode_responses = decode_responses
        self.encoding = encoding
        self._lib = _library(library)
        C.set_errno(0)
        self._handle = self._lib.mredisOpenLocal(os.fsencode(path), int(create), size, buckets)
        if not self._handle:
            error = C.get_errno()
            raise OSError(error, 'mredis open failed', path)

    def _check_pid(self):
        if os.getpid() != self._pid:
            raise MRedisError('handle inherited across fork; open a new MRedis in the child')

    def _check_open(self):
        if not self._handle:
            raise MRedisError('mredis handle is closed')

    def _encode(self, value):
        if isinstance(value, str):
            return value.encode(self.encoding)
        if isinstance(value, (bytes, bytearray, memoryview)):
            return bytes(value)
        if isinstance(value, (int, float)):
            return str(value).encode('ascii')
        raise TypeError('command arguments must be str, bytes-like, int or float')

    def _decode(self, reply):
        kind = self._lib.mredisReplyType(reply)
        if kind == 4:
            return None
        if kind == 3:
            return self._lib.mredisReplyInteger(reply)
        if kind == 7:
            return self._lib.mredisReplyDouble(reply)
        if kind == 2:
            return [self._decode(self._lib.mredisReplyElement(reply, i))
                    for i in range(self._lib.mredisReplyCount(reply))]
        if kind in (1, 5, 6):
            length = C.c_size_t()
            address = self._lib.mredisReplyData(reply, C.byref(length))
            data = C.string_at(address, length.value)
            if kind == 6:
                raise CommandError(data.decode(self.encoding, errors='replace'))
            return data.decode(self.encoding) if self.decode_responses else data
        raise MRedisError('unsupported reply type: {}'.format(kind))

    def execute(self, *args):
        """Execute separated arguments, without formatting or RESP/TCP."""
        self._check_pid()
        if not 1 <= len(args) <= 1024:
            raise ValueError('execute requires 1..1024 arguments')
        values = [self._encode(arg) for arg in args]
        if any(len(value) > 8 * 1024 * 1024 for value in values):
            raise ValueError('argument exceeds Python binding limit of 8 MiB')
        argv = (C.c_char_p * len(values))(*values)
        lengths = (C.c_size_t * len(values))(*(len(value) for value in values))
        with self._lock:
            self._check_open()
            if self._lib.mredis_resync_mapping(self._handle) != 0:
                raise MRedisError('mapping refresh failed')
            reply = self._lib.mredisCommandArgv(self._handle, len(values), argv, lengths)
            if not reply:
                raise MemoryError('mredis returned a NULL reply')
            try:
                return self._decode(reply)
            finally:
                self._lib.reply_free(reply)

    call = execute

    def get(self, key):
        return self.execute('GET', key)

    def set(self, key, value):
        return self.execute('SET', key, value)

    def hset(self, key, field=None, value=None, *, mapping=None):
        args = ['HSET', key]
        if field is not None:
            args.extend((field, value))
        if mapping is not None:
            for name, item in mapping.items():
                args.extend((name, item))
        if len(args) == 2:
            raise ValueError('hset requires field/value or a nonempty mapping')
        return self.execute(*args)

    def hget(self, key, field):
        return self.execute('HGET', key, field)

    def hgetall(self, key):
        values = self.execute('HGETALL', key)
        if len(values) % 2:
            raise MRedisError('HGETALL returned an odd number of elements')
        return dict(zip(values[::2], values[1::2]))

    def delete(self, *keys):
        return self.execute('DEL', *keys)

    def sync(self, *, asynchronous=False):
        self._check_pid()
        with self._lock:
            self._check_open()
            if self._lib.mredis_sync(self._handle, int(asynchronous)) != 0:
                raise MRedisError('mredis sync failed')

    def close(self):
        self._check_pid()
        with self._lock:
            if self._handle:
                self._lib.mredis_close(self._handle)
                self._handle = None

    def __enter__(self):
        self._check_pid()
        self._check_open()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def __del__(self):
        if getattr(self, '_handle', None) and os.getpid() == self._pid:
            self.close()
