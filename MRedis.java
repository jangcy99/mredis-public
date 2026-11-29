package com.mredis;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/** Direct local FILE/SHM binding. Close explicitly or use try-with-resources. */
public class MRedis implements AutoCloseable
{
    public enum Backend { SHM, FILE }
    public enum Mode { FIFO, LATEST }
    public static final int STRING = 1, ARRAY = 2, INTEGER = 3, NIL = 4;
    public static final int STATUS = 5, ERROR = 6, DOUBLE = 7;
    private static final int MAX_ARGUMENT = 8 * 1024 * 1024;
    private static final Object SUBSCRIBER_LOCK = new Object();
    private static final ThreadLocal<MRedis> THREAD_SUBSCRIBER = new ThreadLocal<MRedis>();
    private static int subscriberOwners;
    private long handlePtr;
    private Thread subscriberThread;

    static
    {
        System.loadLibrary("mredis_jni");
    }

    /** Compatibility constructor: open an existing SHM store. */
    public MRedis(String name)
    {
        this(name, Backend.SHM, false, 0, 0);
    }

    /** Compatibility constructor: exclusively create a new SHM store, in MiB. */
    public MRedis(String name, long sizeMB)
    {
        this(name, Backend.SHM, true, Math.multiplyExact(sizeMB, 1024L * 1024), 4096);
    }

    public MRedis(String path, Backend backend)
    {
        this(path, backend, false, 0, 0);
    }

    private MRedis(String path, Backend backend, boolean create, long bytes, int buckets)
    {
        byte[] name = storePath(path, backend);
        if (create && (bytes < 16L * 1024 * 1024 || bytes > Long.MAX_VALUE - 65536 || buckets <= 0)) throw new IllegalArgumentException("creation requires >=16 MiB and positive bucket count");
        handlePtr = nativeOpen(name, backend.ordinal(), create, bytes, buckets);
        if (handlePtr == 0) throw new IllegalStateException("mredis open returned no handle");
    }

    public static MRedis open(String path, Backend backend)
    {
        return new MRedis(path, backend);
    }

    /** Exclusively create; an existing store is never replaced. Size is bytes. */
    public static MRedis create(String path, Backend backend, long bytes, int buckets)
    {
        return new MRedis(path, backend, true, bytes, buckets);
    }

    public static MRedis openFile(String path)
    {
        return open(path, Backend.FILE);
    }

    public static MRedis createFile(String path, long sizeMB)
    {
        return create(path, Backend.FILE, Math.multiplyExact(sizeMB, 1024L * 1024), 4096);
    }

    private static byte[] storePath(String path, Backend backend)
    {
        if (backend == null || path == null || path.length() == 0 || path.indexOf('\0') >= 0) throw new IllegalArgumentException("invalid backend or path");
        if (backend == Backend.SHM)
        {
            if (!path.startsWith("/") || path.length() == 1 || path.indexOf('/', 1) >= 0) throw new IllegalArgumentException("SHM name must be /name");
        }
        else path = Paths.get(path).toAbsolutePath().normalize().toString();
        return path.getBytes(StandardCharsets.UTF_8);
    }

    private void requireOpen()
    {
        if (handlePtr == 0) throw new IllegalStateException("mredis handle is closed");
    }

    private static boolean virtualThread()
    {
        try
        {
            Method method = Thread.class.getMethod("isVirtual");
            return ((Boolean)method.invoke(Thread.currentThread())).booleanValue();
        }
        catch (NoSuchMethodException oldJdk)
        {
            return false;
        }
        catch (ReflectiveOperationException error)
        {
            throw new IllegalStateException("cannot determine subscriber thread type", error);
        }
    }

    private void claimSubscriberThread()
    {
        if (virtualThread()) throw new IllegalStateException("subscriptions require a platform thread");
        synchronized (SUBSCRIBER_LOCK)
        {
            if (subscriberThread != null && subscriberThread != Thread.currentThread()) throw new IllegalStateException("subscriber commands require their owning thread");
            MRedis other = THREAD_SUBSCRIBER.get();
            if (other != null && other != this) throw new IllegalStateException("another MRedis owns this thread's subscriber queue");
            if (subscriberThread == null)
            {
                subscriberThread = Thread.currentThread();
                THREAD_SUBSCRIBER.set(this);
                subscriberOwners++;
            }
        }
    }

    public synchronized Reply exec(String... args)
    {
        if (args == null || args.length == 0 || args.length > 1024) throw new IllegalArgumentException("command requires 1..1024 arguments");
        byte[][] bytes = new byte[args.length][];
        for (int i = 0; i < args.length; i++)
        {
            if (args[i] == null) throw new IllegalArgumentException("null command argument");
            bytes[i] = args[i].getBytes(StandardCharsets.UTF_8);
        }
        return execBytes(bytes);
    }

    /** Binary-safe command, including NUL in keys, fields and payloads. */
    public synchronized Reply execBytes(byte[]... args)
    {
        requireOpen();
        if (args == null || args.length == 0 || args.length > 1024) throw new IllegalArgumentException("command requires 1..1024 arguments");
        for (byte[] arg : args)
            if (arg == null || arg.length > MAX_ARGUMENT) throw new IllegalArgumentException("null or oversized argument");
        String command = new String(args[0], StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT);
        if (command.equals("SUBSCRIBEX") || command.equals("UNSUBSCRIBEX") || command.equals("PUBSUBX")) claimSubscriberThread();
        if (command.equals("SUBSCRIBE") || command.equals("UNSUBSCRIBE")) throw new IllegalArgumentException("Java receive supports X subscriptions; use SUBSCRIBEX");
        return nativeExec(handlePtr, args);
    }

    public synchronized Reply execChecked(String... args)
    {
        return exec(args).throwIfError();
    }

    public synchronized Reply subscribe(String channel, Mode mode, Integer recordLength)
    {
        if (mode == null) throw new IllegalArgumentException("null subscription mode");
        if (recordLength == null) return execChecked("SUBSCRIBEX", channel, mode.name());
        if (recordLength.intValue() < 0 || recordLength.intValue() > 1048576) throw new IllegalArgumentException("record length must be 0..1048576 bytes");
        return execChecked("SUBSCRIBEX", channel, mode.name(), "RECORDLEN", recordLength.toString());
    }

    /** Poll current thread's X queue; null means timeout. Maximum wait is 60 s. */
    public synchronized Message receive(int timeoutMillis)
    {
        requireOpen();
        if (timeoutMillis < 0 || timeoutMillis > 60000) throw new IllegalArgumentException("timeout must be 0..60000 ms");
        if (subscriberThread != Thread.currentThread()) throw new IllegalStateException("receive requires the subscription owner");
        byte[] wire = nativeReceive(timeoutMillis);
        return wire == null ? null : Message.parse(wire);
    }

    public synchronized void sync(boolean asynchronous)
    {
        requireOpen();
        nativeSync(handlePtr, asynchronous);
    }

    @Override
    public synchronized void close()
    {
        if (handlePtr == 0) return;
        if (subscriberThread != null)
        {
            if (subscriberThread != Thread.currentThread()) throw new IllegalStateException("close subscriptions on their owning thread");
            synchronized (SUBSCRIBER_LOCK)
            {
                nativeSubscriberClose();
                THREAD_SUBSCRIBER.remove();
                subscriberThread = null;
                subscriberOwners--;
            }
        }
        nativeClose(handlePtr);
        handlePtr = 0;
    }

    /** Call only after all subscription owners have closed and joined. */
    public static void shutdownSubscribers()
    {
        synchronized (SUBSCRIBER_LOCK)
        {
            if (subscriberOwners != 0) throw new IllegalStateException("close all subscriber owners before shutdown");
            nativeShutdownSubscribers();
        }
    }

    /** Compatibility API: unlink a SHM name after closing all its users. */
    public void destroy(String name)
    {
        destroy(name, Backend.SHM);
    }

    public static void destroy(String path, Backend backend)
    {
        nativeDestroy(storePath(path, backend), backend.ordinal());
    }

    private static native long nativeOpen(byte[] path, int backend, boolean create, long bytes, int buckets);
    private static native void nativeClose(long handle);
    private static native void nativeDestroy(byte[] path, int backend);
    private static native Reply nativeExec(long handle, byte[][] args);
    private static native byte[] nativeReceive(int timeoutMillis);
    private static native void nativeSubscriberClose();
    private static native void nativeShutdownSubscribers();
    private static native void nativeSync(long handle, boolean asynchronous);

    public static class Reply
    {
        public int type;
        public long integer;
        public double dval;
        public String string;
        /** Exact bytes. String is a convenience UTF-8 decoding, not a binary representation. */
        public byte[] data;
        public List<Reply> elements = new ArrayList<Reply>();

        private void setData(byte[] bytes)
        {
            data = bytes;
            string = new String(bytes, StandardCharsets.UTF_8);
        }

        public Reply throwIfError()
        {
            if (type == ERROR) throw new CommandException(string, integer);
            return this;
        }

        @Override
        public String toString()
        {
            switch (type)
            {
            case STRING:
            case STATUS:
                return string == null ? "" : string;
            case ERROR:
                return "ERR: " + string;
            case INTEGER:
                return Long.toString(integer);
            case DOUBLE:
                return Double.toString(dval);
            case NIL:
                return "(nil)";
            case ARRAY:
                return elements.toString();
            default:
                return "Unknown(" + type + ")";
            }
        }
    }

    public static final class CommandException extends RuntimeException
    {
        private static final long serialVersionUID = 1L;
        public final long code;
        private CommandException(String message, long code)
        {
            super(message);
            this.code = code;
        }
    }

    public static final class Message
    {
        public final byte[] channel, key, payload;
        public final long sequence;

        private Message(byte[] channel, byte[] key, byte[] payload, long sequence)
        {
            this.channel = channel;
            this.key = key;
            this.payload = payload;
            this.sequence = sequence;
        }

        private static Message parse(byte[] wire)
        {
            FrameReader reader = new FrameReader(wire);
            int count = Integer.parseInt(reader.line('*'));
            if (count != 4 && count != 5) throw new IllegalStateException("invalid X message size");
            if (!Arrays.equals(reader.bulk(), "messagex".getBytes(StandardCharsets.US_ASCII))) throw new IllegalStateException("invalid X message verb");
            byte[] channel = reader.bulk();
            byte[] key = count == 5 ? reader.bulk() : null;
            byte[] payload = reader.bulk();
            long sequence = Long.parseLong(reader.line(':'));
            if (reader.offset != wire.length) throw new IllegalStateException("trailing X message data");
            return new Message(channel, key, payload, sequence);
        }
    }

    private static final class FrameReader
    {
        private final byte[] wire;
        private int offset;
        private FrameReader(byte[] wire)
        {
            this.wire = wire;
        }
        private String line(char marker)
        {
            if (offset >= wire.length || wire[offset++] != marker) throw new IllegalStateException("invalid RESP marker");
            int start = offset;
            while (offset + 1 < wire.length && !(wire[offset] == '\r' && wire[offset + 1] == '\n')) offset++;
            if (offset + 1 >= wire.length) throw new IllegalStateException("incomplete RESP line");
            String text = new String(wire, start, offset - start, StandardCharsets.US_ASCII);
            offset += 2;
            return text;
        }
        private byte[] bulk()
        {
            int length = Integer.parseInt(line('$'));
            if (length < 0 || length > wire.length - offset - 2) throw new IllegalStateException("invalid RESP bulk length");
            byte[] data = Arrays.copyOfRange(wire, offset, offset + length);
            offset += length;
            if (wire[offset++] != '\r' || wire[offset++] != '\n') throw new IllegalStateException("invalid RESP bulk terminator");
            return data;
        }
    }
}
