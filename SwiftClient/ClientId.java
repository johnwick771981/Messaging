
package johnwick771981.smart.swift;

import johnwick771981.common.io.Encodings;
import johnwick771981.common.primitive.PrimitiveTypeUtils;
import johnwick771981.common.util.Numerics;
import johnwick771981.common.util.ProcessInfo;

import java.io.IOException;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;

import java.nio.ByteBuffer;

import java.util.NoSuchElementException;
import java.util.StringTokenizer;

/**
 * A representation of a remote SWIFT application. All SWIFT processes
 * listen on one TCP port and each application is uniquely identified
 * by the InetSocketAddress of this TCP listener and the pid of the
 * process.
 */
public class ClientId
{
    /**
     * Separator for the host, port and pid in the ClientId.
     */
    private static final String SEPARATOR = ":";

    /**
     * Useful for deserialization.
     */
    private static final ThreadLocal<StringBuilder> ourStringBuilder =
        new ThreadLocal<StringBuilder>() {
            @Override
            public StringBuilder initialValue()
            {
                return new StringBuilder();
            }
        };

    /**
     * The serialized length of the ClientId excluding application identifier.
     *
     * <p>The serialized length of ClientId excluding the application
     * identifier consists of ip address (4 bytes), port (2 bytes),
     * pid(2 bytes), and a byte (value 0) indicating  that the application
     * identifier is not included in the message.
     */
    private static final int SERIALIZED_LENGTH_WITHOUT_APP_ID = 9;

    /**
     * Used for temporary construction of InetAddress in byte form.
     */
    private static final ThreadLocal<byte[]> ourAddressBytes =
        new ThreadLocal<byte[]>() {
            @Override
            protected byte[] initialValue() {
                return new byte[4];
            }
        };

    /**
     * The number of ClientIds to cache.  Note that this MUST
     * be a power of 2.
     */
    private static final int ourCacheLength = 4 * 1024;

    /**
     * We're going to cache ClientIds here, using a hash scheme.
     */
    private static final ClientId[] ourCache = new ClientId[ourCacheLength];

    /**
     * An exception indicating a problem determining the ClientId.
     */
    public static class InvalidClientIdException extends Exception
    {
        private static final long serialVersionUID = 5798031839488021179L;
        public InvalidClientIdException()            { super(); }
        public InvalidClientIdException(String msg)  { super(msg); }
        public InvalidClientIdException(Throwable e) { super(e); }
    }

    /* ********************* Members *************************** */

    /**
     * ClientId in long form.
     *
     * <p>We encode {@link #myAddr} and pid into 8 byte long by putting
     * the ip address in first 4 bytes, port in next 2 bytes and pid
     * value into last 2 bytes.</p>
     */
    private final long myClientId;

    /**
     * TCP listener address of the client represented by this ClientId.
     */
    private final InetSocketAddress myAddr;

    /**
     * Cache the hash value of address bytes from {@link #myAddr}
     * in order to reduce garbage.
     */
    private final int myAddrBytes;

    /**
     * Pid of the current process.
     *
     * <p>If the pid value is more than 65535, we truncate it to a 2 byte
     * value and store the truncated value.</p>
     */
    private final int myPid;

    /**
     * The unique identifier for the application running with this ClientId
     * in SWIFT network.
     *
     * <p>Note that the application id may contain some details like the
     * domain name, subdomain name, application name etc.
     */
    private String myAppId;

    /**
     * String format of this ClientId that includes host, port, pid and
     * application identifier. We cache this to avoid garbage.
     */
    private String myClientIdStr;

    /**
     * String format of this ClientId excluding the application identifier.
     * It only includes host:port:pid. We cache this to avoid garbage.
     */
    private String myClientIdStrExcludingAppId;

    /**
     * The serialized length of this ClientId.
     *
     * <p>Note that this value is computed based on whether the application
     * identifier is defined or not.
     */
    private int mySerializedLength;

    /**
     * Obtain the ClientId using the given address, the current process's pid
     * obtained using {@link ProcessInfo} and the given application identifier.
     */
    public static ClientId obtain(InetSocketAddress addr, String appId)
    {
        byte[] bytes = addr.getAddress().getAddress();
        // Hacky check that we've got an IPv4 address.
        assert bytes.length == 4;

        String pidStr = ProcessInfo.getPid();

        if (pidStr == null) {
            return null;
        }

        try {
            int pid = Integer.parseInt(pidStr);
            return obtainClientId(bytes, addr.getPort(), pid, appId);
        }
        catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * Obtain the ClientId for the given address, pid and application
     * identifier.
     */
    public static ClientId obtain(InetSocketAddress addr,
                                  int pid,
                                  String appId)
    {
        byte[] bytes = addr.getAddress().getAddress();
        // Hacky check that we've got an IPv4 address.
        assert bytes.length == 4;

        return obtainClientId(bytes, addr.getPort(), pid, appId);
    }

    /**
     * Get the ClientId from the given long value and the application
     * identifier.
     */
    public static ClientId getClientId(long clientId, String appId)
    {
        // Given long value should contain the ip address in most significant
        // 4 bytes, port in the next 2 bytes and pid in last 2 bytes.
        byte[] addr = ourAddressBytes.get();
        for (int i = 0; i < 4; i++) {
            addr[i] = Numerics.long2byte(7 - i, clientId);
        }

        int port = 0;
        port |= Numerics.byte2int(1, Numerics.long2byte(3, clientId));
        port |= Numerics.byte2int(0, Numerics.long2byte(2, clientId));

        int pid = 0;
        pid |= Numerics.byte2int(1, Numerics.long2byte(1, clientId));
        pid |= Numerics.byte2int(0, Numerics.long2byte(0, clientId));

        return obtainClientId(addr, port, pid, appId);
    }

    /**
     * Get the ClientId by parsing the given string.
     *
     * <p>Note that this method parses the string form of ClientId
     * with or without the application identifier in it.
     *
     * @param clientIdStr The String representation of the ClientId.
     * @return ClientId parsed from the given String.
     */
    public static ClientId fromString(String clientIdStr)
        throws InvalidClientIdException
    {
        if (clientIdStr == null) {
            return null;
        }

        // Please note that this method is currently used only by the
        // CentralResolver and we need to make this more cleaner.
        try {
            String appId    = null;
            String str      = clientIdStr;
            int beginIndex  = clientIdStr.indexOf('(');

            // Check if the string contains the application identifier.
            if (beginIndex != -1) {
                // We now know that the application identifier is present in
                // the string. So, the string will be in the form of
                // appId(host:port:pid).
                appId = clientIdStr.substring(0, beginIndex);
                int endIndex = clientIdStr.indexOf(')');

                // Extract the host:port:pid part from the clientIdStr.
                str = clientIdStr.substring(beginIndex + 1, endIndex);
            }

            // Extract the host, port and pid.
            StringTokenizer t = new StringTokenizer(str, SEPARATOR);

            String hostStr = t.nextToken();
            String portStr = t.nextToken();
            String pidStr  = t.nextToken();

            if (t.hasMoreTokens()) { // should have exhausted the input
                throw new InvalidClientIdException(
                    "Too many tokens that are delimited by " + SEPARATOR
                    + " in the ClientId : " + clientIdStr
                    + ", expected: [HOST_ADDRESS]" + SEPARATOR
                    + "[PORT]" + SEPARATOR + "[PID]");
            }

            int port = Integer.parseInt(portStr);
            int pid  = Integer.parseInt(pidStr);
            InetAddress addr = InetAddress.getByName(hostStr);

            return obtainClientId(addr.getAddress(), port, pid, appId);
        }
        catch (NoSuchElementException e) {
            throw new InvalidClientIdException(
                "Too few tokens that are delimited by " + SEPARATOR +
                "in addr: " + clientIdStr + ", expected: [HOST_ADDRESS]" +
                SEPARATOR + "[PORT]" + SEPARATOR + "[PID]");
        }
        catch (NumberFormatException ex) {
            throw new InvalidClientIdException(
                "Cannot parse a valid port/pid out of " + clientIdStr);
        }
        catch (UnknownHostException e) {
            throw new InvalidClientIdException(
                "Cannot parse a valid host name out of " + clientIdStr);
        }
    }

    /**
     * De-serializes a ClientId from a ByteBuffer.
     *
     * @param buf The buffer to read from.
     * @return A new ClientId constructed from the buffer.
     */
    public static ClientId read(ByteBuffer buf)
    {
        long clientIdLongValue = buf.getLong();
        String appId = null;

        // If the next byte has the value 1, it indicates that the
        // application identifier is present in the buffer.
        if (buf.get() == ((byte) 1)) {
            try {
                StringBuilder sb = ourStringBuilder.get();
                sb.setLength(0);
                Encodings.getString(buf, sb);
                appId = sb.toString();
            }
            catch (IOException e) {
                throw new IllegalArgumentException("Problem decoding String", e);
            }
        }

        return getClientId(clientIdLongValue, appId);
    }

    /**
     * Get the ClientId with the given address, port, pid and application id
     * from {@link #ourCache} if there is one, or else create a new one,
     * store it in {@link #ourCache}, and then return it.
     *
     * <p>Note that since we're not doing anything to properly publish
     * changes to ourCache, it's possible for another thread to take a
     * long time to see our changes.  We're operating on the
     * assumption that it doesn't really matter in practice.
     */
    private static ClientId obtainClientId(byte[] addr,
                                           int port,
                                           int pid,
                                           String appId)
    {
        // Note that pid might be more than 65535 on Windows and
        // hence we truncate the pid value to 2 byte value and use
        // that to construct the ClientId.
        int truncatedPid = 0;
        truncatedPid |= Numerics.byte2int(0, Numerics.int2byte(0, pid));
        truncatedPid |= Numerics.byte2int(1, Numerics.int2byte(1, pid));

        try {
            int addrBytes = encodeAddress(addr);

            int hc = 31 * (31 * addrBytes + port) + truncatedPid;
            int idx = hc & ourCacheLength - 1;
            ClientId cached = ourCache[idx];

            if ((cached == null) ||
                (cached.myAddrBytes != addrBytes) ||
                (cached.getAddr().getPort() != port) ||
                (cached.myPid != truncatedPid))
            {
                cached = new ClientId(
                    new InetSocketAddress(InetAddress.getByAddress(addr), port),
                    addrBytes,
                    truncatedPid,
                    appId
                );
                ourCache[idx] = cached;
            }

            //
            // Note that we might already have ClientId in cache with the
            // same host, port and pid but no application identifier.
            // We will need to update the cached copy with the application
            // identifier if it is defined now and is different from the
            // current application identifier.
            //
            if (appId != null && !appId.equals(cached.getAppId())) {
                cached.setAppId(appId);
            }

            return cached;
        }
        catch (UnknownHostException e) {
            throw new RuntimeException("Unknown host", e);
        }
    }

    /**
     * Makes an 8-byte long from the given arguments.
     */
    private static long makeClientId(InetAddress host,
                                     int port,
                                     int pid)
    {
        // The ClientId is 8 bytes: the first 4 are the ip address,
        // the next 2 are the port. The last 2 are the pid of process.
        byte[] clientIdBytes = new byte[8];

        // Use hashCode() here so that we support IPv6 addresses, too.
        // This may not be perfect if we have a lot of hash collisions
        // for the addresses in our space.  But for IPv4 addresses we should
        // have no problem, since the hashCode() is the same as the address
        // written as a 4-byte integer.
        int addressHash = host.hashCode();
        for (int i = 0; i < 4; i++) {
            clientIdBytes[i] = Numerics.int2byte(3 - i, addressHash);
        }

        // Note that all the TCP/UDP port numbers are less than 65536
        // and can fit in 2 bytes. So, we write only two least
        // significant bytes of the integer port here.
        clientIdBytes[4] = Numerics.int2byte(1, port);
        clientIdBytes[5] = Numerics.int2byte(0, port);

        // Write the pid into the last 2 bytes.
        clientIdBytes[6] = Numerics.int2byte(1, pid);
        clientIdBytes[7] = Numerics.int2byte(0, pid);

        return Numerics.bytesToLong(clientIdBytes);
    }

    /**
     * Encode the bytes in an int in such a way that if we serialize the
     * int, they get serialized the same way that the bytes would have been
     * serialized (big-endian order).
     */
    private static int encodeAddress(byte[] bytes)
    {
        return Byte.toUnsignedInt(bytes[0]) << 24 |
               Byte.toUnsignedInt(bytes[1]) << 16 |
               Byte.toUnsignedInt(bytes[2]) <<  8 |
               Byte.toUnsignedInt(bytes[3]) <<  0;
    }

    /**
     * Constructor.
     */
    private ClientId(InetSocketAddress addr,
                     int addrBytes,
                     int pid,
                     String appId)
    {
        myAddr      = addr;
        myAddrBytes = addrBytes;
        myPid       = pid;
        myAppId     = appId;
        myClientId  = makeClientId(addr.getAddress(), addr.getPort(), pid);

        computeSerializedLength();
    }

    /**
     * Returns the InetSocketAddress from this ClientId.
     */
    public InetSocketAddress getAddr()
    {
        return myAddr;
    }

    /**
     * Returns the application identifier from this ClientId.
     */
    public String getAppId()
    {
        return myAppId;
    }

    /**
     * Returns long form of this ClientId.
     */
    public long get()
    {
        return myClientId;
    }

    /**
     * Set the application identifier for this Client.
     *
     * @param appId The identifier of the application.
     */
    private void setAppId(String appId)
    {
        myAppId = appId;
        computeSerializedLength();
    }

    /**
     * Computes the serialized length of this ClientId and assigns to
     * mySerializedLength. This method is invoked if the application
     * identifier is updated in a ClientId.
     */
    private void computeSerializedLength()
    {
        if (myAppId == null) {
            mySerializedLength = SERIALIZED_LENGTH_WITHOUT_APP_ID;
        }
        else {
            mySerializedLength =
                SERIALIZED_LENGTH_WITHOUT_APP_ID
                + Encodings.computeStringSize(myAppId);
        }
    }

    /**
     * Two ClientIds are equal if their long values are equal.
     */
    @Override
    public boolean equals(Object rhs)
    {
        if (rhs instanceof ClientId) {
            return myClientId == ((ClientId) rhs).myClientId;
        }

        return false;
    }

    /**
     * The hash of a ClientId is the hash of its long value.
     */
    @Override
    public int hashCode()
    {
        return PrimitiveTypeUtils.HashCode.get(myClientId);
    }

    /**
     * Makes a pretty string representation of this ClientId with or without
     * including the application identifier based on the given flag.
     *
     * @param shouldIncludeAppId Indicates whether we should include the
     *                           application identifier in the string
     *                           representation of this ClientId.
     */
    public String toString(boolean shouldIncludeAppId)
    {
        if (shouldIncludeAppId) {
            return toString();
        }

        if (myClientIdStrExcludingAppId == null) {
            myClientIdStrExcludingAppId =
                myAddr.getAddress().getHostAddress()
                + SEPARATOR + myAddr.getPort()
                + (myPid != 0 ? SEPARATOR + myPid : "");
        }

        return myClientIdStrExcludingAppId;
    }

    /**
     * Makes a pretty string representation of this ClientId
     * (InetSocketAddrees, pid, appId).
     */
    @Override
    public String toString()
    {
        if (myClientIdStr == null) {
            if (myAppId == null) {
                return toString(false);
            }

            myClientIdStr = myAppId + "(" + toString(false) + ")";
        }

        return myClientIdStr;
    }

    /**
     * Serializes a ClientId to a ByteBuffer.
     *
     * @param buf The buffer to write this ClientId to.
     */
    public void write(ByteBuffer buf)
    {
        buf.putLong(myClientId);

        // Write a byte indicating if the application identifier is
        // included in the buffer.
        if (myAppId == null) {
            buf.put((byte) 0);
        }
        else {
            buf.put((byte) 1);
            Encodings.putString(buf, myAppId);
        }
    }

    /**
     * Serializes a ClientId to the given ByteBuffer. If shouldWriteAppId
     * is true, we include the application identifier in the serialized
     * ClientId, otherwise we just include the host, port and pid in the
     * buffer.
     *
     * @param buf The buffer to write this ClientId to.
     * @param shouldWriteAppId Flag indicating whether we want to include the
     *                         application identifier in the message.
     */
    public void write(ByteBuffer buf, boolean shouldWriteAppId)
    {
        if (shouldWriteAppId) {
            write(buf);
        }
        else {
            buf.putLong(myClientId);

            // We insert a value of 0, to indicate that the buffer does not
            // contain application identifier. Here, we send the message without
            // application identifier of ClientId.
            buf.put((byte) 0);
        }
    }

    /**
     * Returns the length in bytes of the space this object
     * takes up in a ByteBuffer.
     *
     * @return The serialized length of this object, in bytes.
     */
    public int getSerializedLength()
    {
        return mySerializedLength;
    }

    /**
     * Returns the length in bytes of the space taken by host:port:pid part
     * of the ClientId.
     *
     * <p>Note that this method should be used to get the space this object
     * takes up when we write ClientId with {@link #write(ByteBuffer, boolean)}
     * with false.
     */
    public static int getSerializedLengthWithoutAppId()
    {
        return SERIALIZED_LENGTH_WITHOUT_APP_ID;
    }
}
