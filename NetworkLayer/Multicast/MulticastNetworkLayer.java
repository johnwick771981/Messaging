

package johnwick771981.smart.swift;

import johnwick771981.common.net.Ip4Address;
import johnwick771981.common.net.SystemSocket;
import johnwick771981.common.net.constants.AddressFamily;
import johnwick771981.common.net.constants.SocketType;
import johnwick771981.common.primitive.GenericToIntHashMap;
import johnwick771981.common.primitive.IntHashSet;
import johnwick771981.common.primitive.IntSet;
import johnwick771981.common.util.LogFactory;

import johnwick771981.smart.swift.stats.SwiftStatistics;

import java.io.IOException;

import java.net.DatagramPacket;
import java.net.InetSocketAddress;
import java.net.MulticastSocket;
import java.net.SocketException;

import java.nio.ByteBuffer;

import java.util.HashMap;
import java.util.Map;
import java.util.TimerTask;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * An abstract implementation of NetworkLayer for multicast sockets.
 * This class currently implements multicast sends using Java based
 * MulticastSocket. Sub-classes override only the multicast receive
 * functionality for now.
 *
 */
public abstract class MulticastNetworkLayer extends NetworkLayer
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(MulticastNetworkLayer.class);

    /**
     * DatagramPacket for sending.
     */
    private final ThreadLocal<DatagramPacket> mySendPacket =
        new ThreadLocal<DatagramPacket>() {
            @Override
            protected DatagramPacket initialValue()
            {
                return new DatagramPacket(new byte[0], 0);
            }
        };

    /**
     * The TTL of all multicast packets that are sent.
     */
    private static final int MC_SOCKET_SEND_TIME_TO_LIVE = 16;

    /**
     * Flag indicating whether we are configured to use SystemSocket
     * from the catsjni library instead of Java based MulticastSocket
     * for sending multicast data.
     */
    private static final boolean USE_CATSJNI_SOCKET_FOR_SENDING =
        SwiftProperties.isUseCatsJniMcastSocketsForSend();

    /**
     * The amount of time to wait in the receiving thread for incoming
     * messages before testing whether the thread should be closed.
     */
    protected static final int MC_SOCKET_RECV_TIMEOUT_MS = 5 * 1000;

    /**
     * The size of the packet buffer on the receiving end, this is set to be
     * large enough to receive a single multicast (UDP) packet along with 1
     * extra byte in order to allow for overflow checks.
     */
    protected static final int MC_PACKET_RECV_BUFFER_SIZE = 65536;

    /**
     * The socket used to send messages.
     */
    private MulticastSocket myMulticastSendingSocket;

    /**
     * The SystemSocket used to send messages. We currently use a single
     * socket for sending traffic for all multicast addresses to avoid
     * creating too many open file handles. We may want to try using
     * multiple SystemSockets in future if required.
     */
    private SystemSocket mySystemSocket;

    /**
     * Direct ByteBuffer for holding data to be sent using SystemSocket.
     * Note that catsjni sockets do not work with HeapByteBuffers. We
     * transfer the data to be sent into this intermediate direct
     * ByteBuffer and hand it over to socket.
     */
    private ByteBuffer mySystemSocketSendBuffer;

    /**
     * Map from an InetSocketAddress to its Ip4Address form for the
     * multicast addresses we are publishing. We use this map when
     * configured to use catsjni sockets for sending data.
     *
     * <p>Note that this is currently accessed under the
     * EventDispatcher lock in a thread-safe manner.</p>
     */
    private final Map<InetSocketAddress, Ip4Address> mySendAddressMap =
        new HashMap<>();

    /**
     * Map from multicast address to the number of channels
     * sending over it.
     */
    private final GenericToIntHashMap<InetSocketAddress>
        mySendingAddressToReferenceCount = new GenericToIntHashMap<>();

    /**
     * A TimerTask for sending dummy keep-alive messages periodically
     * on all the published multicast addresses. These messages are sent
     * to keep the underlying multicast network paths active.
     *
     * <p>Note that the network routers may clear multicast network paths
     * that remain inactive for sometime (currently three minutes). This path
     * is setup again when multicast publisher resumes sending. However,
     * setting up the path again can cause some headloss. To avoid this,
     * we send periodic keep-alive messages that keep the multicast network
     * paths active in the router state.
     */
    private TimerTask myKeepAliveTimerTask;

    /**
     * SwiftStatistics instance to collect Swift related stats.
     */
    private final SwiftStatistics mySwiftStatistics;

    /**
     * The ClientId of the SwiftClient using this NetworkLayer.
     */
    private final ClientId myClientId;

    /**
     * Subclasses implement this method to start receiving messages
     * for the specified ChannelId on the specified multicast address.
     *
     * @param channelId The specified channelId.
     * @param addr Multicast address on which we want to receive messages.
     */
    public abstract void startReceiving(ChannelId channelId,
                                        InetSocketAddress addr);

    /**
     * Subclasses implement this method to stop receiving messages
     * for the specified ChannelId on the specified multicast address.
     *
     * @param channelId The specified channelId.
     * @param addr The multicast address on which we want to stop
     *             receiving messages.
     */
    public abstract void stopReceiving(ChannelId channelId,
                                       InetSocketAddress addr);

    /**
     * Constructor.
     */
    protected MulticastNetworkLayer(EventDispatcher dispatcher,
                                    ClientId clientId)
    {
        super(dispatcher);

        myClientId = clientId;
        mySwiftStatistics = SwiftStatistics.getInstance(myClientId);

        //
        // Schedule a repeating task with the dispatcher to send
        // keep-alive messages on all the published multicast
        // addresses with the specified delay.
        //
        long delayMs = SwiftProperties.getMulticastKeepAliveIntervalMs();

        if (delayMs > 0) {
            myKeepAliveTimerTask = dispatcher.scheduleRunnable(
                () -> {
                    // Send a primer message on all our published
                    // multicast addresses.
                    if (!mySendingAddressToReferenceCount.isEmpty()) {

                	for (InetSocketAddress addr :
                	    mySendingAddressToReferenceCount.keys())
                	{
                	    sendPrimer(addr);
                	}
                    }
                },
                delayMs,
                true /* repeating */
            );
        }
    }

    /**
     * Updates the current multicast header version based on the
     * specified CentralResolver service name.
     */
    public static void updateMcastHeaderVersion(String serviceName)
    {
        MulticastHeader.updateMulticastHeaderVersion(serviceName.hashCode());

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Updated multicast header version based on "
                    + " Central Resolver service : " + serviceName);
        }
    }

    /**
     * Updates the current multicast header version based on the
     * specified CentralResolver location.
     */
    public static void updateMcastHeaderVersion(InetSocketAddress addr)
    {
        MulticastHeader.updateMulticastHeaderVersion(addr.hashCode());

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Updated multicast header version based on "
                    + " Central Resolver address : " + addr);
        }
    }

    /**
     * Exception thrown to indicate that a malformed message has been
     * received over the multicast socket.
     */
    protected static class MalformedMessageException extends Exception
    {
        private static final long serialVersionUID = 8187578378263056940L;

        /**
         * Constructor.
         *
         * @param msg The exception message.
         */
        public MalformedMessageException(String msg)
        {
            super(msg);
        }
    }

    /**
     * Stops sending and receiving from all addresses.
     */
    @Override
    public void stop()
    {
        if (myMulticastSendingSocket != null) {
            myMulticastSendingSocket.close();
        }

        if (mySystemSocket != null) {
            mySystemSocket.close();
        }

        if (myKeepAliveTimerTask != null) {
            myKeepAliveTimerTask.cancel();
        }

        super.stop();
    }

    /**
     * Returns the ClientId of the SwiftClient using this NetworkLayer.
     */
    protected final ClientId getClientId()
    {
        return myClientId;
    }

    /**
     * "Primes" our application for sending on multicast to the given address,
     * by sending a dummy message. We buffer for a fixed period after the
     * primer message is sent, at which point we should be ready to send to
     * the given address.
     *
     * @param addr The address to enable for Multicast sending
     */
    public void startSending(InetSocketAddress addr)
    {
        if (USE_CATSJNI_SOCKET_FOR_SENDING) {
            openSystemSocket();
        }
        else {
            openMulticastSendingSocket();
        }

        int refCount = mySendingAddressToReferenceCount.get(addr, 0);
        if (refCount == 0) {

            if (USE_CATSJNI_SOCKET_FOR_SENDING) {
                mySendAddressMap.put(addr, new Ip4Address(addr));
            }

            mySwiftStatistics.includeMulticastSource(addr);
            sendPrimer(addr);
        }

        // Increment the reference count for this address.
        mySendingAddressToReferenceCount.put(addr, ++refCount);
    }

    /**
     * Stop sending messages to the specified multicast address.
     *
     * @param addr The multicast address which we want to stop sending messages.
     */
    public void stopSending(InetSocketAddress addr)
    {
        int refCount = mySendingAddressToReferenceCount.get(addr, 0);

        //
        // If the reference count is 1, that means no channel wants to
        // send over this address now, so we remove it from our state.
        //
        if (refCount == 1) {

            if (USE_CATSJNI_SOCKET_FOR_SENDING) {
                mySendAddressMap.remove(addr);
            }
            mySwiftStatistics.removeMulticastSource(addr);
            mySendingAddressToReferenceCount.remove(addr);
        }
        else if (refCount > 1) {
            // We only decrement the reference count in  this case.
            mySendingAddressToReferenceCount.put(addr, --refCount);
        }
    }

    /**
     * Creates a MulticastSocket enabled for sending to any address.
     * The destination address for any packet is placed into a
     * DatagramPacket structure, so we need only one MulticastSocket
     * for sending.
     */
    private void openMulticastSendingSocket()
    {
        if (myMulticastSendingSocket == null) {

            try {
                myMulticastSendingSocket = new MulticastSocket();
                myMulticastSendingSocket.setInterface(
                    SwiftProperties.getNetworkInterfaceAddress());

                myMulticastSendingSocket.setSendBufferSize(
                    SwiftProperties.getMcastSocketSendBufferSize());

                myMulticastSendingSocket.setTimeToLive(
                    MC_SOCKET_SEND_TIME_TO_LIVE);

                // Enable the multicast loopback mode. Note that the
                // argument to this method is DISABLE_LOOPBACK,
                // so should be false.
                myMulticastSendingSocket.setLoopbackMode(false);
            }
            catch (IOException e) {
                throw new RuntimeException("Could not create Multicast socket",
                                           e);
            }
        }
    }

    /**
     * Creates a SystemSocket for sending multicast data and
     * sets the required socket options.
     */
    private void openSystemSocket()
    {
        if (mySystemSocket != null) {
            return;
        }

        try {
            mySystemSocketSendBuffer = ByteBuffer.allocateDirect(
                SwiftProperties.getMaxAllowedMulticastDataSize());

            mySystemSocket = new SystemSocket(AddressFamily.AF_INET,
                                              SocketType.SOCK_DGRAM,
                                              0);

            Ip4Address intfAddr = new Ip4Address(
                SwiftProperties.getNetworkInterfaceAddress());
            mySystemSocket.setReuseAddress(true);
            mySystemSocket.bind(intfAddr);
            mySystemSocket.setInterface(intfAddr);

            mySystemSocket.setSendBufferSize(
                SwiftProperties.getMcastSocketSendBufferSize());
            mySystemSocket.setTimeToLive(MC_SOCKET_SEND_TIME_TO_LIVE);

            // Enable the multicast loopback mode. Note that the
            // argument to this method is DISABLE_LOOPBACK,
            // so should be false.
            mySystemSocket.disableMulticastLoopback(false);

            LOG.info("Created a SystemSocket with address: "
                     + mySystemSocket.getLocalAddress());
        }
        catch (IOException e) {
            throw new RuntimeException(
                "Encountered error while creating and configuring SystemSocket",
                e);
        }
    }

    /**
     * Sends a primer message over Multicast.
     *
     * @param addr The Multicast address to send to.
     */
    private void sendPrimer(InetSocketAddress addr)
    {
        ByteBuffer buf = SwiftByteBufferPool.shared().getInstance(
            MulticastHeader.getSerializedLength()
        );

        MulticastHeader.write(buf, MulticastHeader.PRIMER_MESSAGE_TYPE);

        buf.flip();

        sendNow(addr, buf);
        SwiftByteBufferPool.shared().releaseInstance(buf);
    }

    /**
     * Sends a message over Multicast.
     *
     * @param addr The Multicast address to send to.
     * @param msg The message to send
     * @param channelId The channel ID to tag the message with
     */
    public void send(InetSocketAddress addr,
                     SwiftMessage msg,
                     ChannelId channelId)
    {
        // serialize the message
        ByteBuffer buf = msg.getBuffer();

        // Record the position at which meaningful data will start in the
        // buffer.
        final int startPos;
        if (buf == null) {
            // TODO: find a better way to calculate the header length...
            // this is way too ugly

            final int limit =
                MulticastHeader.getSerializedLength()
                + channelId.getSerializedLength()
                + msg.getSerializedLength();

            buf = SwiftByteBufferPool.shared().getInstance(limit);
            buf.limit(limit);
            startPos = 0;
        }
        else {
            //
            // XXX When the buffer was serialized, we didn't know the
            // size of the ChannelId that was required, and therefore
            // over-allocated.
            //
            // Since we know the actual length of the NetworkLayer header
            // here, we now set the position to the correct value.
            //
            int headerLength =
                MulticastHeader.getSerializedLength()
                + channelId.getSerializedLength();

            startPos = MAX_NETWORK_LAYER_HEADER_LENGTH - headerLength;

            buf.position(startPos);
        }

        // write out the header, channel Id, and message
        MulticastHeader.write(buf, MulticastHeader.REGULAR_MESSAGE_TYPE);
        channelId.write(buf);
        msg.write(buf);

        buf.position(startPos);

        // Send the message.
        sendNow(addr, buf);

        //
        // Note that we should not release this buffer to the pool if it
        // is a part of a DurableData message since these messages are
        // retained in the publisher cache for retransmissions to clients.
        // We should probably handle this in better way in future.
        //
        if (!(msg instanceof SwiftMessage.DurableData)) {
            SwiftByteBufferPool.shared().releaseInstance(buf);
        }

        msg.releaseInstance();
    }

    protected void sendNow(InetSocketAddress addr, ByteBuffer msg)
    {
        if (msg.remaining() >
            SwiftProperties.getMaxAllowedMulticastDataSize())
        {
            throw new RuntimeException(
                "Cannot send " + msg.remaining()
                + " bytes of data over multicast, max allowed data"
                + " size is "
                + SwiftProperties.getMaxAllowedMulticastDataSize()
                + " bytes.");
        }

        if (USE_CATSJNI_SOCKET_FOR_SENDING) {

            // If we are configured to use catsjni SystemSocket, we first
            // transfer the data to an intermediate direct ByteBuffer
            // since catsjni sockets do not work with Heap ByteBuffer.
            mySystemSocketSendBuffer.clear();
            mySystemSocketSendBuffer.put(msg);
            mySystemSocketSendBuffer.flip();

            try {
                int numBytesSent =
                    mySystemSocket.sendTo(mySystemSocketSendBuffer,
                                          mySendAddressMap.get(addr),
                                          0);

                mySwiftStatistics.updateMulticastSourceStats(addr, 1,
                                                             numBytesSent);
            }
            catch (InterruptedException e) {
                LOG.warning(
                    "Interrupted while trying to send on SystemSocket on address "
                    + addr);
            }
            catch (SocketException e) {
                throw new RuntimeException(
                    "Failed to send on SystemSocket over address " + addr,
                    e);
            }
        }
        else {
            final DatagramPacket sendPacket = mySendPacket.get();
            sendPacket.setData(msg.array(),
                               msg.position() + msg.arrayOffset(),
                               msg.remaining());
            sendPacket.setSocketAddress(addr);

            try {
                myMulticastSendingSocket.send(sendPacket);
                mySwiftStatistics.updateMulticastSourceStats(
                    addr, 1, sendPacket.getLength());
            }
            catch (IOException e) {
                throw new RuntimeException(
                    "Failed to send a multicast packet over address " + addr,
                    e);
            }
        }
    }

    /**
     * The header for the multicast packets that are sent in this system.
     */
    protected static class MulticastHeader
    {
        /**
         * Random Integer used in computing the multicast header
         * version to be used.
         */
        private static final int RANDOM_MC_VERSION_NUM = 25047412;

        /**
         * The regular messages sent over a multicast sending socket.
         */
        public static final byte REGULAR_MESSAGE_TYPE = 'r';

        /**
         * The message used to 'prime' a multicast sending socket before
         * the fixed-time buffering period begins.
         */
        public static final byte PRIMER_MESSAGE_TYPE = 'p';

        /**
         * Set of all valid multicast header versions.
         *
         * <p>These header versions are obtained by xor'ing the
         * {@link #RANDOM_MC_VERSION_NUM} with each of our configured
         * CentralResolvers. We consider messages received with any one
         * of these header versions as valid for further processing.</p>
         */
        private static final IntSet VALID_MC_HEADER_VERSIONS =
            getValidMulticastHeaders();

        /**
         * Multicast header version in use.
         *
         * <p>This value depends on the InetSocketAddress of our CentralResolver
         * so that we ignore all messages coming from different applications
         * belonging to different resolver systems.</p>
         */
        private static int ourCurrentMulticastHeaderVersion;

        /**
         * Returns the set of valid multicast header versions.
         */
        private static IntSet getValidMulticastHeaders()
        {
            IntSet headers = new IntHashSet();

            String centralResolverServiceName =
                SwiftProperties.getCentralResolverServiceName();

            if (centralResolverServiceName != null) {
                headers.add(RANDOM_MC_VERSION_NUM ^
                            centralResolverServiceName.hashCode());
            }
            else {
                for (InetSocketAddress addr :
                     SwiftProperties.getCentralResolverAddresses())
                {
                    headers.add(RANDOM_MC_VERSION_NUM ^ addr.hashCode());
                }
            }

            return headers;
        }

        /**
         * Changes the current multicast header version to the xor of
         * {@link #RANDOM_MC_VERSION_NUM} and the given integer code.
         */
        public static void updateMulticastHeaderVersion(int code)
        {
            ourCurrentMulticastHeaderVersion = RANDOM_MC_VERSION_NUM ^ code;
        }

        public static int getSerializedLength()
        {
            // header version - int
            // message type - byte
            return 4 + 1;
        }

        /**
         * Writes the header into the buffer at its current position.
         * @param buf The buffer.
         * @param msgType Should be either REGULAR_MESSAGE_TYPE or
         *                PRIMER_MESSAGE_TYPE.
         */
        public static void write(ByteBuffer buf, byte msgType)
        {
            buf.putInt(ourCurrentMulticastHeaderVersion);
            buf.put(msgType);
        }

        /**
         * Reads and returns the message type. Leaves the buffer's position
         * so that it points to the data.
         *
         * @param buf The buffer to read the message type from.
         * @return Either REGULAR_MESSAGE_TYPE or PRIMER_MESSAGE_TYPE.
         * @throws MalformedMessageException if the message received is
         *                                   malformed.
         */
        public static byte readMessageType(ByteBuffer buf)
            throws MalformedMessageException
        {
            byte msgType = buf.get();

            if ((msgType != REGULAR_MESSAGE_TYPE)
                && (msgType != PRIMER_MESSAGE_TYPE))
            {
                throw new MalformedMessageException("Unknown multicast message"
                                                    + " type: " + msgType);
            }

            return msgType;
        }

        /**
         * Reads the multicast header from the received message and checks if
         * it is valid.
         *
         * <p>Note that a message with invalid header may mean that it is
         * either not a SWIFT multicast message or could be coming from a
         * different SWIFT resolver system.</p>
         *
         * @param buf The buffer to read from. Its position should be set
         *            to the start of the header.
         * @return true if the received packet has valid multicast header,
         *         false otherwise.
         */
        public static boolean isHeaderValid(ByteBuffer buf)
        {
            final int headerVersion = buf.getInt();

            //
            // When we are failing over from one CentralResolver to
            // another, we may receive packets with different headers
            // corresponding to different central resolver addresses.
            //
            return (headerVersion == ourCurrentMulticastHeaderVersion)
                || VALID_MC_HEADER_VERSIONS.contains(headerVersion);
        }
    }
}
