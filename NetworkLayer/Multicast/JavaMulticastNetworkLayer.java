

package johnwick771981.smart.swift;

import johnwick771981.common.jmx.DPlatformMBeanServer;
import johnwick771981.common.primitive.GenericToIntHashMap;
import johnwick771981.common.primitive.GenericToLongHashMap;
import johnwick771981.common.primitive.GenericToLongMap;
import johnwick771981.common.util.LogFactory;
import johnwick771981.common.util.ProcessorSetAllocator;

import johnwick771981.smart.swift.stats.SwiftStatistics;

import java.io.IOException;
import java.io.Serializable;

import java.net.DatagramPacket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.MulticastSocket;
import java.net.SocketTimeoutException;

import java.nio.ByteBuffer;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

import javax.management.NotCompliantMBeanException;
import javax.management.StandardMBean;

public class JavaMulticastNetworkLayer extends MulticastNetworkLayer
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(JavaMulticastNetworkLayer.class);

    /**
     * Used to give each thread a unique name.
     */
    private static final AtomicInteger ourThreadCounter = new AtomicInteger(0);

    /**
     * Map from port to corresponding MulticastReceiveThread.
     */
    private final Map<PortId, MulticastReceiveThread>
        myMulticastReceiveThreadMap = new HashMap<>();

    /**
     * Map from multicast address to the number of channels
     * interested in listening to that address.
     */
    private final GenericToIntHashMap<InetSocketAddress>
        myReceivingAddressToReferenceCount = new GenericToIntHashMap<>();

    /**
     * SwiftStatistics instance to collect Swift related stats.
     */
    private final SwiftStatistics mySwiftStatistics;

    /**
     * Map from ChannelId to the multicast address to which we want to join
     * for receiving messages corresponding to that channel.
     */
    private final ConcurrentMap<ChannelId, InetSocketAddress>
        myChannelIdToMcastAddressMap = new ConcurrentHashMap<>();

    /**
     * Map from ChannelId to the count of noTopic messages received on
     * that channel.
     */
    private final GenericToLongHashMap<ChannelId>
        myChannelIdToNoTopicMessageCountMap = new GenericToLongHashMap<>();

    /**
     * Constructor.
     */
    public JavaMulticastNetworkLayer(EventDispatcher dispatcher,
                                     ClientId clientId)
    {
        super(dispatcher, clientId);

        mySwiftStatistics = SwiftStatistics.getInstance(clientId);
        registerMBeans();
    }

    /**
     * Stops sending and receiving from all addresses.
     */
    @Override
    public void stop()
    {
        for (MulticastReceiveThread recvThread :
            myMulticastReceiveThreadMap.values())
        {
            recvThread.stopReceiver();
        }

        myMulticastReceiveThreadMap.clear();
        myReceivingAddressToReferenceCount.clear();

        super.stop();
    }

    /**
     * Start receiving messages with specified channelId on the specified
     * multicast address.
     *
     * @param channelId The specified channelId.
     * @param addr The multicast address on which we want to receive message.
     */
    @Override
    public void startReceiving(ChannelId channelId, InetSocketAddress addr)
    {
        InetSocketAddress existingMulticastAddress =
            myChannelIdToMcastAddressMap.putIfAbsent(channelId, addr);

        if ((existingMulticastAddress != null)
            && !addr.equals(existingMulticastAddress))
        {
            throw new RuntimeException(
                "Attempt to listen to same channel with ID " + channelId
                + " over different multicast addresses, "
                + existingMulticastAddress + " and "  + addr);
        }

        int refCount = myReceivingAddressToReferenceCount.get(addr, 0);

        if (refCount == 0) {
            // This means we were not listening to this address before.
            PortId portId = new PortId(addr.getPort());

            MulticastReceiveThread recvThread =
                myMulticastReceiveThreadMap.get(portId);

            mySwiftStatistics.includeMulticastReceiver(addr);

            // if a thread doesn't exist for this port, start one
            if (recvThread == null) {
                recvThread = new MulticastReceiveThread(portId);
                recvThread.start();

                myMulticastReceiveThreadMap.put(portId, recvThread);
            }

            // The receive thread is open on the port, but it needs to join
            // the group specified by the InetAddress.
            recvThread.joinInetAddress(addr.getAddress());
        }

        myReceivingAddressToReferenceCount.put(addr, ++refCount);
    }

    /**
     * Stops receiving messages from specified multicast address.
     *
     * @param channelId The ChannelId over which we want to stop receiving
     *                  messages.
     * @param addr The multicast address on which we wish to stop receiving.
     */
    @Override
    public void stopReceiving(ChannelId channelId, InetSocketAddress addr)
    {
        myChannelIdToMcastAddressMap.remove(channelId);
        int refCount = myReceivingAddressToReferenceCount.get(addr, 0);

        //
        // If the reference count is already 1, then we should leave this
        // multicast group since we don't have any more channels interested
        // in listening to that address.
        //
        if (refCount == 1) {

            PortId portId = new PortId(addr.getPort());

            MulticastReceiveThread recvThread =
                myMulticastReceiveThreadMap.get(portId);

            mySwiftStatistics.removeMulticastReceiver(addr);

            if (recvThread != null) {
                recvThread.leaveInetAddress(addr.getAddress());
            }

            myReceivingAddressToReferenceCount.remove(addr);
        }
        else if (refCount > 1) {
            myReceivingAddressToReferenceCount.put(addr, --refCount);
        }
    }

    /**
     * Registers the required MBeans with the MBeanServer.
     */
    private void registerMBeans()
    {
        try {
            DPlatformMBeanServer.registerMBean(
                new NoTopicMessageStatsDMBeanImpl());
        }
        catch (NotCompliantMBeanException e) {
            throw new RuntimeException(
                "NoTopicMessageStatsDMBean is not JMX compliant.", e);
        }
    }

    /**
     * Increments the counter for number of noTopic messages received
     * for the given ChannelId.
     *
     * @param channelId The ChannelId for which a noTopic message
     *                  has been received.
     */
    private void incrementNoTopicMessagesRcvdCount(ChannelId channelId)
    {
        mySwiftStatistics.incrementTotalMcastNoTopicMsgsReceived();

        synchronized (myChannelIdToNoTopicMessageCountMap) {
            long noTopicMessageCount =
                myChannelIdToNoTopicMessageCountMap.get(channelId, 0);

            myChannelIdToNoTopicMessageCountMap.put(
                channelId,
                noTopicMessageCount + 1
            );
        }
    }

    /**
     * This thread sits in an infinite loop listening for incoming messages
     * on its designated Multicast address.  One of these receive threads
     * can listen to any number of multicast groups as long as they
     * share the same port.
     */
    private final class MulticastReceiveThread extends Thread
    {
        /**
         * The port that incoming messages come in on.
         */
        private final PortId myPortId;

        /**
         * Socket for receiving.
         */
        private final MulticastSocket mySocket;

        /**
         * Packet for receiving.
         */
        private final DatagramPacket myPacket =
            new DatagramPacket(new byte[MC_PACKET_RECV_BUFFER_SIZE],
                               MC_PACKET_RECV_BUFFER_SIZE);

        /**
         * ByteBuffer view on {@link #myPacket}.
         */
        private final ByteBuffer myByteBuffer = ByteBuffer.wrap(
            myPacket.getData(),
            myPacket.getOffset(),
            myPacket.getLength()
        );

        /**
         * Count of multicast groups joined by this receiving thread.
         */
        private int myTotalMcastGroupsJoined;

        /**
         * Flag for whether this receive thread should be active.
         */
        private boolean myIsEnabled = false;

        /**
         * Constructor.
         *
         * @param portId The multicast port to listen on.  A single
         *               receive thread can listen to multiple multicast
         *               addresses as long as they share the same port.
         */
        private MulticastReceiveThread(PortId portId)
        {
            super("Swift-MulticastReceiveThread-" +
                  ourThreadCounter.getAndIncrement() +
                  "-" + portId);

            myPortId = portId;

            try {
                mySocket = new MulticastSocket(portId.getPort());
                mySocket.setInterface(
                    SwiftProperties.getNetworkInterfaceAddress());

                mySocket.setReceiveBufferSize(
                    SwiftProperties.getJavaMcastSocketReceiveBufferSize());
                mySocket.setSoTimeout(MC_SOCKET_RECV_TIMEOUT_MS);
            }
            catch (IOException e) {
                throw new RuntimeException(
                    "could not create multicast receiver", e);
            }
        }

        public void joinInetAddress(InetAddress addr)
        {
            try {
                mySocket.joinGroup(addr);
                myTotalMcastGroupsJoined++;
            }
            catch (IOException e) {
                throw new RuntimeException("could not join MC group "
                    + addr + ":" + myPortId.getPort(), e);
            }
        }

        /**
         * Leave the specified multicast group address.
         *
         * @param addr Address of the multicast group which we want
         *             to leave.
         */
        public void leaveInetAddress(InetAddress addr)
        {
            try {
                mySocket.leaveGroup(addr);
            }
            catch (IOException e) {
                throw new RuntimeException("could not leave MC group "
                    + addr + ":" + myPortId.getPort(), e);
            }

            myTotalMcastGroupsJoined--;

            if (myTotalMcastGroupsJoined == 0) {
                // If we are no longer listening to this port,
                // we can close this thread.
                myIsEnabled = false;

                myMulticastReceiveThreadMap.remove(myPortId);
            }
        }

        /**
         * main receive loop
         */
        @Override
        public void run()
        {
            // Get this thread to configure itself according to how the
            // ProcessorSetAllocator thinks it should be set up. This may
            // bind the thread to a core of the CPU if that's what we have
            // been told to do.
            ProcessorSetAllocator.configureCurrentThread(getName());

            myIsEnabled = true;

            while (true) {

                // check the flag for whether the receive
                // thread should terminate
                if (!myIsEnabled) {
                    break; // stop the receive loop
                }

                try {
                    mySocket.receive(myPacket);
                }
                catch (SocketTimeoutException e) {

                    // if the timeout occurs, jump back to the top of
                    // the receive loop to poll the exit condition
                    continue;
                }
                catch (IOException e) {
                    throw new RuntimeException("MC recv socket failure", e);
                }

                try {
                    if (!parseByteBuffer()) {
                        continue;
                    }
                }
                catch (MalformedMessageException e) {
                    LOG.warning("Ignoring malformed multicast packet "
                        + " received from "
                        + myPacket.getAddress().getHostAddress() + ":"
                        + myPacket.getPort() + ": " + e.getMessage());

                    // We currently ignore any malformed multicast packets
                    // received over our multicast socket. Note that since
                    // Swift does a wildcard binding on the receiving socket,
                    // we occasionally receive some malformed packets
                    // unexpectedly from DNS server.
                    //
                    continue;
                }
            }   // end of receive loop

            mySocket.close();
        }

        /**
         * Parse the content of the buffer.
         *
         * <p>Should only be called from {@link #run()}.
         *
         * @return true if we parsed the message, or false if
         *         we believe the message to be invalid in such a way
         *         that we should throw it away and continue with the
         *         next message.
         */
        private boolean parseByteBuffer()
            throws MalformedMessageException
        {
            int offset = myPacket.getOffset();
            int length = myPacket.getLength();
            int limit = offset + length;

            // ignore messages that overflow the receive buffer,
            // note that the use of >= is intentional because a received
            // message at the buffer size cannot be distinguished from
            // an overflow case, so it is considered an overflow case
            if (length >= MC_PACKET_RECV_BUFFER_SIZE) {
                if (LOG.isLoggable(Level.WARNING)) {
                    LOG.warning("recv buffer might have overflowed, "
                        + "total message size: " + length
                        + ", recv buffer size: "
                        + MC_PACKET_RECV_BUFFER_SIZE
                        + ", dropping message");
                }

                return false;
            }

            // Set the view to point to the newly-received data.
            myByteBuffer.clear();
            myByteBuffer.limit(limit);
            myByteBuffer.position(offset);

            if (!MulticastHeader.isHeaderValid(myByteBuffer)) {
                mySwiftStatistics.incrementTotalInvalidHeaderMsgsReceived();
                return false;
            }

            // Receive regular messages and ignore primer messages.
            byte msgType = MulticastHeader.readMessageType(myByteBuffer);

            if (msgType == MulticastHeader.REGULAR_MESSAGE_TYPE) {

                ChannelId channelId = ChannelId.read(myByteBuffer);
                InetSocketAddress mcastAddr =
                    myChannelIdToMcastAddressMap.get(channelId);

                if (mcastAddr == null) {
                    // If there is no mcast address assigned
                    // to this ChannelId, then this message
                    // is a noTopic message.
                    incrementNoTopicMessagesRcvdCount(channelId);
                }
                else {
                    if (!receive(myByteBuffer, channelId)) {
                        // If the message is not successfully received,
                        // it means that it is a noTopic message.
                        incrementNoTopicMessagesRcvdCount(channelId);
                    }

                    mySwiftStatistics.updateMulticastReceiverStats(
                        mcastAddr,
                        myPacket.getLength()
                    );
                }
            }
            else {
                // primer messages should have no data payload
                if (myByteBuffer.remaining() != 0) {
                    LOG.warning("Received malformed primer message"
                        + " from source "
                        + myPacket.getAddress().getHostAddress()
                        + ":" + myPacket.getPort() + ", "
                        + "has " + myByteBuffer.remaining()
                        + " unexpected bytes.");
                }
            }

            return true;
        }

        private void stopReceiver()
        {
            // signal that the thread should stop
            myIsEnabled = false;
        }
    }

    /**
     * Simple wrapper class for a multicast port. Useful since we use
     * these in a hash.
     */
    private static class PortId
    {
        /**
         * The port.
         */
        private final int myPort;

        /**
         * Constructor.
         *
         * @param port The port.
         */
        public PortId(int port)
        {
            myPort = port;
        }

        public int getPort()
        {
            return myPort;
        }

        /**
         * Simple equals.
         * @param rhs The right hand side.
         * @return True if this object has the same port value as rhs.
         */
        @Override
        public boolean equals(Object rhs)
        {
            if (rhs instanceof PortId) {
                return myPort == ((PortId)rhs).myPort;
            }
            else {
                return false;
            }
        }

        /**
         * @return Hash code for this object is the port value.
         */
        @Override
        public int hashCode()
        {
            return myPort;
        }

        /**
         * Returns PortId as a String.
         */
        @Override
        public String toString()
        {
            return "port-" + myPort;
        }
    }

    /**
     * Helper class to maintain noTopic message counts for a given ChannelId.
     */
    public static class NoTopicMessageCount implements Serializable
    {
        private static final long serialVersionUID = 1L;

        /**
         * A list that specifies the column names in the table of noTopic
         * message statistics.
         */
        public static final List<String> COLUMNS =
            Collections.unmodifiableList(
                Arrays.asList("ChannelId", "NoTopicMessageCount"));

        /**
         * ChannelId for which noTopic message count is to be exposed.
         */
        private final String myChannelId;

        /**
         * The total number of noTopic messages received for a given
         * ChannelId.
         */
        private final long myNoTopicMessageCount;

        /**
         * Constructor.
         *
         * @param channelId The ChannelId for which noTopic message count
         *                  is to be exposed.
         * @param noTopicMsgCount The total number of noTopic messages
         *                        received for the given ChannelId.
         */
        public NoTopicMessageCount(ChannelId channelId, long noTopicMsgCount)
        {
            myChannelId = channelId.toString();
            myNoTopicMessageCount = noTopicMsgCount;
        }

        /**
         * Returns the ChannelId for which noTopic message count is
         * to be exposed.
         */
        public String getChannelId()
        {
            return myChannelId;
        }

        /**
         * Returns the total number of noTopic messages received
         * for the given ChannelId.
         */
        public long getNoTopicMessageCount()
        {
            return myNoTopicMessageCount;
        }
    }

    /**
     * DMBean interface to expose noTopic message statistics
     * information via JMX.
     */
    public interface NoTopicMessageStatsDMBean
    {
        /**
         * Gets the table of noTopic message statistics.
         */
        Set<NoTopicMessageCount> getNoTopicMessageStatsTable();

        /**
         * Gets the list of column names in the table of noTopic
         * message statistics.
         */
        List<String> getNoTopicMessageStatsTableColumnNames();
    }

    /**
     * DMBean implementation to expose noTopic message statistics
     * information via JMX.
     */
    public class NoTopicMessageStatsDMBeanImpl extends StandardMBean
        implements NoTopicMessageStatsDMBean
    {
        /**
         * Constructor.
         */
        public NoTopicMessageStatsDMBeanImpl() throws NotCompliantMBeanException
        {
            super(NoTopicMessageStatsDMBean.class);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public Set<NoTopicMessageCount> getNoTopicMessageStatsTable()
        {
            Set<NoTopicMessageCount> table = new HashSet<>();

            synchronized (myChannelIdToNoTopicMessageCountMap) {
                GenericToLongMap.Iterator<ChannelId> itr =
                    myChannelIdToNoTopicMessageCountMap.iterator();

                while (itr.hasNext()) {
                    itr.next();
                    table.add(new NoTopicMessageCount(
                        itr.currentKey(),
                        itr.currentValue())
                    );
                }
            }
            return table;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public List<String> getNoTopicMessageStatsTableColumnNames()
        {
            return NoTopicMessageCount.COLUMNS;
        }
    }
}
