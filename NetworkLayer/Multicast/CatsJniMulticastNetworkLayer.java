
package johnwick771981.smart.swift;

import johnwick771981.common.jmx.DPlatformMBeanServer;
import johnwick771981.common.net.EventCompletionPort;
import johnwick771981.common.net.Ip4Address;
import johnwick771981.common.net.SystemSocket;
import johnwick771981.common.net.constants.AddressFamily;
import johnwick771981.common.net.constants.PollOperation;
import johnwick771981.common.net.constants.SocketType;
import johnwick771981.common.primitive.GenericToIntHashMap;
import johnwick771981.common.primitive.concurrent.ConcurrentHashSet;
import johnwick771981.common.primitive.concurrent.GenericToLongConcurrentHashMap;
import johnwick771981.common.util.ApplicationDeath;
import johnwick771981.common.util.LogFactory;
import johnwick771981.common.util.ProcessInfo;
import johnwick771981.common.util.ProcessorSetAllocator;

import johnwick771981.smart.swift.stats.SwiftStatistics;

import johnwick771981.sonar.transponder.AbstractResourceMBean;
import johnwick771981.sonar.transponder.Metric;
import johnwick771981.sonar.transponder.Monitor;
import johnwick771981.sonar.transponder.Resource;
import johnwick771981.sonar.transponder.Resource.State;
import johnwick771981.sonar.transponder.ResourceMBean;
import johnwick771981.sonar.transponder.SonarMBeanInfo;
import johnwick771981.sonar.transponder.TransponderProperties;

import java.io.IOException;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketException;

import java.nio.ByteBuffer;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TimerTask;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

import javax.management.NotCompliantMBeanException;

/**
 * This class provides implementation of MulticastNetworkLayer
 * using the SystemSocket and EventCompletionPort classes from the
 * catsjni library.
 *
 * <p>CATS JNI library allows for single-thread operation
 * regardless of the number of subscribed multicast addresses and
 * ports and also creates lesser garbage.</p>
 *
 * <p>Note that this class currently uses cats jni library only
 * for multicast receive. This will likely use cats jni sockets
 * in future for multicast sends as well.</p>
 */
public class CatsJniMulticastNetworkLayer
    extends MulticastNetworkLayer
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(CatsJniMulticastNetworkLayer.class);

    /**
     * Address of the network interface to be used.
     */
    private static final Ip4Address TICK_INTERFACE =
        new Ip4Address(SwiftProperties.getNetworkInterfaceAddress());

    /**
     * Multicast keep-alive timeout value in nano seconds.
     */
    private final long KEEP_ALIVE_TIMEOUT_NANOS =
        SwiftProperties.getMulticastKeepAliveTimeoutMs() * 1000L * 1000L;

    /**
     * Used to give each thread a unique name.
     */
    private static final AtomicInteger ourThreadCounter = new AtomicInteger(0);

    /**
     * Thread dedicated to receive data on the required multicast
     * addresses using the SystemSocket and EventCompletion framework.
     */
    private MulticastReceiveThread myMulticastReceiveThread;

    /**
     * Map from multicast address to the number of channels
     * interested in listening to that address.
     */
    private final GenericToIntHashMap<InetSocketAddress>
        myReceivingAddressToReferenceCount = new GenericToIntHashMap<>();

    /**
     * Map from subscribed multicast address to the last time when a primer
     * message was received on that address.
     *
     * <p>This map helps to check if the keep-alive/primer messages on a
     * multicast session have timed out. We do this to catch any silent
     * multicast communication issues in network.
     */
    private final GenericToLongConcurrentHashMap<InetAddress>
        myReceivingAddressToLastHbTime = new GenericToLongConcurrentHashMap<>();

    /**
     * SwiftStatistics instance to collect swift stats.
     */
    private final SwiftStatistics mySwiftStatistics;

    /**
     * Map from ChannelId to the multicast address we want to
     * join for receiving messages corresponding to that channel.
     */
    private final ConcurrentMap<ChannelId, InetSocketAddress>
        myChannelIdToMcastAddressMap = new ConcurrentHashMap<>();

    /**
     * Set of receiver multicast addresses whose keep-alive messages
     * have timed out even though there are publishers on those sessions.
     */
    private final Set<InetAddress> mySubscribedInactiveAddresses =
        new ConcurrentHashSet<>();

    /**
     * A TimerTask for checking multicast keep-alive timeouts periodically
     * for all the receiver multicast addresses.
     */
    private TimerTask myKeepAliveTimeoutCheckerTask;

    /**
     * Constructor.
     */
    public CatsJniMulticastNetworkLayer(EventDispatcher dispatcher,
                                        ClientId clientId)
    {
        super(dispatcher, clientId);

        long timeoutMs = SwiftProperties.getMulticastKeepAliveTimeoutMs();

        // If we are configured to check for multicast keep-alive timeouts,
        // schedule a task for the same.
        if (timeoutMs > 0) {
            myKeepAliveTimeoutCheckerTask = dispatcher.scheduleRunnable(
                this::checkMulticastKeepAliveTimeouts,
                timeoutMs,
                true   /* repeating */
            );

            try {
                DPlatformMBeanServer.registerMBean(
                    new MulticastKeepAliveTimeout());
            }
            catch (NotCompliantMBeanException e) {
                throw new ApplicationDeath("MBean is not JMX compliant", e);
            }
        }

        mySwiftStatistics = SwiftStatistics.getInstance(clientId);
    }

    /**
     * Check and update the receiver multicast addresses on which the
     * keep-alive messages have timed out.
     */
    private void checkMulticastKeepAliveTimeouts()
    {
        long currentTime = System.nanoTime();
        mySubscribedInactiveAddresses.clear();

        for (InetSocketAddress addr : myReceivingAddressToReferenceCount.keys()) {
            long lastHbTime =
                myReceivingAddressToLastHbTime.get(addr.getAddress(), 0);

            if (currentTime - lastHbTime > KEEP_ALIVE_TIMEOUT_NANOS) {
                mySubscribedInactiveAddresses.add(addr.getAddress());
            }
        }

        if (!mySubscribedInactiveAddresses.isEmpty()) {
            LOG.warning(
                "Detected heartbeat timeout over multicast addresses: "
                + getSubscribedInactiveAddrString()
                + "; This could indicate some issue with multicast"
                + " communication at the network level.");
        }
    }

    /**
     * Returns the subscribed inactive multicast addresses as a string
     * representation.
     */
    private String getSubscribedInactiveAddrString()
    {
        if (mySubscribedInactiveAddresses.isEmpty()) {
            return "[]";
        }

        StringBuilder sb = new StringBuilder();
        sb.append('[');

        for(InetAddress addr : mySubscribedInactiveAddresses) {
            // We do getHostAddress() to avoid putting '/' before the address.
            sb.append(addr.getHostAddress()).append(", ");
        }
        sb.append(']');

        return sb.toString();
    }

    /**
     * Stops sending and receiving from all addresses.
     */
    @Override
    public void stop()
    {
        if (myMulticastReceiveThread != null) {
            myMulticastReceiveThread.stopReceiveThread();
        }

        // Cancel the keep-alive timeout checker task.
        if (myKeepAliveTimeoutCheckerTask != null) {
            myKeepAliveTimeoutCheckerTask.cancel();
        }

        super.stop();
    }

    /**
     * Starts receiving messages with specified channelId on the
     * given multicast address.
     *
     * @param channelId The channelId for which we want to receive
     *                  multicast traffic.
     * @param addr The multicast address on which we want to receive
     *             message.
     */
    @Override
    public void startReceiving(ChannelId channelId, InetSocketAddress addr)
    {
        // If we do not have a MulticastReceiveThread, create one.
        if (myMulticastReceiveThread == null) {

            if (SwiftProperties.isUseCatsJniBurningThread()) {
                myMulticastReceiveThread
                    = new CatsJniBurningMulticastReceiveThread();
            }
            else {
                myMulticastReceiveThread = new CatsJniMulticastReceiveThread();
            }

            myMulticastReceiveThread.start();
        }

        InetSocketAddress existingMulticastAddress =
            myChannelIdToMcastAddressMap.putIfAbsent(channelId, addr);

        if (existingMulticastAddress != null
            && !addr.equals(existingMulticastAddress))
        {
            throw new ApplicationDeath(
                "Attempt to listen to same channel with ID " +
                channelId + " over different multicast addresses, " +
                existingMulticastAddress + " and "  + addr
            );
        }

        int refCount = myReceivingAddressToReferenceCount.get(addr, 0);

        if (refCount == 0) {
            mySwiftStatistics.includeMulticastReceiver(addr);
            myMulticastReceiveThread.startReceiving(addr);

            // Mark the receipt of heartbeat so that we check for
            // heartbeat timeouts for this address from now on.
            myReceivingAddressToLastHbTime.put(addr.getAddress(),
                                               System.nanoTime());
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
        // If the reference count is 1, then we should leave this
        // multicast group since we don't have any more channels
        // interested in listening to that address.
        //
        if (refCount == 1) {

            mySwiftStatistics.removeMulticastReceiver(addr);

            if (myMulticastReceiveThread != null) {
                myMulticastReceiveThread.stopReceiving(addr);
            }

            myReceivingAddressToReferenceCount.remove(addr);
            myReceivingAddressToLastHbTime.remove(addr.getAddress());
        }
        else if (refCount > 1) {
            myReceivingAddressToReferenceCount.put(addr, --refCount);
        }
    }

    /**
     * Increments the counter for number of noTopic messages received
     * over the given multicast address.
     *
     * @param mcastAddr Multicast address over which a noTopic message
     *                  has been received.
     */
    private void incrementNoTopicMessagesRcvdCount(InetSocketAddress mcastAddr)
    {
        mySwiftStatistics.incrementNoTopicMessagesReceived(
            mcastAddr, false);
    }

    /**
     * Simple wrapper class holding information associated
     * with a single {@link johnwick771981.common.net.SystemSocket}.
     */
    private static final class SystemSocketInfo
    {
        /**
         * The socket which this SystemSocketInfo belongs to.
         */
        private final SystemSocket mySocket;

        /**
         * The destination multicast address for which we want to
         * receive messages.
         */
        private final InetSocketAddress mySocketAddress;

        /**
         * Constructor.
         *
         * @param socket         The associated socket.
         * @param socketAddress  The address read by the socket.
         */
        public SystemSocketInfo(SystemSocket socket,
                                InetSocketAddress socketAddress)
        {
            mySocket = socket;
            mySocketAddress = socketAddress;
        }

        public SystemSocket getSystemSocket()
        {
            return mySocket;
        }

        public InetSocketAddress getSocketAddress()
        {
            return mySocketAddress;
        }
    }

    /**
     * Abstract class for multicast receive threads. Sub-classes may
     * implement their own mechanism for polling data from the socket
     * either using EventCompletionPort or continuously polling
     * the socket.
     */
    private abstract class MulticastReceiveThread extends Thread
    {
        /**
         * Our monitor instance.
         */
        protected final Monitor myMonitor;

        /**
         * Map from the destination address to the socket which receives
         * associated data.
         */
        protected final Map<InetSocketAddress, SystemSocket> myAddressToSocketMap =
            new ConcurrentHashMap<>();

        /**
         * Set of sockets that need to be registered with the receiving thread
         * so that we start receiving multicast messages.
         *
         * <p>We use this set to ensure that we always register sockets
         * from the same thread that polls the sockets.
         */
        protected final Set<SystemSocketInfo> mySocketsPendingRegistration =
            new HashSet<>();

        /**
         * Set of sockets which need to be closed and unregistered with
         * the receiving thread.
         *
         * <p>We use this set to ensure that we always close and unregister
         * the sockets from the same thread that polls the sockets.
         */
        protected final Set<SystemSocket> mySocketsPendingClose =
            new HashSet<>();

        /**
         * Direct ByteBuffer for holding data read from the socket.
         */
        private final ByteBuffer myByteBuffer =
            ByteBuffer.allocateDirect(MC_PACKET_RECV_BUFFER_SIZE);

        /**
         * Flag to indicate whether this receive thread should be active.
         */
        private volatile boolean myIsReceivingEnabled = false;

        /**
         * Flag to indicate if there are any pending socket registration
         * or close operations.
         */
        private volatile boolean myHasPendingSocketOperations = false;

        /**
         * Constructor.
         */
        protected MulticastReceiveThread(String threadName)
        {
            super(threadName);
            myMonitor = new Monitor(threadName);
        }

        /**
         * Starts receiving messages over the specified multicast
         * socket address.
         *
         * @param socketAddress The multicast address on which we want to
         *                      start receiving.
         */
        private final void startReceiving(InetSocketAddress socketAddress)
        {
            try {
                SystemSocket socket = new SystemSocket(
                    AddressFamily.AF_INET,
                    SocketType.SOCK_DGRAM,
                    0);

                if (SwiftProperties.isCloseFdsOnSubProcessExec()) {
                    socket.setCloseFdOnSubProcessExec(true);
                }

                // Set the required socket options.
                socket.configureBlocking(false);
                socket.setReuseAddress(true);

                int desiredBufferSize =
                    SwiftProperties.getCatsJniMcastSocketReceiveBufferSize();
                socket.setReceiveBufferSize(desiredBufferSize);

                int actualBufferSize = socket.getReceiveBufferSize();
                if (actualBufferSize < desiredBufferSize) {
                    myMonitor.flagProblem(
                        Resource.State.WARNING,
                        "Unable to allocate a multicast receiver buffer of " +
                        desiredBufferSize + " bytes; " +
                        "got " + actualBufferSize + " instead. " +
                        "Increase the UDP buffer size on this machine " +
                        "(net.core.rmem_max)."
                    );
                }
                else if (actualBufferSize > desiredBufferSize) {
                    LOG.info("Asked for a multicast receiver buffer of " +
                             desiredBufferSize + " bytes and got " +
                             actualBufferSize + " instead.");
                }

                Ip4Address ipAddress = new Ip4Address(socketAddress);
                socket.bind(ipAddress);
                socket.joinGroup(ipAddress, TICK_INTERFACE);

                SystemSocketInfo socketInfo =
                    new SystemSocketInfo(socket, socketAddress);

                synchronized (mySocketsPendingRegistration) {
                    mySocketsPendingRegistration.add(socketInfo);
                }
                setPendingSocketOperations(true);

                myAddressToSocketMap.put(socketAddress, socket);
            }
            catch (IOException e) {
                throw new ApplicationDeath(
                    "Unable to initialize CatsJNI SystemSocket for address " +
                    socketAddress,
                    e
                );
            }
        }

        /**
         * Stops receiving messages over the specified multicast socket
         * address.
         *
         * @param socketAddress The multicast address on which we want to
         *                      stop receiving.
         */
        private final void stopReceiving(InetSocketAddress socketAddress)
        {
            try {
                Ip4Address ipAddress = new Ip4Address(socketAddress);

                SystemSocket socket = myAddressToSocketMap.remove(socketAddress);

                socket.leaveGroup(ipAddress, TICK_INTERFACE);

                synchronized (mySocketsPendingClose) {
                    mySocketsPendingClose.add(socket);
                }
                setPendingSocketOperations(true);
            }
            catch (IOException e) {
                throw new ApplicationDeath(
                    "Unable to close CatsJNI SystemSocket for address " +
                    socketAddress,
                    e
                );
            }
        }

        /**
         * Signals the MulticastReceiveThread to close the associated
         * SystemSockets and stop receiving.
         */
        private final void stopReceiveThread()
        {
            myIsReceivingEnabled = false;
        }

        /**
         * Finish pending socket registration and close operations
         * with the receiving thread.
         *
         * <p>Note that this method should only be invoked from the
         * MulticastReceiveThread to ensure that sockets operations are
         * always performed from a single thread.
         */
        protected abstract void finishPendingSocketOperations();

        /**
         * Receives a packet from catsjni SystemSocket into the internal
         * byte buffer.
         *
         * @param socketAddress The address over which a packet has arrived.
         * @param socket SystemSocket from which the packet is to be read.
         * @return true if a valid packet has been read and we want to
         *              continue processing it.
         */
        protected final boolean read(InetSocketAddress socketAddress,
                                     SystemSocket socket)
        {
            myByteBuffer.position(0);
            myByteBuffer.limit(myByteBuffer.capacity());

            int packetSize;
            try {
                packetSize = socket.receive(myByteBuffer, null, 0);
            }
            catch (SocketException s) {
                throw new ApplicationDeath(
                    "Error while reading from address " + socketAddress,
                    s
                );
            }
            catch (InterruptedException i) {
                throw new ApplicationDeath(
                    "Received unexpected interruption " +
                    "while reading from address " + socketAddress,
                    i
                );
            }

            if (packetSize == 0) {
                return false;
            }

            // Ignore messages that overflow the receive buffer.
            if (packetSize >= MC_PACKET_RECV_BUFFER_SIZE) {
                myMonitor.flagProblem(
                    Resource.State.WARNING,
                    "Receive buffer has overflowed; " +
                    "total message size: " + packetSize + ", " +
                    "recv buffer size: " + MC_PACKET_RECV_BUFFER_SIZE + ", " +
                    "dropping this message."
                );
                return false;
            }

            myByteBuffer.position(0);
            myByteBuffer.limit(packetSize);

            return true;
        }

        /**
         * Parse the content of the buffer.
         *
         * <p>Should only be called from {@link #run()}.
         *
         * @param socketAddress The multicast address over which this message
         *                      is received.
         */
        protected final void parseByteBuffer(InetSocketAddress socketAddress)
            throws MalformedMessageException
        {
            if (!MulticastHeader.isHeaderValid(myByteBuffer)) {
                mySwiftStatistics.incrementTotalInvalidHeaderMsgsReceived();
                return;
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
                    incrementNoTopicMessagesRcvdCount(socketAddress);
                }
                else {
                    if (!receive(myByteBuffer, channelId)) {
                        // If the message is not successfully received,
                        // it means that it is a noTopic message.
                        incrementNoTopicMessagesRcvdCount(socketAddress);
                        return;
                    }

                    mySwiftStatistics.updateMulticastReceiverStats(
                        mcastAddr,
                        myByteBuffer.limit()
                    );
                }
            }
            else {
                // Update stats with the primer message.
                mySwiftStatistics.updateMulticastReceiverStats(socketAddress,
                                                               myByteBuffer.limit());

                // Update the time when the primer message is received.
                myReceivingAddressToLastHbTime.put(socketAddress.getAddress(),
                                                   System.nanoTime());

                // Primer messages should have no data payload
                if (myByteBuffer.remaining() != 0) {
                    LOG.warning("Received malformed primer message"
                                + " on address " + socketAddress
                                + ", has " + myByteBuffer.remaining()
                                + " unexpected bytes.");
                }
            }
        }

        /**
         * Closes all the SystemSockets created by this thread.
         */
        protected final void closeSockets()
        {
            for (SystemSocket socket: myAddressToSocketMap.values()) {
                socket.close();
            }
        }

        /**
         * Returns true if this thread is currently enabled to receive
         * messages.
         */
        protected final boolean isReceivingEnabled()
        {
            return myIsReceivingEnabled;
        }

        /**
         * Sets the flag indicating whether this thread is enabled for
         * receiving messages.
         */
        protected final void setReceivingEnabled(boolean isReceivingEnabled)
        {
            myIsReceivingEnabled = isReceivingEnabled;
        }

        /**
         * Returns true if there are any pending socket operations
         * that need to be performed.
         */
        protected final boolean hasPendingSocketOperations()
        {
            return myHasPendingSocketOperations;
        }

        /**
         * Sets the flag indicating whether there are pending socket
         * operations.
         */
        protected final void setPendingSocketOperations(
            boolean hasPendingSocketOperations)
        {
            myHasPendingSocketOperations = hasPendingSocketOperations;
        }
    }

    /**
     * Thread that sits in an infinite loop listening for incoming
     * messages using the CATS JNI EventCompletion framework. This
     * thread creates a separate {@link SystemSocket} for each
     * multicast channel.
     */
    private final class CatsJniMulticastReceiveThread
        extends MulticastReceiveThread
    {
        /**
         * The completion port for all sockets that this thread is
         * managing.
         */
        private final EventCompletionPort myEventCompletionPort;

        /**
         * Constructor.
         */
        private CatsJniMulticastReceiveThread()
        {
            super("Swift-CatsJniMulticastReceiveThread-"
                + ourThreadCounter.getAndIncrement());

            myEventCompletionPort = new EventCompletionPort();
        }

        /**
         * Method that polls the sockets and passes the received data to
         * upper layers.
         */
        @Override
        public void run()
        {
            setReceivingEnabled(true);

            // Get this thread to configure itself according to how the
            // ProcessorSetAllocator thinks it should be set up. This may
            // bind the thread to a core of the CPU if that's what we have
            // been told to do.
            ProcessorSetAllocator.configureCurrentThread(getName());

            while (true) {
                // Check whether the receive thread should terminate
                if (!isReceivingEnabled()) {
                    break; // Stop the receive loop
                }

                // Finish any pending socket registration and unregistration
                // operations with the EventCompletionPort.
                if (hasPendingSocketOperations()) {
                    finishPendingSocketOperations();
                }

                Object event;

                try {
                    event = myEventCompletionPort.getEvent(
                        MC_SOCKET_RECV_TIMEOUT_MS,
                        TimeUnit.MILLISECONDS);
                }
                catch (InterruptedException e) {

                    // Log a warning and continue.
                    LOG.warning("Interrupted while trying to get the "
                                + "next event.");
                    continue;
                }

                if (event == null) {
                    continue;
                }

                SystemSocketInfo info = (SystemSocketInfo) event;
                if (!read(info.getSocketAddress(), info.getSystemSocket())) {
                    continue;
                }

                try {
                    parseByteBuffer(info.getSocketAddress());
                }
                catch (MalformedMessageException e) {

                    // We currently throw Exception in case we receive any
                    // malformed multicast packets over multicast.
                    // Note that since we don't do wildcard bindings when
                    // using CATS JNI sockets, we don't normally expect to
                    // receive any malformed packets (like in Sys#154275).
                    throw new ApplicationDeath(
                        "Received malformed multicast packet received over " +
                        info.getSocketAddress(),
                        e
                    );
                }
            }   // End of receive loop

            // Close all open sockets.
            myEventCompletionPort.close();
            closeSockets();
        }

        /**
         * {@inheritDoc}
         */
        @Override
        protected void finishPendingSocketOperations()
        {
            setPendingSocketOperations(false);

            synchronized (mySocketsPendingRegistration) {

                if (!mySocketsPendingRegistration.isEmpty()) {
                    for (SystemSocketInfo info : mySocketsPendingRegistration) {

                        if (LOG.isLoggable(Level.FINEST)) {
                            LOG.finest("Registering SystemSocket for address "
                                       + info.getSocketAddress()
                                       + " with EventCompletionPort.");
                        }

                        info.getSystemSocket().register(
                            myEventCompletionPort,
                            PollOperation.POLLIN,
                            info);
                    }
                    mySocketsPendingRegistration.clear();
                }
            }

            synchronized (mySocketsPendingClose) {

                if (!mySocketsPendingClose.isEmpty()) {
                    for (SystemSocket socket : mySocketsPendingClose) {
                        socket.close();
                    }
                    mySocketsPendingClose.clear();
                }
            }
        }
    }

    /**
     * Thread that sits in an infinite loop listening for incoming
     * messages by continuously polling the sockets.
     *
     * <p>Note that this thread burns the CPU by continuously polling
     * the sockets and does not use EventCompletion framework. We do
     * this to avoid interrupts and context switches due to the use of
     * EventCompletion framework. Please see Sys#317803 for more details.
     */
    private final class CatsJniBurningMulticastReceiveThread
        extends MulticastReceiveThread
    {
        /**
         * Tail of the socket list.
         */
        private SocketListNode mySocketListTail;

        /**
         * The cached iterator for repeated polling of the socket list.
         */
        private SocketListNode mySocketListNext;

        /**
         * A SocketListNode is used to create a circular list of
         * SystemSocketInfo. The CatsJni burning thread then polls
         * each socket continuously reading this list in a circular manner.
         */
        private class SocketListNode
        {
            /**
             * The next node in the list that this node
             * is pointing to.
             */
            private SocketListNode myNext;

            /**
             * The SystemSocketInfo value stored in this node.
             */
            private final SystemSocketInfo myValue;

            /**
             * Constructs a SocketListNode and stores the SystemSocketInfo.
             */
            private SocketListNode(SystemSocketInfo value)
            {
                myValue = value;
            }

            /**
             * Sets the next of this node to the specified node.
             */
            private void setNext(SocketListNode next)
            {
                myNext = next;
            }
        }

        /**
         * Adds a socket list node for the specified SystemSocketinfo
         * in the list of sockets.
         *
         * @param socketInfo The SystemSocketInfo which is to be added to
         *                   the list.
         */
        private void addSocketListNode(SystemSocketInfo socketInfo)
        {
            if (mySocketListTail == null) {
                mySocketListTail = new SocketListNode(socketInfo);

                // There is only one element in the list, so
                // point the tail and next to this element.
                mySocketListTail.setNext(mySocketListTail);
                mySocketListNext = mySocketListTail;
            }
            else {
                // Add one more node to the circular list of socket nodes.
                SocketListNode newNode = new SocketListNode(socketInfo);
                newNode.setNext(mySocketListTail.myNext);
                mySocketListTail.setNext(newNode);
                mySocketListTail = newNode;
            }
        }

        /**
         * Deletes the socket list node from our list of sockets.
         *
         * @param socket The socket which we want to delete from the list.
         */
        private void deleteSocketListNode(SystemSocket socket)
        {
            SocketListNode previousNode = mySocketListTail;
            SocketListNode currentNode = previousNode.myNext;
            SystemSocket currentSocket = currentNode.myValue.mySocket;

            // Traverse the list till we find the matching socket.
            while (currentSocket != socket) {
                previousNode = currentNode;
                currentNode = currentNode.myNext;
                currentSocket = currentNode.myValue.mySocket;
            }

            // When we get here, current pointer points to the node that is
            // to be deleted since we found the match. Check if there is a
            // single element in the list and delete if that's the case.
            if (currentNode == previousNode) {
                mySocketListTail = null;
                mySocketListNext = null;
                return;
            }

            if (currentNode == mySocketListTail) {
                // We are going to delete the tail node. So, reset the tail
                // pointer to point to previous node.
                mySocketListTail = previousNode;
            }

            if (currentNode == mySocketListNext) {
                // We should update the next pointer as well so that it
                // does not point to the node being deleted.
                mySocketListNext = mySocketListNext.myNext;
            }
            previousNode.setNext(currentNode.myNext);
            currentNode.setNext(null);
        }

        /**
         * Constructor.
         */
        private CatsJniBurningMulticastReceiveThread()
        {
            super("Swift-CatsJniBurningMulticastReceiveThread-"
                + ourThreadCounter.getAndIncrement());
        }

        /**
         * Method that continuously burns the cpu by polling the sockets
         * and passing the received data to upper layers.
         */
        @Override
        public void run()
        {
            setReceivingEnabled(true);

            // Get this thread to configure itself according to how the
            // ProcessorSetAllocator thinks it should be set up. This may
            // bind the thread to a core of the CPU if that's what we have
            // been told to do.
            ProcessorSetAllocator.configureCurrentThread(getName());

            int yieldCounter = 0;
            // Keep burning here until we get something.
            while (true) {

                // Check whether the receive thread should terminate.
                if (!isReceivingEnabled()) {
                    break; // Stop the receive loop
                }

                // Finish any pending socket close operations.
                if (hasPendingSocketOperations()) {
                    finishPendingSocketOperations();
                }

                yieldCounter++;

                if (yieldCounter ==
                    SwiftProperties.getCatsJniBurningThreadYieldThreshold())
                {
                    // if we don't yield every once in a while, we can
                    // freeze the JVM which can't garbage collect.
                    Thread.yield();
                    yieldCounter = 0;
                }

                // We are not yet ready to poll any sockets.
                if (mySocketListTail == null) {
                    continue;
                }

                SystemSocketInfo info = mySocketListNext.myValue;

                //
                // Note that we currently assume that our most busy socket
                // probably has the next packet. So we drain one socket
                // completely before moving onto the next socket. If there is
                // no more data to be read on a socket currently, then we
                // move onto the next socket in the list and start polling it.
                //
                if (!read(info.getSocketAddress(), info.getSystemSocket())) {
                   mySocketListNext = mySocketListNext.myNext;
                   continue;
                }

                try {
                    parseByteBuffer(info.getSocketAddress());
                }
                catch (MalformedMessageException e) {

                    // We currently throw Exception in case we receive any
                    // malformed multicast packets over multicast.
                    // Note that since we don't do wildcard bindings when
                    // using CATS JNI sockets, we don't normally expect to
                    // receive any malformed packets (like in Sys#154275).
                    throw new ApplicationDeath(
                        "Received malformed multicast packet received over " +
                        info.getSocketAddress(),
                        e
                    );
                }
            }   // End of receive loop
            closeSockets();
        }

        /**
         * {@inheritDoc}
         */
        @Override
        protected void finishPendingSocketOperations()
        {
            setPendingSocketOperations(false);

            synchronized (mySocketsPendingRegistration) {

                if (!mySocketsPendingRegistration.isEmpty()) {
                    for (SystemSocketInfo info : mySocketsPendingRegistration) {

                        if (LOG.isLoggable(Level.FINEST)) {
                            LOG.finest("Putting SystemSocket for address "
                                       + info.getSocketAddress()
                                       + " in the Socket list.");
                        }
                        addSocketListNode(info);
                    }
                    mySocketsPendingRegistration.clear();
                }
            }

            synchronized (mySocketsPendingClose) {

                if (!mySocketsPendingClose.isEmpty()) {
                    for (SystemSocket socket : mySocketsPendingClose) {
                        socket.close();
                        deleteSocketListNode(socket);
                    }
                    mySocketsPendingClose.clear();
                }
            }
        }
    }

    /**
     * Interface for MBean which exposes information about the multicast
     * channels over which keep-alive messages have timed out though there
     * are multicast publishers on those sessions.
     */
    public interface MulticastKeepAliveTimeoutMBean extends ResourceMBean
    {
        String getInactiveMulticastAddresses();
    }

    /**
     * Implementation of {@link MulticastKeepAliveTimeoutMBean}.
     */
    @SonarMBeanInfo(isPush = false)
    public class MulticastKeepAliveTimeout extends AbstractResourceMBean
        implements MulticastKeepAliveTimeoutMBean
    {
        /**
         * Warning message to be displayed in SONAR when keep alive timeouts
         * are detected for any multicast receiver sessions.
         */
        private final String myWarningMsg =
            "Detected multicast channels with no keep-alive messages in last "
            + SwiftProperties.getMulticastKeepAliveTimeoutMs() / 1000L
            + " secs: ";

        /**
         * Link explaining steps to get more information in
         * case of multicast ops issues. See Prop#96176.
         */
        private static final String MULTICAST_OPS_LINK =
            " See http://go/swift/ops/multicast for instructions.";
        /**
         * Constructor.
         */
        public MulticastKeepAliveTimeout() throws NotCompliantMBeanException
        {
            super((TransponderProperties.isCanUsePid() ?
                  TransponderProperties.getAppName() + "." + ProcessInfo.getPid() :
                  TransponderProperties.getAppName())
                  + Metric.SEPARATOR
                  + MulticastKeepAliveTimeout.class.getSimpleName(),
                  Resource.Type.COMMON);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public State getResourceState()
        {
            if (mySubscribedInactiveAddresses.isEmpty()) {
                return State.OK;
            }

            return State.SEVERE;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public String getResourceMessage()
        {
            if (mySubscribedInactiveAddresses.isEmpty()) {
                return "OK";
            }

            return myWarningMsg + getSubscribedInactiveAddrString() + MULTICAST_OPS_LINK;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public String getInactiveMulticastAddresses()
        {
            return getSubscribedInactiveAddrString();
        }
    }
}
