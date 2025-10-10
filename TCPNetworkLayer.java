

package johnwick771981.smart.swift;

import johnwick771981.common.jmx.DPlatformMBeanServer;
import johnwick771981.common.net.ace.AceChannelFactory;
import johnwick771981.common.net.ace.AceChannelFactory.AceChannel;
import johnwick771981.common.net.ace.AceProtocol.AceHandshakeException;
import johnwick771981.common.primitive.concurrent.ConcurrentHashSet;
import johnwick771981.common.primitive.concurrent.GenericToLongConcurrentHashMap;
import johnwick771981.common.util.ApplicationDeath;
import johnwick771981.common.util.LogFactory;
import johnwick771981.common.util.ProcessInfo;
import johnwick771981.common.util.ProcessorSetAllocator;

import johnwick771981.common.util.Timestamp;
import johnwick771981.smart.swift.stats.SwiftStatistics;

import johnwick771981.sonar.transponder.AbstractResourceMBean;
import johnwick771981.sonar.transponder.Metric;
import johnwick771981.sonar.transponder.Resource;
import johnwick771981.sonar.transponder.ResourceMBean;
import johnwick771981.sonar.transponder.SonarMBeanInfo;
import johnwick771981.sonar.transponder.TransponderProperties;
import johnwick771981.sonar.transponder.Resource.State;

import java.io.IOException;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.SocketAddress;
import java.net.SocketException;
import java.net.UnknownHostException;

import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.TimerTask;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.management.NotCompliantMBeanException;

/**
 * TCPNetworkLayer built directly on top of Java's networking
 * layer. This uses NIO based channels.
 */
public class TCPNetworkLayer extends NetworkLayer
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(TCPNetworkLayer.class);

    /**
     * Used by {@link #send(ClientId, SwiftMessage, ChannelId)}
     * to avoid creating garbage.
     */
    private static final ThreadLocal<ClientId[]> ourSingleSendArray =
        new ThreadLocal<ClientId[]>() {
            @Override
            protected ClientId[] initialValue() {
                return new ClientId[1];
            }
        };

    /**
     * Determines whether Nagle's algorithm is enabled.
     */
    private static final boolean TCP_NAGLE_ENABLED = false;

    /**
     * Determines whether Kerberos authentication is enabled;
     */
    private static final boolean IS_KERBEROS_AUTHENTICATION_ENABLED =
        SwiftProperties.isEnableKerberosAuthentication();

    /**
     * Determines whether to skip TCP acceptor verification at the startup.
     * Every SWIFT process connects to itself at the startup as a sanity
     * check for accept/connect operations.
     */
    private static final boolean SKIP_TCP_ACCEPTOR_VERIFICATION =
        SwiftProperties.isSkipTcpAcceptorVerification();

    /**
     * Number of milliseconds the Selector waits for events before
     * timing out. This helps us watch for timed out sessions.
     */
    private static final long SELECT_WAIT_MS = 1000;

    /**
     * Number of milliseconds we sleep initially while verifying acceptor
     * functionality.
     */
    private static final long INITIAL_SLEEP_TIME_MS = 50;

    /**
     * Number of milliseconds we wait for Ace handshake to finish with
     * a peer before we report the authentication issue in SONAR. Note
     * that this timeout is different and at peer level rather than
     * at individual TCP session level.
     */
    private static final long PEER_ACE_HANDSHAKE_TIMEOUT_MS =
        SwiftProperties.getPeerAceHandshakeTimeoutMs();

    /**
     * The maximum number of attempts to check if our ServerSocketChannel
     * is able to accept connections, after which we abort since it could
     * possibly be a machine issue.
     */
    private static final int MAX_ACCEPTOR_VERIFICATION_ATTEMPTS = 5;

    /**
     * List of kerberos service principal names that this application
     * is allowed to connect to. If the service principal name sent by
     * server during ACE protocol is not present in this list then the
     * TCP connection will be closed.
     */
    private static final String[] ALLOWED_SERVICE_PRINCIPAL_NAMES =
        SwiftProperties.getAllowedServicePrincipalNames();

    /**
     * The list of kerberos service principal name patterns that this
     * application is allowed to connect to. If the service principal
     * name sent by server during ACE protocol does not match any of
     * these patterns then the TCP connection will be closed.
     */
    private static final Pattern[] ALLOWED_SERVICE_PRINCIPAL_NAME_PATTERNS =
        SwiftProperties.getAllowedServicePrincipalNamePatterns();

    /**
     * The kerberos service principal name that this application will use
     * as its identity when accepting TCP connections.
     */
    private static final String SERVICE_PRINCIPAL_NAME =
        SwiftProperties.getServicePrincipalName();

    /**
     * Used to give each thread a unique name.
     */
    private static final AtomicInteger ourThreadCounter = new AtomicInteger(0);

    /**
     * The address on which we're listening for TCP connections.
     */
    private InetSocketAddress myTcpServiceAddress;

    /**
     * ClientId of this process.
     */
    private ClientId myClientId;

    /**
     * A map from peer ClientId to TCP sessions.
     */
    private final ConcurrentHashMap<ClientId, TCPSession>
        myPeerToTcpSessionMap = new ConcurrentHashMap<>();

    /**
     * A map from peer ClientId to the ConnectionReferenceCount.
     *
     * <p>This holds the count of the network channels that require the TCP
     * connection with a given peer. If the reference count for a TCP connection
     * drops to zero, we close that connection.</p>
     */
    private final ConcurrentHashMap<ClientId, ConnectionReferenceCount>
        myPeerToReferenceCountMap = new ConcurrentHashMap<>();

    /**
     * Map from peer client id to the start time when network layer started
     * connection to this peer.
     *
     * <p>This map helps to check if ACE handshake with a particular peer
     * has timed out or not. Note that this timeout is different and at
     * peer level rather than individual TCP session level.
     */
    private final GenericToLongConcurrentHashMap<ClientId>
        myPeersHandshakingToLongMap = new GenericToLongConcurrentHashMap<>();

    /**
     * Set of peer client ids for which ACE handshake is not yet complete.
     */
    private final Set<ClientId> myPeersPendingAceHandshake =
        new ConcurrentHashSet<>();

    /**
     * A TimerTask for checking ACE handshake timeouts with peers periodically.
     */
    private TimerTask myPeerAceHandshakeTimeoutCheckerTask;

    /**
     * True if the ServerSocketChannel actually works. This is a check
     * for a strange issue where sometimes TCP connections don't open
     * correctly -- the connector thinks it's connected, but the acceptor-side
     * selector never selects anything.
     *
     * <p>We have seen this on some occasions. To work around it, when we
     * open a ServerSocketChannel, we test it out by immediately opening a
     * connection to ourselves. If it doesn't work, we close the channel
     * and try again.
     */
    private final AtomicBoolean myAcceptorVerified = new AtomicBoolean(false);

    /**
     * The number of times we have tried to verify that our ServerSocketChannel
     * is able to accept connections.
     */
    private int myNumAcceptorVerificationAttempts = 0;

    /**
     * Client Ace channel factory that will be used to create client ACE
     * channels whenever we finish a connection to remote peer.
     */
    private final AceChannelFactory myClientAceChannelFactory;

    /**
     * Server Ace channel factory that will be used to create server ACE
     * channels whenever we accept a connection.
     */
    private final AceChannelFactory myServerAceChannelFactory;

    /**
     * The selector used to detect connect, accept, read, and write events.
     */
    private final Selector mySelector;

    /**
     * The ServerSocketChannel used to accept incoming connections.
     */
    private ServerSocketChannel myServerSocketChannel;

    /**
     * Set of sessions which either failed to connect or got closed abruptly.
     */
    private final Set<TCPSession> mySessionsToReconnect =
        ConcurrentHashMap.newKeySet();

    /**
     * Set of TCPSessions for which we need to initiate connection attempts.
     * This cache is used so that we initiate connections from the Selector
     * thread only.
     */
    private final Set<TCPSession> mySessionsToConnect = new HashSet<>();

    /**
     * Set of TCPSessions for which the underlying channel can be closed.
     * This cache is used so that we close underlying SocketChannels from
     * the Selector thread only.
     */
    private final Set<TCPSession> mySessionsToClose = new HashSet<>();

    /**
     * Set of sessions that are currently pending flush.
     *
     * <p>Note that we add all sessions to this set when {@link #flush(Object)}
     * is invoked on this NetworkLayer. As each TCPSession gets completely
     * flushed, it is removed from this set and we finally deliver
     * notification to upper layers after all sessions have been flushed.
     */
    private final Set<TCPSession> mySessionsPendingFlush =
        ConcurrentHashMap.newKeySet();

    /**
     * Collection of sessions for which the connection with remote peer is UP
     * but are currently pending ACE handshake.
     *
     * <p>We maintain this collection of SocketChannels so that we register
     * these with Selector for reading/writing and initiate SWIFT handshake
     * protocol only after ACE handshake is complete. This will avoid
     * unnecessary spinning of the selector thread while the ACE handshake
     * is still in progress.
     *
     * <p>We need a TCPSession to SocketChannel mapping as we do not have
     * access to SelectionKey before registering the channel for reading
     * with Selector in some cases (example when connect succeeds immediately
     * or when we accept a connection).
     */
    private final Map<TCPSession, SocketChannel> mySessionsPendingAceHandshakeToSocketChannelMap =
        new ConcurrentHashMap<>();

    /**
     * Object to be delivered to EventDispatcher after all the sessions in
     * {@link #mySessionsPendingFlush} are flushed.
     */
    private Object myFlushDoneEvent = null;

    /**
     * SwiftStatistics instance to collect Swift related stats.
     */
    private SwiftStatistics mySwiftStatistics;

    /**
     * The thread which performs selection operations over
     * NIO based TCP channels.
     */
    private SelectorThread mySelectorThread;

    /**
     * Map from the tick interface address of a host to the corresponding
     * enterprise interface address.
     *
     * <p>This map will be used to avoid resolving the enterprise address
     * of a host multiple times.
     */
    private final ConcurrentMap<InetAddress, InetAddress>
        myTickToEnterpriseAddressMap = new ConcurrentHashMap<>();

    /**
     * This class maintains the count of the network channels requiring
     * the TCP connection with a particular peer.
     */
    private static class ConnectionReferenceCount
    {
        /**
         * Counter indicating total number of channels that require a
         * TCP connection with a particular peer but don't initiate the
         * connection.
         */
        private int myNumChannelsExpectingConnection;

        /**
         * Counter indicating the number of channels that initiate a TCP
         * connection with a particular peer.
         */
        private volatile int myNumChannelsInitiatingConnection;

        /**
         * Increments the reference count for connection with a particular peer.
         *
         * @param isChannelInitiatingConnection Flag indicating whether the
         *                                      channel initiates connection
         *                                      to the remote peer or expects
         *                                      connection from the peer.
         */
        private void incrementRefCount(boolean isChannelInitiatingConnection)
        {
            if (isChannelInitiatingConnection) {
                myNumChannelsInitiatingConnection++;
            }
            else {
                myNumChannelsExpectingConnection++;
            }
        }

        /**
         * Decrements the reference count and returns the new total reference
         * count.
         *
         * @param isChannelInitiatingConnection Flag indicating whether the
         *                                      channel initiates connection
         *                                      to the remote peer or expects
         *                                      connection from the peer.
         * @return The total number of channels requiring connection after
         *         decrementing the reference count.
         */
        private int decrementAndGetTotalRefCount(
            boolean isChannelInitiatingConnection)
        {
            if (isChannelInitiatingConnection) {
                myNumChannelsInitiatingConnection--;
            }
            else {
                myNumChannelsExpectingConnection--;
            }

            return myNumChannelsInitiatingConnection
                + myNumChannelsExpectingConnection;
        }

        /**
         * Returns the number of channels initiating connection with the remote
         * peer.
         */
        private int getNumChannelsInitiatingConnection()
        {
            return myNumChannelsInitiatingConnection;
        }
    }

    /**
     * Thread which performs selection operations over the
     * NIO based TCP channels.
     */
    private class SelectorThread extends Thread
    {
        SelectorThread()
        {
            super("Swift-TCP-I/O-" + ourThreadCounter.getAndIncrement());
        }

        /**
         * We use this in {@link #sessionsFromSelector} to reduce
         * garbage.
         */
        private TCPSession[] mySessionsFromSelector = new TCPSession[0];

        /**
         * Number of elements of {@link #mySessionsFromSelector} that
         * are meaningful.
         */
        private int mySessionsFromSelectorUsed = 0;

        /**
         * This is set to true in order to stop the Selector thread.
         */
        private volatile boolean myShouldStop = false;

        @Override
        public void run()
        {
            // Get this thread to configure itself according to how the
            // ProcessorSetAllocator thinks it should be set up. This may
            // bind the thread to a core of the CPU if that's what we have
            // been told to do.
            ProcessorSetAllocator.configureCurrentThread(getName());

            // The last time we successfully checked for timeouts.
            // We don't want to check too often, since it's expensive.
            // We initialize this to a value that will cause us to
            // perform the checks on the first iteration though the loop.
            // Note that we don't use Long.MIN_VALUE, since we're going
            // to later subtract time values from this, and we don't
            // want to cause an integral overflow when that happens.
            long lastTimeCheckedTimeout =
                System.currentTimeMillis() - (2 * SELECT_WAIT_MS);

            while (!myShouldStop) {
                final int nKeys = selectAndReturnNumKeysSelected();

                try {
                    final long currentTime = System.currentTimeMillis();

                    if (nKeys > 0) {
                        processSelectedKeys(currentTime);
                    }

                    lastTimeCheckedTimeout = checkForTimeouts(
                        currentTime,
                        lastTimeCheckedTimeout
                    );

                    checkPendingSessionOperations();
                    checkSessionsPendingAceHandshake();
                }
                catch (Exception e) {
                    throw new RuntimeException(
                        "Encountered exception while doing TCP I/O",
                        e
                    );
                }
                changeWriteOpsOnSelectionKeys();
            }

            shutdown();
        }

        /**
         * Change write ops depending on the write buffer size for a socket
         * channel. If a buffer doesn't have any data, it
         * disables OP_WRITE on socket's selection key.
         */
        private void changeWriteOpsOnSelectionKeys()
        {
            for (SelectionKey selectionKey : mySelector.keys()) {
                Object attachment = selectionKey.attachment();
                if (!selectionKey.isValid()) {
                    continue;
                }
                if (attachment instanceof TCPSession) {
                    TCPSession session = (TCPSession) attachment;
                    final int oldOps = selectionKey.interestOps();
                    if (isSessionAceHandshakePending(session) ||
                        !session.hasWriteMessages())
                    {
                        if ((oldOps & SelectionKey.OP_WRITE) != 0) {
                            selectionKey.interestOps(
                                oldOps & (~SelectionKey.OP_WRITE));
                        }
                    }
                    else {
                        if ((oldOps & SelectionKey.OP_WRITE) == 0) {
                            selectionKey.interestOps(
                                oldOps | SelectionKey.OP_WRITE);
                        }
                    }
                }
            }
        }

        /**
         * Perform the selection and return the number of selected keys.
         *
         * <p>Should be called only from {@link #run()}.
         */
        private int selectAndReturnNumKeysSelected()
        {
            try {
                return mySelector.select(SELECT_WAIT_MS);
            }
            catch (IOException e) {
                throw new RuntimeException(
                    "Encountered exception during"
                        + " channel selection operations",
                    e
                );
            }
        }

        /**
         * Perform the necessary actions in response to the last selection
         * operation.
         *
         * <p>Should be called only from {@link #run()}.
         */
        private void processSelectedKeys(long currentTime)
            throws IOException
        {
            Iterator<SelectionKey> it =
                mySelector.selectedKeys().iterator();

            while (it.hasNext()) {
                SelectionKey key = it.next();
                it.remove();

                if (key.isValid() && key.isAcceptable()) {
                    acceptConnect();
                }
                if (key.isValid() && key.isConnectable()) {
                    finishConnect(key);
                }
                if (key.isValid() && key.isReadable()) {
                    read(key, currentTime);
                }
                if (key.isValid() && key.isWritable()) {
                    write(key, currentTime);
                }
            }
        }

        /**
         * Possibly check to see whether any timeouts have occurred.
         *
         * <p>Should be called only from {@link #run()}.
         *
         * @return the last time we checked for timeouts.
         */
        private long checkForTimeouts(long currentTime,
                                      long lastTimeCheckedTimeout)
        {
            // Only perform the timeout checks if
            // SELECT_WAIT_MS have elapsed since we last performed
            // them, since they're expensive.  Note that this
            // means that those checks are quantized to occur
            // only so often, even though there are values
            // in SwiftProperties that appear to allow you to use
            // timeout checks with very high precision.
            if ((currentTime - lastTimeCheckedTimeout) > SELECT_WAIT_MS) {
                // Since checkForTimeouts can potentially create new
                // connections, we can't call it while iterating over
                // the selector's key set, so we make a copy.
                sessionsFromSelector();
                for (int i = 0; i < mySessionsFromSelectorUsed; i++) {
                    TCPSession session = mySessionsFromSelector[i];
                    session.checkForTimeout(currentTime);
                }

                if (!mySessionsToReconnect.isEmpty()) {
                    for (TCPSession session : mySessionsToReconnect) {
                        session.checkForTimeout(currentTime);
                    }
                }

                return currentTime;
            }

            return lastTimeCheckedTimeout;
        }

        /**
         * Perform actions necessary to permanently close the selector.
         *
         * <p>Should be called only from {@link #run()}.
         */
        private void shutdown()
        {
            try {
                // Close the server socket first, so that we don't
                // accept new connections while we are closing the
                // existing sessions.
                myServerSocketChannel.close();

                sessionsFromSelector();
                for (int i = 0; i < mySessionsFromSelectorUsed; i++) {
                    TCPSession session = mySessionsFromSelector[i];
                    session.close();
                }
            }
            catch (IOException e) {
                throw new RuntimeException(
                    "Could not close server socket channel", e);
            }
        }

        /**
         * Close this Selector thread and wait for it to finish.
         */
        private void close()
        {
            myShouldStop = true;
            try {
                // XXX If this is called by the DomainResolver
                // shutdown hook, we can have a situation where the
                // selector thread is blocking for System.exit() to finish,
                // which itself won't terminate until this thread exits
                // (basically, a deadlock).
                join(5000L);
            }
            catch (InterruptedException e) {
                LOG.log(
                    Level.WARNING,
                    "Interrupted while waiting for thread to finish",
                    e
                );
            }
        }

        /**
         * Check if there are any TCPSessions to be connected or closed.
         *
         * <p>Note that this method should always be called from
         * TCP-I/O thread to ensure that we connect/disconnect underlying
         * SocketChannel from TCP-I/O thread only.</p>
         */
        private void checkPendingSessionOperations()
        {
            synchronized (mySessionsToConnect) {
                if (!mySessionsToConnect.isEmpty()) {
                    for (TCPSession session : mySessionsToConnect) {
                        connect(session);
                    }
                }
                mySessionsToConnect.clear();
            }

            synchronized (mySessionsToClose) {
                if (!mySessionsToClose.isEmpty()) {

                    for (TCPSession session : mySessionsToClose) {
                        closeChannelForSession(session);
                    }

                    mySessionsToClose.clear();
                }
            }
        }

        /**
         * Check if there are any TCPSessions that are pending ACE handshake.
         *
         * This method checks if the ACE channel associated with the
         * TCPSession has completed its ACE handshake. If so, we register
         * the corresponding SocketChannel to the Selector and initiate SWIFT
         * handshake protocol for the TCPSession. This method also closes the
         * underlying SocketChannel if the ACE handshake for this channel fails.
         */
        private void checkSessionsPendingAceHandshake()
            throws IOException
        {
            final long startTime = System.currentTimeMillis();
            Iterator<Entry<TCPSession, SocketChannel>> it =
                mySessionsPendingAceHandshakeToSocketChannelMap.entrySet().iterator();
            final int numPendingSessions =
                mySessionsPendingAceHandshakeToSocketChannelMap.size();
            while (it.hasNext()) {
                final Entry<TCPSession, SocketChannel> entry = it.next();
                final TCPSession    session = entry.getKey();
                final AceChannel      aceCh = session.getAceChannel();
                final SocketChannel      ch = entry.getValue();

                try {
                    if (aceCh.handshakeCompleted()) {

                        // There could be cases when we don't have SWIFT
                        // ClientID in the TCPSession since the SWIFT
                        // handshake protocol has not started yet. In such
                        // cases, we simply log the remote socket address.
                        if (session.getPeerClientId() != null) {
                            LOG.info("[" + aceCh.getLogLabel() + "] " +
                                     "ACE handshake completed for peer " +
                                     session.getPeerClientId());
                            // Remove the peer as we have completed our handshake.
                            myPeersHandshakingToLongMap.remove(session.getPeerClientId());
                        }
                        else {
                            LOG.info("[" + aceCh.getLogLabel() +"] " +
                                     "ACE handshake completed for TCP " +
                                     "connection to " +
                                     aceCh.getRemoteSocketAddress());
                        }

                        // ACE handshake completed, register the
                        // socket channel for reading and remove it.
                        // This call will also initiate the SWIFT handshake
                        // protocol.
                        registerChannelForReading(ch, session);
                        it.remove();
                    }
                }
                catch (AceHandshakeException e) {
                    if (session.getPeerClientId() != null) {
                        LOG.log(Level.INFO,
                                "[" + aceCh.getLogLabel() +"] ACE handshake " +
                                "failed with peer " +
                                session.getPeerClientId()
                                , e);
                    }
                    else {
                        LOG.log(Level.INFO,
                                "[" + aceCh.getLogLabel() +"] ACE handshake " +
                                "failed with TCP connection to " +
                                aceCh.getRemoteSocketAddress()
                                , e);
                    }

                    // Remove the session from pending ACE handshake map
                    // as ACE handshake failed.
                    it.remove();
                    disconnect(session);
                }
            }
            final long endTime = System.currentTimeMillis();
            if ((endTime - startTime) > Timestamp.ONE_SECOND) {
                LOG.info("ACE pending sessions(" + numPendingSessions +
                         ") verification time(ms): " + (endTime - startTime));
            }
        }

        /**
         * Cache the TCPSessions
         * of valid SelectionKeys from the given Selector.
         */
        private void sessionsFromSelector()
        {
            TCPSession[] sessions = mySessionsFromSelector;
            final int oldUsed = mySessionsFromSelectorUsed;

            final Set<SelectionKey> keySet = mySelector.keys();
            int newUsed = 0;
            synchronized (keySet) {
                final int numKeys = keySet.size();
                if (numKeys > sessions.length) {
                    sessions = new TCPSession[numKeys];
                }

                Iterator<SelectionKey> itr = keySet.iterator();
                for (int i = 0; i < numKeys; i++) {
                    SelectionKey key = itr.next();
                    if (key.isValid() && (key.attachment() instanceof TCPSession)) {
                        TCPSession session = (TCPSession) key.attachment();
                        sessions[newUsed++] = session;
                    }
                }
            }

            for (int i = newUsed; i < oldUsed; i++) {
                sessions[i] = null;
            }

            mySessionsFromSelector = sessions;
            mySessionsFromSelectorUsed = newUsed;
        }
    }

    /**
     * Returns the enterprise network interface address for the given
     * host address.
     *
     * @param hostAddr The InetAddress of the remote host whose enterprise
     *                 interface address need to be obtained.
     */
    private InetAddress getEnterpriseInterfaceAddress(InetAddress hostAddr)
    {
        if (!myTickToEnterpriseAddressMap.containsKey(hostAddr)) {

            InetAddress enterpriseAddr = hostAddr;
            String prefix   = SwiftProperties.getNetworkInterfacePrefix();

            // Get the host name using reverse DNS lookup.
            String hostName = hostAddr.getCanonicalHostName();

            // Check if the remote host name starts with the
            // tick interface prefix.
            if (hostName.startsWith(prefix)) {

                // Resolve the IP address of the host after removing the
                // tick interface prefix.
                // For example, if the host name is data.insteq1.nyc,
                // resolve the IP address of insteq1.nyc to get the
                // enterprise interface address.
                hostName = hostName.substring(prefix.length());

                try {
                    enterpriseAddr =  InetAddress.getByName(hostName);
                }
                catch (UnknownHostException e) {
                    throw new RuntimeException(
                        "Failed to resolve the enterprise host address for: "
                        + hostName, e);
                }
            }

            LOG.info("Resolved the tick interface address: " + hostAddr
                     + " to enterprise interface address: " + enterpriseAddr);
            myTickToEnterpriseAddressMap.put(hostAddr, enterpriseAddr);
            return enterpriseAddr;
        }

        return myTickToEnterpriseAddressMap.get(hostAddr);
    }

    /**
     * Constructor.
     */
    public TCPNetworkLayer(EventDispatcher dispatcher)
    {
        super(dispatcher);

        try {
            mySelector = Selector.open();

            myClientAceChannelFactory = new AceChannelFactory(false, "SWIFT");
            myServerAceChannelFactory = new AceChannelFactory(true,  "SWIFT");

            if (IS_KERBEROS_AUTHENTICATION_ENABLED) {
                myClientAceChannelFactory.
                    enableAuthentication(ALLOWED_SERVICE_PRINCIPAL_NAMES,
                                         ALLOWED_SERVICE_PRINCIPAL_NAME_PATTERNS);
                myServerAceChannelFactory.
                    enableAuthentication(SERVICE_PRINCIPAL_NAME);
            }
            else {
                myClientAceChannelFactory.disableAuthentication();
                myServerAceChannelFactory.disableAuthentication();
            }
            myClientAceChannelFactory.setEncryption(false);
            myServerAceChannelFactory.setEncryption(false);
        }
        catch (IOException e) {
            throw new RuntimeException("Could not open selector.", e);
        }

        // Start a peer Ace handshake timeout checker task if we are
        // configure to do so.
        if (PEER_ACE_HANDSHAKE_TIMEOUT_MS > 0) {
            myPeerAceHandshakeTimeoutCheckerTask = dispatcher.scheduleRunnable(
                this::checkPeerAceHandshakeTimeouts,
                PEER_ACE_HANDSHAKE_TIMEOUT_MS,
                true  /* repeating */
            );
        }

        try {
            DPlatformMBeanServer.registerMBean(
                new PeerAceHandshakeTimeout());
        }
        catch (NotCompliantMBeanException e) {
            throw new ApplicationDeath("MBean is not JMX compliant", e);
        }
    }

    /**
     * Starts the TCPNetworkLayer.
     *
     * @param bindPort Port on which we want to bind our TCP listener to
     *                 listen for incoming TCP connections. If this is 0, we
     *                 pick a free port from the configured listen port range.
     */
    public void start(int bindPort)
    {
        while (!myAcceptorVerified.get()) {

            //
            // If the SelectorThread was already started but the bind
            // failed earlier, then close the existing socket channels
            // before we retry.
            //
            if (mySelectorThread != null) {

                mySelectorThread.close();
                myAcceptorVerified.set(false);
                myNumAcceptorVerificationAttempts++;

                // Throw an exception if we have reached the maximum limit on
                // the number of attempts to verify acceptor functionality.
                if (myNumAcceptorVerificationAttempts >
                    MAX_ACCEPTOR_VERIFICATION_ATTEMPTS)
                {
                    throw new RuntimeException("Failed to accept connections "
                        + "and verify acceptor functionality after "
                        + MAX_ACCEPTOR_VERIFICATION_ATTEMPTS
                        + " attempts. This could be due to machine issue.");
                }

                LOG.warning("TCP acceptor bind failed, retrying.");

                // Sleep for sometime to let the Selector thread to close
                // completely.
                try {
                    Thread.sleep(
                        myNumAcceptorVerificationAttempts * INITIAL_SLEEP_TIME_MS);
                }
                catch (InterruptedException e) {
                    LOG.log(Level.WARNING,
                            "Interrupted during Thread sleep ", e);
                }
            }

            bind(bindPort);

            mySelectorThread = new SelectorThread();
            mySelectorThread.start();

            if (SKIP_TCP_ACCEPTOR_VERIFICATION) {
                myAcceptorVerified.set(true);
                break;
            }

            // Test the ServerSocketChannel by opening a connection
            // to ourselves and verify that it gets accepted.
            TCPSession selfSession = new TCPSession(this, myClientId);
            connect(selfSession);

            // Wait a little while to give the connect attempt a chance
            // to succeed before proceeding. We back off here also so that
            // we sleep for more time when something is failing.
            try {
                Thread.sleep(
                    (myNumAcceptorVerificationAttempts + 1) * INITIAL_SLEEP_TIME_MS);
            }
            catch (InterruptedException e) {
                LOG.log(Level.WARNING,
                        "Interrupted during Thread sleep ",
                        e);
            }
        }

        // Schedule a periodic task to send heartbeats on all TCPSessions
        // if we are enabled to send heartbeats.
        if (SwiftProperties.getTcpHeartbeatIntervalMs() > 0) {
            getDispatcher().scheduleRunnable(
                this::sendHeartbeats,
                SwiftProperties.getTcpHeartbeatIntervalMs(),
                true
            );
        }
    }

    /**
     * Shuts down the entire TCP system.
     */
    @Override
    public void stop()
    {
        // Close the Selector thread.
        mySelectorThread.close();

        // Cancel the peer ace handshake timeout checker task.
        if (myPeerAceHandshakeTimeoutCheckerTask != null) {
            myPeerAceHandshakeTimeoutCheckerTask.cancel();
        }

        super.stop();
    }

    /**
     * Connects to the given peer, if there is no connection already open.
     *
     * @param peerId The ClientId of the remote peer to which
     *               we have to connect.
     */
    public synchronized void connect(ClientId peerId)
    {
        // Don't allow self-connections (we short-circuit sends to self).
        if (!peerId.equals(myClientId)) {

            // Increment the reference count before making the connection
            // attempt, so that if the connection goes down immediately
            // after connecting, we attempt to reconnect back.
            incrementRefCount(peerId, true);

            TCPSession existingSession = getSession(peerId);

            if (existingSession == null) {

                TCPSession session = new TCPSession(this, peerId);

                //
                // Add this session to mySessionsToConnect cache so that
                // we initiate connections from the TCP-I/O thread.
                //
                synchronized (mySessionsToConnect) {
                    mySessionsToConnect.add(session);

                    // Add this peer to our cache so that we can later check
                    // if our Ace handshake is complete with this peer in
                    // time or not.
                    myPeersHandshakingToLongMap.put(peerId, System.currentTimeMillis());
                }

                addSession(peerId, session);
            }
        }
    }

    /**
     * Tells the NetworkLayer to expect a connection from remote peer rather
     * than initiating a connection ourselves.
     *
     * @param peerId The ClientId of the remote peer from which we are
     *               expecting a connection.
     */
    public synchronized void expectConnection(ClientId peerId)
    {
        // Do not allow self-connections (we short-circuit sends to self)
        if (!peerId.equals(myClientId)) {

            // Increment the number of references for the peer.
            incrementRefCount(peerId, false);
        }
    }

    /**
     * Disconnects one channel from given peer. If the total number of channels
     * requiring connection with this peer drops to zero, the connection is
     * closed.
     *
     * @param peerId The ClientId of the remote peer.
     * @param isChannelInitiatingConnection Flag indicating whether the channel
     *                                      initiates connection to the remote
     *                                      peer or expects connection from
     *                                      the peer.
     */
    public synchronized void disconnect(ClientId peerId,
                                        boolean isChannelInitiatingConnection)
    {
        // Do not try to close connection with ourselves.
        if (!peerId.equals(myClientId)) {

            // Decrement the reference count and close the session if the
            // reference count drops to zero.
            int newRefCount = decrementAndGetTotalRefCount(
                peerId, isChannelInitiatingConnection);

            TCPSession session = getSession(peerId);

            if (newRefCount == 0) {

                if (session != null) {

                    if (LOG.isLoggable(Level.FINEST)) {
                        LOG.log(Level.FINEST,
                                "Closing TCP connection with peer "
                                + session.getPeerClientId());
                    }

                    //
                    // Add this session to mySessionsToClose cache so that
                    // this is closed later by TCP-I/O thread. This would
                    // ensure that all the SocketChannels registered with
                    // Selector are always closed from TCP-I/O thread only.
                    // Please refer http://desflow/q/prop/35365 for more
                    // details.
                    //
                    synchronized (mySessionsToClose) {
                        mySessionsToClose.add(session);
                    }

                    // Mark the session state to indicate that it should now
                    // be closed and is no longer required to be active.
                    session.setClosing();

                    if (mySessionsToReconnect.remove(session)) {
                        LOG.info("Stopping reconnect attempts to peer "
                                 + session.getPeerClientId());
                    }

                    removeSession(session);
                }

                // Remove the entry for the peer from the ReferenceCount map.
                myPeerToReferenceCountMap.remove(peerId);
                return;
            }

            //
            // If the number of channels requiring us to initiate connection
            // with this peer drops to zero, we should stop reconnect attempts
            // to this peer.
            //
            if (isChannelInitiatingConnection
                && !shouldInitiateConnection(peerId))
            {
                if ((session != null) && mySessionsToReconnect.remove(session)) {

                    LOG.info("Stopping reconnect attempts to peer "
                        + session.getPeerClientId()
                        + " since no channels require"
                        + " us to initiate this connection.");
                }
            }
        }
    }

    /**
     * Increments the reference count for connection with the specified peer.
     *
     * @param peer The ClientId of the remote peer for which the
     *             reference count is to be incremented.
     * @param isChannelInitiatingConnection Flag indicating whether the channel
     *                                      initiates connection to the remote
     *                                      peer or expects connection from
     *                                      the peer.
     */
    private void incrementRefCount(ClientId peer,
                                   boolean isChannelInitiatingConnection)
    {
        ConnectionReferenceCount refCount =
            myPeerToReferenceCountMap.get(peer);

        if (refCount == null) {
            refCount = new ConnectionReferenceCount();
            myPeerToReferenceCountMap.put(peer, refCount);
        }

        refCount.incrementRefCount(isChannelInitiatingConnection);
    }

    /**
     * Decrements the reference count for connection with the specified peer
     * and returns the new total reference count after decrementing.
     *
     * @param peer The ClientId of the remote peer.
     * @param isChannelInitiatingConnection Flag indicating whether the channel
     *                                      initiates connection to the remote
     *                                      peer or expects connection from
     *                                      the peer.
     * @return The new reference count for connection with the given remote
     *         peer.
     */
    private int decrementAndGetTotalRefCount(
        ClientId peer, boolean isChannelInitiatingConnection)
    {
        ConnectionReferenceCount refCount =
            myPeerToReferenceCountMap.get(peer);

        if (refCount != null) {
            return refCount.decrementAndGetTotalRefCount(
                isChannelInitiatingConnection);
        }

        return 0;
    }

    /**
     * Returns true if we are supposed to initiate the TCP connection with the
     * given peer.
     *
     * @param peer The ClientId of the remote peer.
     * @return true if there are some channels requiring us to initiate the TCP
     *         connection with given peer, false otherwise.
     */
    public boolean shouldInitiateConnection(ClientId peer)
    {
        if (peer != null) {
            ConnectionReferenceCount refCount =
                myPeerToReferenceCountMap.get(peer);

            if (refCount != null) {
                return refCount.getNumChannelsInitiatingConnection() > 0;
            }
        }

        return false;
    }

    /**
     * Sends a message over TCP to the given recipient.
     *
     * @param recipient The ClientId of the peer to which we are sending.
     * @param msg The message to send
     * @param channelId The channel ID to tag the message with
     */
    public void send(
        ClientId recipient,
        SwiftMessage msg,
        ChannelId channelId)
    {
        ClientId[] array = ourSingleSendArray.get();
        array[0] = recipient;
        send(array, msg, channelId);
    }

    /**
     * Sends a message over TCP to multiple recipients.
     *
     * @param recipients The ClientIds of remote peers to send to.
     * @param msg The message to send
     * @param channelId The channel ID to tag the message with
     */
    public void send(
        ClientId[] recipients,
        SwiftMessage msg,
        ChannelId channelId)
    {
        // skip the serialization if we have nobody to send to
        if (recipients.length == 0) {
            mySwiftStatistics.incrementTotalNoRecipientMsgs();

            // Release the ByteBuffer to pool if the message is not a
            // DurableData since DurableData messages will be cached in
            // the publisher cache at upper layers.
            if ((msg.getBuffer() != null) &&
                !(msg instanceof SwiftMessage.DurableData))
            {
                SwiftByteBufferPool.shared().releaseInstance(msg.getBuffer());
            }
            msg.releaseInstance();
            return;
        }

        // serialize the message
        ByteBuffer buf = msg.getBuffer();
        // Record the position at which meaningful data will start in the
        // buffer.
        final int startPos;
        if (buf == null) {
            // TODO: this is pretty hacky. clean it up

            final int limit =
                msg.getSerializedLength()
                + 4 + 1
                + channelId.getSerializedLength();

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
                5 // TCP msg type and length
                + channelId.getSerializedLength();

            startPos = MAX_NETWORK_LAYER_HEADER_LENGTH - headerLength;
        }

        // Skip the length and message type header.
        buf.position(startPos + 5);

        // Write out the ChannelId and message.
        channelId.write(buf);
        msg.write(buf);

        // fill in the full length field at the start of the message
        buf.position(startPos);
        buf.putInt(buf.limit() - startPos - 4); // don't count the full length field

        buf.position(startPos);

        //
        // If this is a DurableData message, we create a copy since durable
        // messages are cached in memory and get purged later when publisher
        // receives an acknowledgement. By creating a copy, we make sure
        // that we do not hold a reference to that ByteBuffer in TCPSession
        // write queues. With this, purging of the DurableData can be done
        // irrespective of whether the ByteBuffer is still present in the
        // TCP write queue.
        //
        ByteBuffer newBuf =
            (msg instanceof SwiftMessage.DurableData) ? copy(buf) : buf;

        // Send message to all the recipients.
        final int numRecipients = recipients.length;
        for (int i = 0; i < numRecipients; i++) {
            ClientId addr = recipients[i];

            //
            // We want each recipient to receive a ByteBuffer with
            // independent "cursors", since they're going to manipulate
            // those cursors independently. Hence, we give a copy of the
            // original ByteBuffer to each TCPSession and copy will
            // be released to pool after it is written completely.
            //
            // If we are on the last item in the list, we can avoid copying
            // the buffer, since we know that no one else is going to use
            // the buffer anymore.  Note that we should definitely wait until
            // the end of the list to avoid copying, since we don't want
            // to pass the original buffer to someone and have another thread
            // modify it before it gets copied.
            //
            final ByteBuffer copy =
                (i == (numRecipients - 1)) ? newBuf : copy(newBuf);

            // We're going to mark the start of the meaningful data in the
            // buffer so that the TCPSession class can reset the buffer to
            // this position in the event it needs to retransmit something
            // it already sent partially.
            copy.mark();

            sendNow(addr, copy);
        }

        msg.releaseInstance();
    }

    /**
     * Returns the ClientId which uniquely identifies this process in
     * the SWIFT network.
     */
    public ClientId getClientId()
    {
        return myClientId;
    }

    /**
     * Gets the TCP session existing for the given peer.
     *
     * @param peer the ClientId of the remote peer.
     * @return corresponding TCPSession, or null if peer is null or no session exists.
     */
    public TCPSession getSession(ClientId peer)
    {
        if (peer == null) {
            return null;
        }
        return myPeerToTcpSessionMap.get(peer);
    }

    /**
     * Adds the given peer and corresponding session mapping to
     * the internal cache.
     *
     * @param peer The ClientId of the remote peer.
     * @param session The TCPSession associated with the given peer.
     */
    public void addSession(ClientId peer, TCPSession session)
    {
        synchronized (myPeerToTcpSessionMap) {

            if (myPeerToTcpSessionMap.get(peer) != null) {
                throw new RuntimeException(
                    "Tried to add session " + session + " to addr "
                    + peer + " but there was already a session for that addr: "
                    + myPeerToTcpSessionMap.get(peer));
            }

            myPeerToTcpSessionMap.put(peer, session);
        }

        // Include this tcp session in SwiftStatistics.
        mySwiftStatistics.includeTcpSource(peer);
        mySwiftStatistics.includeTcpReceiver(peer);
    }

    /**
     * Removes the specified peer and the corresponding session
     * from internal cache.
     */
    private void removeSession(ClientId peer)
    {
        myPeerToTcpSessionMap.remove(peer);

        // Remove peer from our handshaking map
        myPeersHandshakingToLongMap.remove(peer);

        // Remove this TCP session from our statistics.
        mySwiftStatistics.removeTcpSource(peer);
        mySwiftStatistics.removeTcpReceiver(peer);
    }

    /**
     * Removes the given session from internal cache.
     */
    public void removeSession(TCPSession session)
    {
        if (session.getPeerClientId() != null) {

            synchronized (myPeerToTcpSessionMap) {
                TCPSession recordedSession = getSession(session.getPeerClientId());

                if (session == recordedSession) {
                    removeSession(session.getPeerClientId());
                }
            }
        }
    }

    /**
     * Internal connect() method actually opens a connection for the
     * given session.
     *
     * <p>Note that this method is also called for reconnect on already
     * existing TCP sessions if there are any problems with the connection
     * like write timeouts.
     *
     * @param session The session to connect.
     */
    public void connect(TCPSession session)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Opening TCP connection to address "
                    + session.getPeerClientId());
        }

        SocketChannel ch = null;

        try {
            // If we already have a channel, use it.
            if (session.getSelectionKey() != null) {
                ch = (SocketChannel) session.getSelectionKey().channel();
            }

            // If the channel is not open or is null,
            // try to open a new channel.
            if ((ch == null) || !ch.isOpen()) {
                ch = SocketChannel.open();
            }

            //
            // Since this method is also called in the reconnect context,
            // it's possible there is already a connect attempt in progress.
            // We return simply in such cases if a non-blocking connect()
            // is already in progress. We also return if the connect() has
            // completed but ACE authentication/handshake is in progress
            // or yet to be processed. Note that any failure of ACE handshake
            // will anyways trigger a reconnect again if required as part of
            // normal flow.
            //
            if (ch.isConnectionPending()
                || isSessionAceHandshakePending(session))
            {
                return;
            }

            // Configure the socket with required options.
            setSocketOptions(ch);

            InetAddress bindAddr = SwiftProperties.getNetworkInterfaceAddress();

            // Get the peer address to connect to.
            InetSocketAddress peerAddr = session.getPeerClientId().getAddr();

            // Check if this application need to connect to the applications
            // in enterprise network and change the binding address or remote
            // peer address accordingly.
            if (SwiftProperties.isAllowEnterpriseNetworkConnections()) {
                InetAddress peerEntAddr =
                    getEnterpriseInterfaceAddress(peerAddr.getAddress());

                // If the remote peer is in enterprise network, bind
                // our socket also to the enterprise address.
                if (peerAddr.getAddress().equals(peerEntAddr)) {
                    bindAddr = getEnterpriseInterfaceAddress(bindAddr);
                    LOG.info("Binding socket connection with peer "
                             + peerAddr.getAddress()
                             + " to enterprise interface address: " + bindAddr);
                }

                // If this application is using the enterprise interface,
                // connect to the remote peer also on its enterprise interface
                // since enterprise to tick connections are not allowed on
                // Linux due to RPF checks. Please see Prop#77921 for
                // more details.
                if (!SwiftProperties.isTickInterfacePresentLocally()) {
                    peerAddr = new InetSocketAddress(peerEntAddr,
                                                     peerAddr.getPort());

                    if (LOG.isLoggable(Level.FINE)) {
                        LOG.log(Level.FINE,
                                "Connecting to the remote peer at: " + peerAddr);
                    }
                }
            }

            // Bind this socket to the appropriate network interface.
            ch.socket().bind(new InetSocketAddress(bindAddr, 0));

            // connect() returns true if a connection is established,
            // false if this channel is in non-blocking mode and the
            // connection operation is in progress.
            if (ch.connect(peerAddr)) {
                LOG.info("Connection with peer " + peerAddr + " is UP. ");

                mySessionsToReconnect.remove(session);

                // Since the connection is UP, now initiate ACE handshake
                // protocol for authentication.
                initiateAceHandshake(session, ch, false);
            }
            else {
                SelectionKey key =
                    ch.register(mySelector, SelectionKey.OP_CONNECT, session);
                session.setSelectionKey(key);
            }
        }
        catch (IOException e) {
            if (ch != null) {
                try {
                    ch.close();
                }
                catch (IOException e2) {
                    throw new RuntimeException(
                        "Encountered error while connecting, and then "
                        + "couldn't close socket channel.", e2);
                }
            }

            LOG.warning("Could not connect to " + session.getPeerClientId()
                        + " : " + e.getMessage());

            handleConnectionFailure(session, true);
        }
    }

    /**
     * Internal disconnect() method actually closes the connection for the
     * given session.
     *
     * @param session The session to disconnect.
     */
    public void disconnect(TCPSession session)
    {
        closeChannelForSession(session);
        session.sessionDisconnected();
    }

    /**
     * Can be used by the clients to wakeup the selector, so that it can check
     * pending.
     */
    public void wakeupSelector()
    {
        mySelector.wakeup();
    }

    /**
     * Initiate ACE handshake for this channel.
     *
     * <p>ACE handshake is initiated as part of wrapping up the given
     * SocketChannel into an AceChannel. Note that ACE channel authentication
     * happens asynchronously in a separate thread. SWIFT handshake
     * protocol is initiated separately when ACE handshake for this
     * session/channel is finished.
     *
     * @param session The TCP session corresponding to this channel.
     * @param channel The socket channel to be wrapped into an AceChannel.
     * @param isServer Whether this socket channel is for client or server.
     *
     * @return An AceChannel.
     */
    private void initiateAceHandshake(final TCPSession session,
                                      final SocketChannel channel,
                                      boolean isServer)
    {
        final long startTime = System.currentTimeMillis();
        AceChannel aceCh = null;
        // We create the required AceChannel depending on whether
        // this is a client or server end of the channel. Note that
        // this step will also trigger the ACE authentication protocol
        // if enabled. ACE channel authentication happens asynchronously
        // in a separate thread as part of this call.
        if (isServer) {
            aceCh = myServerAceChannelFactory.createChannel(channel);
            LOG.info("[" + aceCh.getLogLabel() + "] Created ACE server " +
                     "channel for authentication with TCP connection " +
                     channel.socket().getRemoteSocketAddress());
        }
        else {
            aceCh = myClientAceChannelFactory.createChannel(channel);

            LOG.info("[" + aceCh.getLogLabel() + "] Created ACE client " +
                     "channel for authentication with" +
                     " peer " + session.getPeerClientId());
        }
        session.setAceChannel(aceCh);
        mySessionsPendingAceHandshakeToSocketChannelMap.put(session, channel);
        final long endTime = System.currentTimeMillis();
        if ((endTime - startTime) > Timestamp.ONE_SECOND) {
            LOG.info("ACE handshake initiation time(ms): " +
                     (endTime - startTime));
        }
    }

    /**
     * Checks whether ACE authentication handshake is pending to be
     * processed for the given session.
     *
     * <p>Note that as ACE handshake would have been completed
     * asynchronously in a separate thread, the processing of
     * ACE handshake completion for this TCP session could still be pending.
     *
     * @param session TCP session for which ACE handshake status is to be
     *                checked.
     *
     * @return true if given session's ACE handshake is pending to be
     *         processed otherwise false.
     */
    private boolean isSessionAceHandshakePending(final TCPSession session)
    {
        return mySessionsPendingAceHandshakeToSocketChannelMap.containsKey(session);
    }

    /**
     * Disconnects underlying SocketChannel associated with the
     * given TCPSession.
     *
     * <p>To ensure thread-safe behavior, this method should always
     * be called from the TCP-I/O thread only.</p>
     *
     * @param session TCPSession for which the underlying socket
     *                connection is to be closed.
     */
    private void closeChannelForSession(TCPSession session)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Disconnecting from " + session.getPeerClientId());
        }

        try {
            SelectionKey key = session.getSelectionKey();

            if (key != null) {
                // Don't need to synchronize on the key here since cancel()
                // does that internally.
                key.cancel();
            }
            //
            // Closing the ACE channel also closes the underlying socket
            // channel. However, it is possible that the AceChannel for
            // this session is not yet created, in that case we directly
            // close the socket channel. This can happen during initial
            // acceptor verification loop (see TCPNetworkLayer#start(int))
            // where if the bind fails and we retry by closing the existing
            // socket channels.
            //
            final AceChannel aceCh = session.getAceChannel();
            if (aceCh != null) {
                aceCh.close();
                // Remove the session from pending handshake map.
                mySessionsPendingAceHandshakeToSocketChannelMap.remove(session);

                // Unset the AceChannel on this session as we will
                // create a new AceChannel when we accept or finish
                // a new connection.
                session.setAceChannel(null);
            }
            else if (key != null){
                key.channel().close();
            }

            if (mySessionsToReconnect.remove(session)) {
                LOG.info("Stopping reconnect attempts to peer "
                         + session.getPeerClientId());
            }
        }
        catch (IOException e) {
            throw new RuntimeException(
                "Could not close the channel with peer "
                    + session.getPeerClientId(),
                e);
        }
    }

    /**
     * Checks whether our connection to the given address is UP.
     *
     * @param peer the ClientId of the remote peer.
     * @return true if we our connection to the given peer is UP,
     *         false otherwise.
     */
    public boolean isConnected(ClientId peer)
    {
        TCPSession session = getSession(peer);

        if (session != null) {

            if (session.getSelectionKey() != null) {
                SocketChannel ch =
                    (SocketChannel) session.getSelectionKey().channel();

                return ch.isConnected();
            }
        }
        return false;
    }

    /**
     * Binds our ServerSocketChannel to the specified port. If the
     * port number specified is 0, then this method attempts to bind
     * to an available port from the configured listen port range.
     *
     * @param bindPort The port to bind the channel to.
     */
    private void bind(int bindPort)
    {
        if (bindPort == 0) {
            bind(SwiftProperties.getTcpListenPortLow(),
                 SwiftProperties.getTcpListenPortHigh());
        }
        else {
            bind(bindPort, bindPort);
        }
    }

    /**
     * Binds our ServerSocketChannel to a free port in the
     * [portLow, portHigh] range.
     *
     * @param portLow The start port number of the listen port range.
     * @param portHigh The end port number of the listen port range.
     */
    private void bind(int portLow, int portHigh)
    {
        assert portLow <= portHigh;

        //
        // Select an available port from the [portLow, portHigh] range.
        // We select port randomly from this range so that multiple users
        // of this functionality are less likely to collide when started
        // on the same machine at the same time.
        //
        List<Integer> portRange = new ArrayList<>();
        for (int port = portLow; port <= portHigh; ++port) {
            portRange.add(port);
        }

        Collections.shuffle(portRange);

        try {
            myServerSocketChannel = ServerSocketChannel.open();
            myServerSocketChannel.configureBlocking(false);

            ServerSocket socket = myServerSocketChannel.socket();

            // Configure the ServerSocket to reuse address.
            socket.setReuseAddress(true);
            socket.setReceiveBufferSize(
                SwiftProperties.getTcpReceiveBufferSize());

            // We normally bind the server socket to the configured network
            // interface which is tick interface by default. However, if we
            // want to allow this process to listen to connections from
            // enterprise interface, we do a wildcard binding.
            InetAddress inetAddr = SwiftProperties.getNetworkInterfaceAddress();

            if (SwiftProperties.isAllowEnterpriseNetworkConnections()) {

                // We check if this host has tick interface locally so that
                // applications running with only the enterprise interface
                // don't do wildcard binding.
                if (SwiftProperties.isTickInterfacePresentLocally()) {
                    LOG.info("Binding SWIFT server socket to wildcard interface.");

                    // Use INADDR_ANY to bind to the wildcard interface.
                    byte [] addr = new byte[] {0, 0, 0, 0};
                    inetAddr = InetAddress.getByAddress(addr);
                }
            }

            int boundPort = 0;

            for (int port : portRange) {
                try {
                    SocketAddress sockAddr =
                        new InetSocketAddress(inetAddr, port);

                    socket.bind(sockAddr);

                    if (socket.isBound()) {
                        boundPort = socket.getLocalPort();
                        assert port == boundPort;
                        break;
                    }
                }
                catch (IOException e) {
                    if (LOG.isLoggable(Level.FINE)) {
                        LOG.fine("Failed to bind port " + port +
                                 ": " + e.getMessage() +
                                 ".  Will try next port.");
                    }
                }
            }

            if (boundPort == 0) {
                throw new RuntimeException(
                    "Could not bind to any of the ports in range ["
                    + portLow + ", " + portHigh + "]."
                    + " This generally indicates an issue with the"
                    + " network interface on this machine."
                );
            }

            myTcpServiceAddress =
                new InetSocketAddress(
                    SwiftProperties.getNetworkInterfaceAddress(),
                    myServerSocketChannel.socket().getLocalPort());

            myClientId = ClientId.obtain(myTcpServiceAddress,
                                         SwiftProperties.getApplicationId());

            mySwiftStatistics = SwiftStatistics.getInstance(myClientId);

            myServerSocketChannel.register(mySelector, SelectionKey.OP_ACCEPT);
        }
        catch (IOException e) {
            if (myServerSocketChannel != null) {
                try {
                    myServerSocketChannel.close();
                }
                catch (IOException e2) {
                    throw new RuntimeException(
                        "Encountered error while binding, and then "
                        + "couldn't close server socket channel.", e2);
                }
            }

            throw new RuntimeException("Failed to bind.", e);
        }
    }

    /**
     * Sets required options for the underlying socket of given SocketChannel.
     *
     * @param channel The SocketChannel whose socket has to be configured.
     * @throws SocketException if there is an error while configuring the
     *                         underlying socket options.
     * @throws IOException if there is an error while configuring the blocking
     *                     mode of given channel.
     */
    private void setSocketOptions(SocketChannel channel)
        throws SocketException, IOException
    {
        channel.configureBlocking(false);

        // Configure the newly created socket to reuse address.
        channel.socket().setReuseAddress(true);

        channel.socket().setReceiveBufferSize(
            SwiftProperties.getTcpReceiveBufferSize());
        channel.socket().setSendBufferSize(
            SwiftProperties.getTcpSendBufferSize());

        // Enable TCP_NODELAY (disable Nagle's algorithm) for the socket.
        channel.socket().setTcpNoDelay(!TCP_NAGLE_ENABLED);
    }

    /**
     * Called when our server-socket channel is ready to
     * accept another connection, or has an error pending.
     */
    private void acceptConnect() throws IOException
    {
        // Note that we aren't using the ServerSocket channel's key
        SocketChannel ch = myServerSocketChannel.accept();

        // check if the ServerSocket has actually accepted a connection
        if (ch != null) {
            LOG.info("Accepted a connection from "
                     + ch.socket().getRemoteSocketAddress());

            myAcceptorVerified.set(true);

            try {
                // Configure the socket with required options. If there is
                // an error while doing that, we close the channel.
                setSocketOptions(ch);

                TCPSession session = new TCPSession(this);

                // We have accepted a connection from a remote peer, now
                // initiate ACE handshake protocol for authentication.
                initiateAceHandshake(session, ch, true);
            }
            catch (SocketException ex1) {
                try {
                    ch.close();
                }
                catch (IOException ex2) {
                    throw new RuntimeException(
                        "Encountered error while configuring socket options"
                        + " and failed to close socket channel.", ex2);
                }

                LOG.warning("Encountered error while configuring socket options"
                            + " for " + ch.socket().getInetAddress());
            }
        }
    }

    /**
     * Called when a socket channel is ready to complete its
     * connection sequence.
     */
    private void finishConnect(SelectionKey key) throws IOException
    {
        SocketChannel ch = (SocketChannel) key.channel();
        TCPSession session = (TCPSession) key.attachment();

        try {
            if (ch.finishConnect()) {

                LOG.info("Connection with peer " + session.getPeerClientId()
                         + " is UP.");

                // If we have connected successfully, this peer should
                // no longer be in our mySessionsToReconnect map.
                mySessionsToReconnect.remove(session);

                // We are finished connecting to remote peer, now initiate
                // ACE handshake protocol for authentication.
                initiateAceHandshake(session, ch, false);

                // Indicate that we are not interested in OP_CONNECT operation
                // for this key now since we are finished connecting. This is
                // to avoid unnecessary spinning of selector thread till the
                // ACE handshake is complete. We register this channel for
                // reading when ACE handshake finishes.
                int currentInterestOps = key.interestOps();
                key.interestOps(currentInterestOps & (~SelectionKey.OP_CONNECT));
            }
        }
        catch (IOException e) {
            key.cancel();
            ch.close();

            LOG.log(Level.INFO,
                    "Connection attempt with peer " + session.getPeerClientId()
                    + " failed: " + e);

            handleConnectionFailure(session, true);
        }
    }

    /**
     * Called when a channel is ready to be read or has an error pending.
     */
    private void read(SelectionKey key, long currentTime)
    {
        TCPSession session = (TCPSession) key.attachment();

        try {
            // Note that all reads will happen via AceChannel regardless of
            // whether authentication is enabled or disabled. AceChannel
            // internally handles this as it is a wrapper over SocketChannel.
            // So, we don't need to use SocketChannels directly. Note that
            // at some point in future, we may want to consider putting all
            // AceChannel interactions within TCPSession class.
            final AceChannel aceCh = session.getAceChannel();
            session.read(aceCh, currentTime);
        }
        catch (IOException e) {
            if ((session.getPeerClientId() != null)
                && !session.getPeerClientId().equals(myClientId))
            {
                LOG.info("Connection with peer "
                         + session.getPeerClientId()
                         + " closed unexpectedly: " + e.getMessage());
            }
            disconnect(session);
        }
    }

    /**
     * Called when our selector detects a channel is ready to be flushed.
     */
    private void write(SelectionKey key, long currentTime)
    {
        TCPSession session = (TCPSession) key.attachment();

        // We proceed with the write attempt for this session only
        // if its ACE handshake with its peer has been completed.
        if (isSessionAceHandshakePending(session)) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.finest("Ignoring write attempt for session with peer "
                           + session.getPeerClientId()
                           + " as the ACE handshake with this peer is "
                           + "still in progress.");
            }
            return;
        }

        try {
            // Note that all writes will happen via AceChannel regardless of
            // whether authentication is enabled or disabled. AceChannel
            // internally handles this as it is a wrapper over SocketChannel.
            // So, we don't need to use SocketChannels directly.
            final AceChannel aceCh = session.getAceChannel();
            if (session.flush(aceCh, currentTime)) {
                // Check if we need to deliver flush related notifications
                // to upper layers when this session is completely flushed.
                if ((myFlushDoneEvent != null) && !session.isFlushPending()) {
                    handleSuccessfulSessionFlush(session);
                }
            }
        }
        catch (IOException e) {
            if ((session.getPeerClientId() != null)
                && !session.getPeerClientId().equals(myClientId))
            {
                LOG.info("Connection with peer "
                         + session.getPeerClientId()
                         + " closed unexpectedly: " + e.getMessage());
            }
            disconnect(session);
        }
    }

    /**
     * Removes this session from the set of sessions to be flushed and
     * delivers the FlushDoneEvent to EventDispatcher if this is the last
     * pending session to be flushed.
     *
     * @param session The session that has been successfully flushed.
     */
    private void handleSuccessfulSessionFlush(TCPSession session)
    {
        if (LOG.isLoggable(Level.FINE)) {
            LOG.log(Level.FINE,
                    "Completely flushed the TCPSession with the peer "
                    + session.getPeerClientId());
        }

        // Remove the session from the set of pending sessions
        // to be flushed.
        mySessionsPendingFlush.remove(session);

        // If there are no more sessions to be flushed, deliver
        // myFlushDoneEvent to the EventDispatcher.
        if (mySessionsPendingFlush.isEmpty()) {
            LOG.info("Finished flushing all TCPSessions. "
                     + "Delivering flush done notification to upper layers.");

            long delayMs = SwiftProperties.getFlushDoneNotificationDelayMs();
            getDispatcher().schedule(myFlushDoneEvent,
                                     delayMs,
                                     false);
            myFlushDoneEvent = null;
        }
    }

    /**
     * Registers the given channel with the selector for read operations.
     *
     * @param ch The channel to be registered with the selector.
     * @param session The TCPSession to be associated with the channel.
     * @throws IOException if there is an error registering the channel
     *                     with selector.
     */
    private void registerChannelForReading(SocketChannel ch,
                                           TCPSession session)
        throws IOException
    {
        SelectionKey key =
            ch.register(mySelector, SelectionKey.OP_READ, session);

        session.setSelectionKey(key);
        session.sessionConnected();
    }

    /**
     * Sends a heartbeat on all the TCPSessions.
     */
    private void sendHeartbeats()
    {
        for (TCPSession session : myPeerToTcpSessionMap.values()) {
            session.sendHeartbeat();
        }
    }

    /**
     * Handles a connection failure on a given session.
     *
     * @param session The session for which the connection failed.
     * @param deliverNotification Flag indicating that we should deliver a
     *                            notification to upper layers about this
     *                            connection failure.
     */
    public void handleConnectionFailure(TCPSession session,
                                        boolean deliverNotification)
    {
        if (session.shouldRetryConnect()
            && !mySessionsToReconnect.contains(session))
        {
            mySessionsToReconnect.add(session);

            if (deliverNotification) {
                //
                // If we are supposed to inform upper layers about this
                // connection failure, we send a NotifyTcpConnectionFailure
                // message about the peer with which our connection failed.
                // In order to send notifications to our upper layers, we
                // use the channel with ID { 0 } and send message to our own
                // ClientId. We may want to improve this later.
                //
                SwiftMessage.NotifyTcpConnectionFailure msg =
                    new SwiftMessage.NotifyTcpConnectionFailure(
                        session.getPeerClientId());

                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "Sending a TcpConnectionFailure notification "
                            + "about " + session.getPeerClientId()
                            + " to ourselves."
                    );
                }

                send(myClientId, msg, ChannelId.get(0));
            }
        }
    }

    /**
     * Send the given message to the given peer.
     *
     *  @param peer The ClientId of the peer to which we want to send the msg.
     *  @param msg The message to be sent.
     */
    protected void sendNow(ClientId peer, ByteBuffer msg)
    {
        if (peer.equals(myClientId)) {
            // short-circuit sends to self
            if (msg != null) {
                // Skip the size and header.
                msg.position(msg.position() + 5);
                receive(msg);
            }
        }
        else {
            TCPSession session = getSession(peer);
            if (session != null) {
                session.send(msg);
            }
            else {
                mySwiftStatistics.incrementTotalNoRecipientMsgs();
            }
        }
    }

    /**
     * Flush all the TCPSessions that still have some data pending to be
     * flushed over wire and deliver the specified event to EventDispatcher
     * after flushing is done. In case there is no data to be flushed
     * on all TCPSessions, flushDoneEvent is delivered back immediately.
     *
     * <p>Please note that this method actually does not write any data
     * over the socket since we want all the I/O to happen in the Selector
     * thread. This method makes a note of the sessions which are to be
     * flushed. Selector thread would deliver back the event to
     * EventDispatcher after all the sessions are flushed.
     *
     * @param flushDoneEvent The event to be delivered to EventDispatcher
     *                       after all the TCPSessions are flushed.
     */
    public void flush(Object flushDoneEvent)
    {
        if (flushDoneEvent == null) {
            return;
        }

        for (TCPSession session : myPeerToTcpSessionMap.values()) {

            // Check if there is some data to be flushed on this session.
            if (session.getDataMsgQueueSize() > 0) {
                mySessionsPendingFlush.add(session);
            }
        }

        // If there are no sessions to be flushed, deliver back the
        // flushDoneEvent immediately.
        if (mySessionsPendingFlush.isEmpty()) {
            LOG.info("Delivering flush done notification since there is no "
                     + "data to be flushed.");

            long delayMs = SwiftProperties.getFlushDoneNotificationDelayMs();
            getDispatcher().schedule(flushDoneEvent,
                                     delayMs,
                                     false);
        }
        else {
            // If there are some sessions to be flushed, cache the given
            // flushDoneEvent so that we deliver it after all sessions
            // are flushed.
            myFlushDoneEvent = flushDoneEvent;
        }
    }

    /**
     * Returns a copy of the given ByteBuffer. The copy will have position and
     * limit set to those of the given buffer and the position of the given
     * buffer remains unchanged after the method returns.
     *
     * <p>Note that this method assumes that the position of the given
     * ByteBuffer is set to start of valid data and copies the contents
     * of the buffer starting from its position. So, use this method only
     * under such requirements.
     *
     * @param buf The original ByteBuffer that is to be copied.
     * @return Copy of the given ByteBuffer with the same position and limit.
     */
    private ByteBuffer copy(ByteBuffer buf)
    {
        ByteBuffer copy = SwiftByteBufferPool.shared().getInstance(buf.remaining());
        int position = buf.position();
        copy.put(buf);
        copy.flip();
        buf.position(position);

        return copy;
    }

    /**
     * Check and update the set of peer ids whose ace handshake has
     * not completed after the configured timeout.
     *
     * Note that this timeout is different than the ACE's io timeout.
     */
    private void checkPeerAceHandshakeTimeouts()
    {
        long currentTime = System.currentTimeMillis();
        myPeersPendingAceHandshake.clear();

        johnwick771981.common.primitive.GenericToLongMap.Iterator<ClientId> it =
            myPeersHandshakingToLongMap.iterator();

        while(it.hasNext()) {
            it.next();
            ClientId peerId    = it.currentKey();
            long     startTime = it.currentValue();

            if ((currentTime - startTime) > PEER_ACE_HANDSHAKE_TIMEOUT_MS) {
                myPeersPendingAceHandshake.add(peerId);
            }
        }
        it.release();

        if (!myPeersPendingAceHandshake.isEmpty()) {
            LOG.warning("Following peers' ACE handshake is not complete " +
                        "within " + PEER_ACE_HANDSHAKE_TIMEOUT_MS + " ms: " +
                        getPeersPendingAceHandshakeString());
        }
    }

    public String getPeersPendingAceHandshakeString()
    {
        StringBuilder sb = new StringBuilder();
        String separater = "";
        sb.append("[");

        for(ClientId peerId : myPeersPendingAceHandshake) {
            sb.append(separater);
            sb.append(peerId.toString());
            separater = ", ";
        }

        sb.append("]");

        return sb.toString();
    }

    /**
     * Interface for MBean which exposes information about the peers
     * with which our ACE handshake have timed out.
     */
    public interface PeerAceHandshakeTimeoutMBean extends ResourceMBean
    {
        String getPeersPendingAceHandshake();
    }

    /**
     * Implementation of {@link PeerAceHandshakeTimeoutMBean}.
     */
    @SonarMBeanInfo(isPush = false)
    public class PeerAceHandshakeTimeout extends AbstractResourceMBean
        implements PeerAceHandshakeTimeoutMBean
    {
        /**
         * Warning message to be displayed in SONAR when keep alive timeouts
         * are detected for any multicast receiver sessions.
         */
        private final String myWarningMsg =
            "Ace handshake with following peers is not complete " +
            "within " + (PEER_ACE_HANDSHAKE_TIMEOUT_MS / 60 / 1000) + " mins: ";

        /**
         * Constructor.
         */
        public PeerAceHandshakeTimeout() throws NotCompliantMBeanException
        {
            super((TransponderProperties.isCanUsePid() ?
                  TransponderProperties.getAppName() + "." + ProcessInfo.getPid() :
                  TransponderProperties.getAppName())
                  + Metric.SEPARATOR
                  + PeerAceHandshakeTimeout.class.getSimpleName(),
                  Resource.Type.COMMON);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public State getResourceState()
        {
            if (myPeersPendingAceHandshake.isEmpty()) {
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
            if (myPeersPendingAceHandshake.isEmpty()) {
                return "OK";
            }

            return myWarningMsg + getPeersPendingAceHandshakeString();
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public String getPeersPendingAceHandshake()
        {
            return getPeersPendingAceHandshakeString();
        }
    }
}
