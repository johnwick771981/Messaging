

package johnwick771981.smart.swift;

import johnwick771981.common.jmx.DPlatformMBeanServer;
import johnwick771981.common.util.LogFactory;
import johnwick771981.common.util.SwappingPool;
import johnwick771981.common.util.Timestamp;

import johnwick771981.smart.swift.NamedChannelDatabase.TransportType;
import johnwick771981.smart.swift.SwiftFlusher.TCPNetworkLayerFlushDoneEvent;
import johnwick771981.smart.swift.SwiftMessage.MessageType;
import johnwick771981.smart.swift.event.CheckDurableRegistrationEvent;
import johnwick771981.smart.swift.event.CheckRetransmissionEvent;
import johnwick771981.smart.swift.event.SelfAckEvent;
import johnwick771981.smart.swift.event.SwiftTimerEvent;
import johnwick771981.smart.swift.heartbeats.CheckHeartbeatEvent;
import johnwick771981.smart.swift.heartbeats.SendHeartbeatEvent;
import johnwick771981.smart.swift.mbeans.PublisherStats;
import johnwick771981.smart.swift.mbeans.QueueSizeStats;
import johnwick771981.smart.swift.mbeans.SubscriberStats;
import johnwick771981.smart.swift.stats.SwiftPublisherStats;
import johnwick771981.smart.swift.stats.SwiftStatistics;
import johnwick771981.smart.swift.stats.SwiftStatsComputer;

import java.io.Serializable;

import java.net.InetSocketAddress;

import java.nio.ByteBuffer;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.logging.Level;
import java.util.logging.Logger;

import javax.management.NotCompliantMBeanException;
import javax.management.StandardMBean;

/**
 * SwiftClient is a wrapper class around the entire Swift system
 * and exposes the required functionalities to the user. Client
 * applications interface with this to send and receive messages
 * over Swift.
 */
public class SwiftClient implements EventReceiver
{
    /**
     * The Logger.
     */
    private static final Logger LOG = LogFactory.getLogger(SwiftClient.class);

    /**
     * The pattern with which a wildcard user-namespace ends.
     */
    private static final String WILDCARD_SUFFIX = "/*";

    /**
     * Our unique client identifier within the Swift system. This id is
     * the InetSocketAddress of our TCP listener.
     */
    private ClientId myClientId;

    /**
     * ResolverClient to communicate with the Central Resolver daemon.
     */
    private ResolverClient myRootResolver;

    /**
     * Map from the domain name to the corresponding ResolverClient
     * instance.
     */
    private final Map<String, ResolverClient> myDomainToResolverClient =
        new HashMap<>();

    /**
     * Registry which maintains the mapping from NetworkChannel to the
     * corresponding NamedChannel which is registered to receive messages
     * arrived on that NetworkChannel.
     */
    private final ReceivingChannelRegistry myReceivingChannelRegistry =
        new ReceivingChannelRegistry();

    /**
     * EventDispatcher to dispatch events to appropriate handlers.
     */
    private EventDispatcher myDispatcher;

    /**
     * The underlying TCP communication layer implementation that
     * allows us to send and receive messages over TCP.
     */
    private TCPNetworkLayer myTCPNetworkLayer;

    /**
     * The underlying Multicast communication layer implementation that
     * allows us to send and receive messages.
     */
    private MulticastNetworkLayer myMulticastNetworkLayer;

    /**
     * An instance of ResponseChannel we use to send response messages.
     */
    private ResponseChannel myResponseChannel;

    /**
     * The next free long available for assignment as an identifier for
     * RequestToken.
     */
    private long myFreeRequestId = 0;

    /**
     * HeartbeatScheduler to manage all heartbeat activity with the
     * central resolver and domain resolvers.
     */
    private HeartbeatScheduler myHbScheduler;

    /**
     * Callback implemented by application logic for handling
     * received messages directly in the SWIFT IO threads.
     * Currently, only messages received over non-durable
     * channels are dispatched to this callback.
     */
    private SwiftReceiveCallback mySwiftReceiveCallback;

    /**
     * Callback implemented by the application for handling flush related
     * notifications from SWIFT when a namespace is flushed.
     */
    private SwiftFlushCallback mySwiftFlushCallback;

    /**
     * Callback that processes received messages in the SWIFT
     * EventDispatcher thread. Currently, messages received
     * over durable channels are dispatched to this callback.
     */
    private SwiftEventQueueCallback mySwiftEventQueueCallback;

    /**
     * SwiftStatsPublisher instance to periodically publish our SWIFT
     * stats to a remote stats monitoring server.
     */
    private SwiftStatsPublisher mySwiftStatsPublisher;

    /**
     * {@link DurableSwiftAdapter} that can be used by the application
     * to request durable SWIFT services.
     */
    private final DurableSwiftAdapterImpl myDurableSwiftAdapter;

    /**
     * Callback that processes the namespace status changes.
     */
    private SwiftNamespaceStatusCallback myNamespaceStatusCallback;

    /**
     * Callback that processes the sharp server information received
     * corresponding to a given resolver domain.
     */
    private ResolverSharpServerInfoCallback myResolverSharpServerInfoCallback;

    /**
     * SwiftStatistics instance to collect Swift related stats.
     */
    private SwiftStatistics mySwiftStatistics;

    /**
     * The SwiftStatsComputer instance in client context used to compute
     * interval/cumulative SWIFT stats.
     */
    private SwiftStatsComputer mySwiftStatsComputer;

    /**
     * SwiftPublisherStats instance to count the stats for all swift publishers.
     */
    private SwiftPublisherStats mySwiftPublisherStats;

    /**
     * Flag to indicate if this SwiftClient has been started.
     */
    private boolean myIsStarted = false;

    /**
     * Map from published namespace to the corresponding PublisherChannel.
     */
    private final ConcurrentMap<String, PublisherChannel>
        myNamespaceToPublisherChannel = new ConcurrentHashMap<>();

    /**
     * Map from subscribed namespace to the corresponding SubscriberChannel.
     */
    private final ConcurrentMap<String, SubscriberChannel>
        myNamespaceToSubscriberChannel = new ConcurrentHashMap<>();

    /**
     * Map from RequestToken to the DurablePublisherChannel which has
     * received corresponding DurableRequest.
     *
     * <p>An entry is put into this map when we receive a DurableRequest
     * and is removed when responding. We use this map currently to
     * lookup the DurablePublisherChannel and get session key to be put
     * in response message.</p>
     *
     * <p>Note that this map is a WeakHashMap so that if the application
     * loses interest in responding to the received request and drops
     * reference to the RequestToken, the corresponding entry is removed
     * from this map.</p>
     */
    private final Map<RequestToken, DurablePublisherChannel>
        myRequestTokenToDurablePublisher =
            Collections.synchronizedMap(new WeakHashMap<>());

    /**
     * Time based strong reference expiry to {@link RequestToken} of
     * {@link DurablePublisherChannel}. It is required because
     * weak hash map is used for myRequestTokenToDurablePublisher.
     */
    private final ExpiringList myPublisherRequestTokenList = new ExpiringList();

    /**
     * Map from RequestToken to the DurableSubscriberChannel which has
     * sent corresponding DurableRequest.
     *
     * <p>An entry is put into this map when we send a DurableRequest
     * and is removed when we receive response. We use this map currently
     * to dispatch a response message to the DurableSubscriberChannel.</p>
     *
     * <p>Note that this map is a WeakHashMap so that if the application
     * loses interest in the response and drops reference to the
     * RequestToken, the corresponding entry is removed from this map.</p>
     */
    private final Map<RequestToken, DurableSubscriberChannel>
        myRequestTokenToDurableSubscriber =
            Collections.synchronizedMap(new WeakHashMap<>());

    /**
     * Time based strong reference expiry to {@link RequestToken} of
     * {@link DurablePublisherChannel}. It is required because
     * weak hash map is used for myRequestTokenToDurableSubscriber.
     */
    private final ExpiringList mySubscriberRequestTokenList = new ExpiringList();

    private final UserDataEventPool myUserDataEventPool =
        new UserDataEventPool(50000);
    private final UserRequestEventPool myUserRequestEventPool =
        new UserRequestEventPool(1000);
    private final UserResponseEventPool myUserResponseEventPool =
        new UserResponseEventPool(1000);
    private final UserPublishEventPool myUserPublishEventPool =
        new UserPublishEventPool(500);
    private final UserSubscribeEventPool myUserSubscribeEventPool =
        new UserSubscribeEventPool(500);

    /**
     * Defines an abstraction for the additional data related to a message
     * packet transferred over the wire. This can enable the wrapper
     * (i.e. SecureSwiftClient) (or transport) to provide additional
     * information related to security or QOS.
     */
    public static interface Segment
    {
        /**
         * Initializes the segment with the namespace and input data
         * received over the wire.
         */
        void init(String namespace,
                  ByteBuffer buffer);

        /**
         * Returns size of the segment.
         */
        int getSize();

        /**
         * Writes the segment related data to the given buffer.
         */
        void writeTo(ByteBuffer buffer);
    }

    /**
     * An internal event class. This is a helper class used in case
     * user requests are required to be executed asynchronously in the
     * SWIFT EventQueue thread instead of the caller thread.
     */
    private static abstract class UserEvent
    {
        abstract void run();

        /**
         * Releases this event back to the pool. This should be
         * overridden when using an object pool.
         */
        void releaseToPool() { }
    }

    /**
     * UserEvent specialized to send Data messages.
     */
    private class UserDataEvent extends UserEvent
    {
        private String myNamespace;
        private ByteBuffer myBuffer;

        /**
         * Store the given data in the event.
         */
        public void store(String namespace, ByteBuffer msg)
        {
            myNamespace = namespace;
            myBuffer = msg;
        }

        @Override
        public void run()
        {
            PublisherChannel pub =
                myNamespaceToPublisherChannel.get(myNamespace);

            if (pub != null) {
                pub.sendData(myBuffer);
            }
        }

        @Override
        public void releaseToPool()
        {
            // Allow for garbage collection of the stored data.
            store(null, null);
            myUserDataEventPool.releaseInstance(this);
        }
    }

    /**
     * UserEvent specialized to send publish/unpublish messages.
     */
    private class UserPublishEvent extends UserEvent
    {
        /**
         * Namespace to be published or unpublished.
         */
        private String myNamespace;

        /**
         * Flag indicating whether the stored namespace is to be
         * published or unpublished.
         */
        private boolean myIsPublish;

        /**
         * Store the given data in the event.
         */
        public void store(String namespace, boolean isPublish)
        {
            myNamespace = namespace;
            myIsPublish = isPublish;
        }

        @Override
        public void run()
        {
            if (myIsPublish) {
                getPublisherChannel(myNamespace);
            }
            else {
                deletePublisherChannel(myNamespace);
            }
        }

        @Override
        public void releaseToPool()
        {
            // Allow for garbage collection of the stored data.
            store(null, false);
            myUserPublishEventPool.releaseInstance(this);
        }
    }

    /**
     * UserEvent specialized to send subscribe/unsubscribe messages.
     */
    private class UserSubscribeEvent extends UserEvent
    {
        /**
         * Namespace to be subscribed or unsubscribed.
         */
        private String myNamespace;

        /**
         * Flag indicating whether the stored namespace is to be
         * subscribed or unsubscribed.
         */
        private boolean myIsSubscribe;

        /**
         * Store the given data in the event.
         */
        public void store(String namespace,
                          boolean isSubscribe)
        {
            myNamespace = namespace;
            myIsSubscribe = isSubscribe;
        }

        @Override
        public void run()
        {
            if (myIsSubscribe) {
                createSubscriberChannel(myNamespace, true);
            }
            else {
                // If we want to reuse the receiver channels instead of
                // deleting them when we unsubscribe, just disable subscription
                // for the receiver channel for now.
                if (SwiftProperties.isReuseReceiverChannel()
                    && !myNamespace.endsWith(WILDCARD_SUFFIX))
                {
                    SubscriberChannel sub =
                        myNamespaceToSubscriberChannel.get(myNamespace);

                    if (sub != null) {
                        sub.disableSubscription();
                    }
                }
                else {
                    deleteSubscriberChannel(myNamespace);
                }
            }
        }

        @Override
        public void releaseToPool()
        {
            // Allow for garbage collection of the stored data.
            store(null, false);
            myUserSubscribeEventPool.releaseInstance(this);
        }
    }

    /**
     * UserEvent specialized to send Request messages.
     */
    private class UserRequestEvent extends UserEvent
    {
        private String myNamespace;
        private ByteBuffer myBuffer;
        private RequestToken myToken;

        /**
         * Store the given request in the event.
         */
        public void store(String namespace,
                          ByteBuffer buf,
                          RequestToken token)
        {
            myNamespace = namespace;
            myBuffer = buf;
            myToken = token;
        }

        @Override
        public void run()
        {
            SubscriberChannel sub =
                myNamespaceToSubscriberChannel.get(myNamespace);

            if (sub != null) {
                if (myToken != null) {
                    sub.sendRequestMessage(myBuffer, myToken);
                }
                else {
                    sub.sendWriteMessage(myBuffer);
                }
            }
        }

        @Override
        public void releaseToPool()
        {
            // Allow for garbage collection of the stored data.
            store(null, null, null);
            myUserRequestEventPool.releaseInstance(this);
        }
    }

    /**
     * UserEvent specialized to send Response messages.
     */
    private class UserResponseEvent extends UserEvent
    {
        private RequestToken myRequestToken;
        private SwiftMessage myMsg;

        /**
         * Store the given message in the event.
         */
        public void store(RequestToken requestToken,
                          SwiftMessage msg)
        {
            myRequestToken = requestToken;
            myMsg          = msg;
        }

        @Override
        public void run()
        {
            myResponseChannel.respond(myRequestToken, myMsg);
        }

        @Override
        public void releaseToPool()
        {
            // Allow for garbage collection of the stored data.
            store(null, null);
            myUserResponseEventPool.releaseInstance(this);
        }
    }

    /**
     * The pool of UserDataEvent objects.
     */
    private class UserDataEventPool
        extends SwappingPool<UserDataEvent>
    {
        /**
         * Constructor.
         */
        public UserDataEventPool(int poolSize)
        {
            super(poolSize);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        protected UserDataEvent newInstance()
        {
            return new UserDataEvent();
        }

        /**
         * {@inheritDoc}
         */
        @Override
        protected void prepareForReuse(UserDataEvent o)
        {
            // Note that these objects are totally cleared before
            // they are released to the pool. So, we don't need to
            // do anything here.
        }
    }

    /**
     * The pool of UserPublishEvent objects.
     */
    private class UserPublishEventPool
        extends SwappingPool<UserPublishEvent>
    {
        /**
         * Constructor.
         */
        public UserPublishEventPool(int poolSize)
        {
            super(poolSize);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        protected UserPublishEvent newInstance()
        {
            return new UserPublishEvent();
        }

        /**
         * {@inheritDoc}
         */
        @Override
        protected void prepareForReuse(UserPublishEvent o)
        {
        }
    }

    /**
     * The pool of UserSubscribeEvent objects.
     */
    private class UserSubscribeEventPool
        extends SwappingPool<UserSubscribeEvent>
    {
        /**
         * Constructor.
         */
        public UserSubscribeEventPool(int poolSize)
        {
            super(poolSize);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        protected UserSubscribeEvent newInstance()
        {
            return new UserSubscribeEvent();
        }

        /**
         * {@inheritDoc}
         */
        @Override
        protected void prepareForReuse(UserSubscribeEvent o)
        {
        }
    }

    /**
     * The pool of UserRequestEvent objects.
     */
    private class UserRequestEventPool
        extends SwappingPool<UserRequestEvent>
    {
        /**
         * Constructor.
         */
        public UserRequestEventPool(int poolSize)
        {
            super(poolSize);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        protected UserRequestEvent newInstance()
        {
            return new UserRequestEvent();
        }

        /**
         * {@inheritDoc}
         */
        @Override
        protected void prepareForReuse(UserRequestEvent o)
        {
        }
    }

    /**
     * The pool of UserResponseEvent objects.
     */
    private class UserResponseEventPool
        extends SwappingPool<UserResponseEvent>
    {
        /**
         * Constructor.
         */
        public UserResponseEventPool(int poolSize)
        {
            super(poolSize);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        protected UserResponseEvent newInstance()
        {
            return new UserResponseEvent();
        }

        /**
         * {@inheritDoc}
         */
        @Override
        protected void prepareForReuse(UserResponseEvent o)
        {
        }
    }

    /**
     * A container to store strong references for {@link RequestToken}
     */
    private static class ExpiringList
    {
        /**
         * Cache entry expire time. Default request-response processing timeout used by SWIT client is 1-3 minutes.
         */
        private static final long EXPIRE_TIME = 15 * Timestamp.MINUTE_MICROS;

        /**
         * Strong reference to {@link RequestToken}.
         */
        private final Map<RequestToken, Timestamp> myRequestTokenMap = new ConcurrentHashMap<>();

        private Timestamp myLastExpireCheckTimestamp;

        /**
         * Adds a reference to {@link RequestToken}.
         */
        public void add(RequestToken token)
        {
            expire();
            myRequestTokenMap.put(token, Timestamp.getInstance());
        }

        /**
         * Removes the reference to {@link RequestToken}.
         */
        public void remove(RequestToken token)
        {
            myRequestTokenMap.remove(token);
            // Expire the cache only after removing the entry to avoid the duplicate processing.
            expire();
        }

        /**
         * Removes all references to {@link RequestToken}.
         */
        public void clear()
        {
            myRequestTokenMap.clear();
        }

        /**
         * Removes the expired {@link RequestToken}.
         */
        private void expire()
        {
            Timestamp currentTime = Timestamp.getInstance();
            if (myLastExpireCheckTimestamp != null &&
                myLastExpireCheckTimestamp.getMicrosBetween(currentTime) < Timestamp.MINUTE_MICROS)
            {
                return;
            }
            myLastExpireCheckTimestamp = currentTime;
            Iterator<Map.Entry<RequestToken, Timestamp>> tokenEntryIterator =
                myRequestTokenMap.entrySet().iterator();
            while (tokenEntryIterator.hasNext()) {
                Map.Entry<RequestToken, Timestamp> tokenEntry = tokenEntryIterator.next();
                if (tokenEntry.getValue().getMicrosBetween(currentTime) > EXPIRE_TIME) {
                    tokenEntryIterator.remove();
                }
            }
        }
    }

    /**
     * Constructor.
     */
    public SwiftClient()
    {
        myDurableSwiftAdapter = new DurableSwiftAdapterImpl();
    }

    /**
     * Initializes the SwiftClient so that this is ready to service
     * send and receive requests from the user. User must start
     * SwiftClient before using it for sending and receiving so that
     * underlying SWIFT layers are setup.
     */
    public void start()
    {
        // Check if this SwiftClient is already started.
        if (myIsStarted) {
            throw new RuntimeException(
                "Attempt to start SwiftClient which has already been started.");
        }

        if (LOG.isLoggable(Level.CONFIG)) {
            SwiftProperties.logProperties(LOG, Level.CONFIG);
            ByteBufferPoolProperties.logProperties(LOG, Level.CONFIG);
        }

        myDispatcher = new EventDispatcher();
        myDispatcher.registerReceiver(this);
        myDispatcher.start();

        myTCPNetworkLayer = new TCPNetworkLayer(myDispatcher);
        myTCPNetworkLayer.start(0);

        myClientId = myTCPNetworkLayer.getClientId();

        mySwiftStatistics = SwiftStatistics.getInstance(myClientId);
        mySwiftStatsComputer = new SwiftStatsComputer(mySwiftStatistics, false);

        // Add SWIFT queues to be monitored
        mySwiftStatistics.getSwiftQueueSizeStats().include("SwiftEventDispatcher",
                                                           myDispatcher::getQueueSize,
                                                           SwiftProperties.getMaxEventQueueSize());

        mySwiftPublisherStats = mySwiftStatistics.getTotalSwiftPublisherStats();

        if (SwiftProperties.isUseCatsJniMcastSockets()) {
            myMulticastNetworkLayer =
                new CatsJniMulticastNetworkLayer(myDispatcher, myClientId);
        }
        else {
            myMulticastNetworkLayer =
                new JavaMulticastNetworkLayer(myDispatcher, myClientId);
        }

        myResponseChannel = new ResponseChannel(
            mySwiftReceiveCallback,
            myTCPNetworkLayer,
            myDispatcher,
            myReceivingChannelRegistry);

        myHbScheduler = new HeartbeatScheduler(myDispatcher.getTimer());

        myRootResolver = ResolverClient.createRootResolverClient(
            myDispatcher,
            myTCPNetworkLayer,
            myHbScheduler,
            myClientId,
            myReceivingChannelRegistry,
            null,
            false);

        myRootResolver.connect();
        registerMBeans();

        // If we are configured to publish SWIFT stats to a remote stats
        // monitoring server, setup the SwiftStatsPublisher and schedule
        // a repeating task to do so.
        if (SwiftProperties.getSwiftStatsPublishingPeriodMs() > 0) {

            mySwiftStatsPublisher = new SwiftStatsPublisher(myClientId,
                                                            myRootResolver,
                                                            mySwiftStatsComputer);

            LOG.info("Starting a SwiftStatsPublisher to publish stats.");
            mySwiftStatsPublisher.start();

            myDispatcher.scheduleRunnable(
        	() -> mySwiftStatsPublisher.sendClientStats(),
                SwiftProperties.getSwiftStatsPublishingPeriodMs(),
                true
            );
        }

        myIsStarted = true;
        LOG.info("Started SwiftClient with ClientId: " + myClientId);
    }

    /**
     * Shuts everything down.
     */
    public void stop()
    {
        // Stop only if this SwiftClient has been started.
        if (!myIsStarted) {
            throw new RuntimeException(
                "Attempt to stop SwiftClient which has not been started" +
                " or is already stopped.");
        }

        myHbScheduler.stop();

        if (mySwiftStatsPublisher != null) {
            mySwiftStatsPublisher.stop();
        }

        // Stop receiving messages from the dispatcher.
        myDispatcher.unregisterReceiver(SwiftClient.this);

        for (ResolverClient rc : myDomainToResolverClient.values()) {
            rc.disconnect();
        }

        myRootResolver.disconnect();

        myTCPNetworkLayer.stop();
        myMulticastNetworkLayer.stop();
        myDispatcher.stop();

        // Clear our state.
        myDomainToResolverClient.clear();
        myNamespaceToPublisherChannel.clear();
        myNamespaceToSubscriberChannel.clear();
        myRequestTokenToDurablePublisher.clear();
        myPublisherRequestTokenList.clear();
        myRequestTokenToDurableSubscriber.clear();
        mySubscriberRequestTokenList.clear();;
        myIsStarted = false;
    }

    /**
     * Publishes the given namespace.
     *
     * <p>This method is an instruction to the underlying layer to
     * resolve this namespace and setup the required channels to publish
     * on this namespace.</p>
     *
     * @param namespace The namespace to be published.
     */
    public void publish(String namespace)
    {
        if ((namespace == null) || namespace.isEmpty()) {
            throw new IllegalArgumentException(
                "Cannot publish on an invalid namespace: " + namespace);
        }

        if (SwiftProperties.isSendInEventQueueThreadEnabled()) {
            UserPublishEvent e = myUserPublishEventPool.getInstance();
            e.store(namespace, true);
            myDispatcher.put(e);
        }
        else {
            synchronized (myDispatcher) {
                getPublisherChannel(namespace);
            }
        }
    }

    /**
     * Sends a message over the given namespace.
     *
     * <p>Note that clients directly pass a byte array to this method
     * to avoid creating unnecessary wrappers, the corresponding
     * allocation costs and the GC overhead. Also, we don't really
     * modify the contents of this array here. It can be safely
     * reused when this method returns.</p>
     *
     * @param namespace the user-level namespace over which the
     *                  specified message is to be sent.
     * @param message the message payload bytes to be sent.
     */
    public void send(final String namespace, final byte[] message)
    {
        send(namespace, message, 0, message.length);
    }

    /**
     * Sends a message over the given namespace.
     *
     * <p>Note that clients directly pass a byte array to this method
     * to avoid creating unnecessary wrappers, the corresponding
     * allocation costs and the GC overhead. Also, we don't really
     * modify the contents of this array here. It can be safely
     * reused when this method returns.</p>
     *
     * @param namespace the user-level namespace over which the
     *                  specified message is to be sent.
     * @param message   the data message bytes to be sent.
     * @param offset    the offset of the first byte to be read from
     *                  the given message.
     * @param length    the number of valid bytes to send from the
     *                  given message.
     */
    public void send(final String namespace,
                     final byte[] message,
                     final int offset,
                     final int length)
    {
        this.send(namespace,
                  message,
                  offset,
                  length,
                  null);
    }

    /**
     * Sends a message over the given namespace.
     *
     * <p>Note that clients directly pass a byte array to this method
     * to avoid creating unnecessary wrappers, the corresponding
     * allocation costs and the GC overhead. Also, we don't really
     * modify the contents of this array here. It can be safely
     * reused when this method returns.</p>
     *
     * @param namespace the user-level namespace over which the
     *                  specified message is to be sent.
     * @param message   the data message bytes to be sent.
     * @param offset    the offset of the first byte to be read from
     *                  the given message.
     * @param length    the number of valid bytes to send from the
     *                  given message.
     * @param segment   Security layer can add the details like MAC and IV.
     */
    protected void send(
        final String namespace,
        final byte[] message,
        final int offset,
        final int length,
        Segment segment)
    {
        if ((namespace == null) || namespace.isEmpty()) {
            throw new IllegalArgumentException(
                "Attempt to send a message over null/empty namespace.");
        }

        //
        // We currently seem to be creating a new PublisherChannel here if
        // there is no channel existing already -- this handles cases where
        // a user may call send() without publish(). We should probably
        // enforce the use of publish() before send() and clean this up soon.
        //
        PublisherChannel pub = getPublisherChannel(namespace);

        //
        // Copy the user data into a new ByteBuffer. This is required so that
        // the given byte array can be safely reused by the caller after this
        // method returns. We should probably add a way to specify if users
        // want to avoid copy creation here in case the byte array will not
        // be reused.
        //
        ByteBuffer buf = copyData(message,
                                  offset,
                                  length,
                                  pub.isDurable(),
                                  segment);

        send(namespace, buf, pub);
    }

    /**
     * Send the message contained in the given buffer on the namespace.
     *
     * <p>
     * Note that the {@link ByteBuffer} given here is used directly without
     * copying.
     * </p>
     *
     * @param namespace The namespace on which message is to be sent.
     * @param buf The {@link ByteBuffer} containing the message.
     */
    protected void send(final String namespace,
                        final ByteBuffer buf,
                        final PublisherChannel publisherChannel)
    {
        if (SwiftProperties.isSendInEventQueueThreadEnabled()) {

            if (publisherChannel.isDurable()) {
                //
                // Before we enqueue message into the SWIFT EventQueue thread,
                // check if the user is currently allowed to send messages on
                // this durable namespace.
                //
                if (!((DurablePublisherChannel) publisherChannel).isRegistered())
                {
                    throw new IllegalStateException(
                        "Attempt to send on '" + namespace + "'"
                            + " before namespace registration is complete; we must"
                            + " wait for a NamespaceStatus indicating status UP "
                            + " before sending updates on durable namspaces.");
                }
            }

            UserDataEvent event = myUserDataEventPool.getInstance();
            event.store(namespace, buf);
            myDispatcher.put(event);
        }
        else {
            synchronized (myDispatcher) {
                publisherChannel.sendData(buf);
            }
        }
    }

    /**
     * Subscribes to the given namespace.
     *
     * <p>As a result of this subscription, any messages sent by
     * publishers on the given namespace are delivered to the
     * {@link SwiftReceiveCallback}.
     *
     * @param namespace The namespace to which user wants to subscribe.
     */
    public void subscribe(final String namespace)
    {
        if ((namespace == null) || namespace.isEmpty()) {
            throw new IllegalArgumentException(
                "Cannot subscribe to an invalid namespace: " + namespace);
        }

        if (SwiftProperties.isSendInEventQueueThreadEnabled()) {
            UserSubscribeEvent e = myUserSubscribeEventPool.getInstance();
            e.store(namespace, true);
            myDispatcher.put(e);
        }
        else {
            synchronized (myDispatcher) {
                // Create a SubscriberChannel to subscribe to the
                // given namespace.
                createSubscriberChannel(namespace, true);
            }
        }
    }

    /**
     * Sends a request to the publisher of the given namespace, returning
     * a request token associated with that request.
     *
     * <p>Note that if the application does not want a response for this
     * request, we don't need to include the RequestToken in the payload
     * unnecessarily, so we return null.</p>
     *
     * <p>Note that clients directly pass a byte array to this method
     * to avoid creating unnecessary wrappers, the corresponding
     * allocation costs and the GC overhead. Also, we don't really
     * modify the contents of this array here. It can be safely
     * reused when this method returns.</p>
     *
     * @param namespace The namespace over which we are sending the request.
     * @param request   The request message payload to be sent.
     * @param offset    The offset of the first byte to be read from
     *                  the given request.
     * @param length    The number of valid bytes to send from the
     *                  given request.
     * @param isExpectingResponse Flag indicating whether the application
     *                            expects a response for this request.
     */
    public RequestToken request(final String namespace,
                                final byte[] request,
                                final int offset,
                                final int length,
                                final boolean isExpectingResponse)
    {
        return request(namespace,
                       request,
                       offset,
                       length,
                       isExpectingResponse,
                       null);
    }

    /**
     * Sends a request to the publisher of the given namespace, returning
     * a request token associated with that request.
     *
     * <p>Note that if the application does not want a response for this
     * request, we don't need to include the RequestToken in the payload
     * unnecessarily, so we return null.</p>
     *
     * <p>Note that clients directly pass a byte array to this method
     * to avoid creating unnecessary wrappers, the corresponding
     * allocation costs and the GC overhead. Also, we don't really
     * modify the contents of this array here. It can be safely
     * reused when this method returns.</p>
     *
     * @param namespace The namespace over which we are sending the request.
     * @param request   The request message payload to be sent.
     * @param offset    The offset of the first byte to be read from
     *                  the given request.
     * @param length    The number of valid bytes to send from the
     *                  given request.
     * @param segment   Security layer can add the details like MAC and IV.
     * @param isExpectingResponse Flag indicating whether the application
     *                            expects a response for this request.
     */
    protected RequestToken request(final String namespace,
                                   final byte[] request,
                                   final int offset,
                                   final int length,
                                   final boolean isExpectingResponse,
                                   Segment segment)
    {
        if ((namespace == null) || namespace.isEmpty()) {
            throw new IllegalArgumentException(
                "Attempt to send a message over null/empty namespace.");
        }

        RequestToken token = null;

        // Generate a token if the user expects a response back.
        if (isExpectingResponse) {
            token = RequestToken.getInstance(myFreeRequestId++, myClientId);
        }

        //
        // For now, we continue to synchronize on EventDispatcher
        // for request-response messages even if we are executing
        // sends in EventQueue thread. We should avoid this in future.
        //
        synchronized (myDispatcher) {

            // Get the SubscriberChannel used to send request message to
            // the publisher.
            SubscriberChannel sub =
                myNamespaceToSubscriberChannel.get(namespace);

            if (sub == null) {
                if (namespace.endsWith(WILDCARD_SUFFIX)) {
                    LOG.warning("Cannot send request messages over the regex "
                                + "namespace " + namespace);
                    return null;
                }

                createSubscriberChannel(namespace, false);
                sub = myNamespaceToSubscriberChannel.get(namespace);
            }

            MessageType msgType;

            if (isExpectingResponse) {
                msgType = sub.isDurable() ? MessageType.DURABLE_REQUEST :
                    MessageType.REQUEST;
            }
            else {
                msgType = sub.isDurable() ? MessageType.DURABLE_WRITE :
                    MessageType.WRITE;
            }

            ByteBuffer buf = copyRequestResponse(request,
                                                 offset,
                                                 length,
                                                 msgType,
                                                 token,
                                                 segment);

            if (SwiftProperties.isSendInEventQueueThreadEnabled()) {
                UserRequestEvent event = myUserRequestEventPool.getInstance();
                event.store(namespace, buf, token);
                myDispatcher.put(event);
            }
            else {
                if (isExpectingResponse) {
                    sub.sendRequestMessage(buf, token);
                }
                else {
                    sub.sendWriteMessage(buf);
                }
            }

            if (sub.isDurable() && isExpectingResponse) {
                myRequestTokenToDurableSubscriber.put(
                    token, (DurableSubscriberChannel) sub);
                mySubscriberRequestTokenList.add(token);
            }
        }

        return token;
    }

    /**
     * Responds to a request identified by the given request token.
     *
     * <p>Note that clients directly pass a byte array to this method
     * to avoid creating unnecessary wrappers, the corresponding
     * allocation costs and the GC overhead. Also, we don't really
     * modify the contents of this array here. It can be safely
     * reused when this method returns.</p>
     *
     * @param requestToken unique token to identify the request for
     *                     which response is being sent.
     * @param response the response message payload to be sent.
     * @param offset the offset of the first byte to be read from
     *                the response message.
     * @param length the number of valid bytes to send from the
     *                response message.
     */
    public void respond(final RequestToken requestToken,
                        final byte[] response,
                        final int offset,
                        final int length)
    {
        respond(requestToken, response, offset, length, null);
    }

    /**
     * Responds to a request identified by the given request token.
     *
     * <p>Note that clients directly pass a byte array to this method
     * to avoid creating unnecessary wrappers, the corresponding
     * allocation costs and the GC overhead. Also, we don't really
     * modify the contents of this array here. It can be safely
     * reused when this method returns.</p>
     *
     * @param requestToken unique token to identify the request for
     *                     which response is being sent.
     * @param response the response message payload to be sent.
     * @param offset the offset of the first byte to be read from
     *                the response message.
     * @param length the number of valid bytes to send from the
     *                response message.
     * @param segment Security layer can add the details like MAC and IV.
     */
    protected void respond(final RequestToken requestToken,
                           final byte[] response,
                           final int offset,
                           final int length,
                           final Segment segment)
    {
        //
        // For now, we continue to synchronize on EventDispatcher
        // for request-response messages even if we are putting
        // sends in EventQueue thread. We may want to avoid this
        // in future.
        //
        synchronized (myDispatcher) {

            DurablePublisherChannel pubCh =
                myRequestTokenToDurablePublisher.remove(requestToken);
            myPublisherRequestTokenList.remove(requestToken);
            final SwiftMessage responseMsg;

            if (pubCh != null) {

                ByteBuffer buf =
                    copyRequestResponse(response,
                                        offset,
                                        length,
                                        MessageType.DURABLE_RESPONSE,
                                        requestToken,
                                        segment);

                responseMsg = SwiftMessage.DurableResponse.getInstance(
                    buf, requestToken, pubCh.getSessionKey());
                mySwiftPublisherStats.incrementDurableResponseMsgsSent();
            }
            else {

                //
                // If the publisher is null, it means that the request
                // was received over a non-durable namespace and we should
                // send normal Response message.
                //
                // Note that publisher can be null if the application
                // dropped the request and so entry got garbage collected.
                // But, in that case, we wouldn't come here anyways since
                // the application wouldn't respond.
                //
                ByteBuffer buf =
                    copyRequestResponse(response,
                                        offset,
                                        length,
                                        MessageType.RESPONSE,
                                        requestToken,
                                        segment);

                responseMsg =
                    SwiftMessage.Response.getInstance(buf, requestToken);
                mySwiftPublisherStats.incrementResponseMsgsSent();
            }

            if (SwiftProperties.isSendInEventQueueThreadEnabled()) {
                UserResponseEvent event =
                    myUserResponseEventPool.getInstance();
                event.store(requestToken, responseMsg);
                myDispatcher.put(event);
            }
            else {
                myResponseChannel.respond(requestToken, responseMsg);
            }
        }
    }

    /**
     * Flushes all the publisher and subscriber channels on the given
     * namespace. The given attachment is delivered back to the
     * application after flushing is completed.
     *
     * @param namespace The namespace being flushed. If the namespace is null,
     *                  we flush all publishers and subscribers managed by
     *                  this SwiftClient.
     * @param reply The event that would be delivered back to the application
     *              when flushing on this namespace is completed.
     */
    public void flush(final String namespace, final Object reply)
    {
        if (mySwiftFlushCallback == null) {
            throw new IllegalStateException(
                "Attempt to flush without specifying the flush callback. "
                + "Please set SwiftFlushCallback before flushing SwiftClient.");
        }

        final Set<NamedChannel> channels = new HashSet<>();

        if (namespace == null) {
            channels.addAll(myNamespaceToPublisherChannel.values());
            channels.addAll(myNamespaceToSubscriberChannel.values());
        }
        else {
            PublisherChannel pubChannel =
                myNamespaceToPublisherChannel.get(namespace);

            if (pubChannel != null) {
                channels.add(pubChannel);
            }

            SubscriberChannel subChannel =
                myNamespaceToSubscriberChannel.get(namespace);

            if (subChannel != null) {
                channels.add(subChannel);
            }
        }

        // If there are no channels to be flushed, deliver the reply
        // immediately to the application.
        if (channels.isEmpty()) {
            mySwiftFlushCallback.onFlushDone(namespace, true, reply);
        }
        else {
            // We're going to schedule this to run on the EventDispatcher's
            // async queue, since otherwise we'll wind up potentially calling
            // back to the user on the same thread making this call.
            // That may be fine, but I could see it being confusing, so
            // I'd prefer to unroll the stack first.
            final Runnable task =
        	() -> {
                    synchronized (myDispatcher) {
                        //
                        // Note that if the upper layer calls flush() in blocking
                        // mode, it will not proceed till it receives FlushDoneEvent.
                        //
                        final SwiftFlusher flusher =
                            new SwiftFlusher(mySwiftFlushCallback,
                                             myTCPNetworkLayer,
                                             namespace,
                                             reply);

                        flusher.flush(channels);
                    }
                };

            myDispatcher.putRunnable(task);
        }
    }

    /**
     * Unpublishes the given namespace.
     *
     * <p>User can use this to free up the resources associated with publish
     * on a given namespace. Note that it is not strictly necessary to ever
     * call this since all namespaces will be unregistered as part of shutdown
     * process anyways. However, if user is no longer going to send on a given
     * namespace, it is good practice to unpublish() it.
     *
     * @param namespace The namespace to be unpublished.
     */
    public void unpublish(final String namespace)
    {
        if ((namespace == null) || namespace.isEmpty()) {
            throw new IllegalArgumentException(
                "Cannot unpublish an invalid namespace: " + namespace);
        }

        if (SwiftProperties.isSendInEventQueueThreadEnabled()) {
            UserPublishEvent e = myUserPublishEventPool.getInstance();
            e.store(namespace, false);
            myDispatcher.put(e);
        }
        else {
            synchronized (myDispatcher) {
                deletePublisherChannel(namespace);
            }
        }
    }

    /**
     * Unsubscribes to the given namespace.
     *
     * @param namespace The namespace to be unsubscribed.
     */
    public void unsubscribe(final String namespace)
    {
        if ((namespace == null) || namespace.isEmpty()) {
            throw new IllegalArgumentException(
                "Cannot unsubscribe an invalid namespace: " + namespace);
        }

        if (SwiftProperties.isSendInEventQueueThreadEnabled()) {
            UserSubscribeEvent e = myUserSubscribeEventPool.getInstance();
            e.store(namespace, false);
            myDispatcher.put(e);
        }
        else {
            synchronized (myDispatcher) {

                // If we want to reuse the receiver channels instead of
                // deleting them when we unsubscribe, disable subscription
                // for the receiver channel and use the same channel to
                // send requests to the publisher.
                if (SwiftProperties.isReuseReceiverChannel()
                    && !namespace.endsWith(WILDCARD_SUFFIX))
                {
                    SubscriberChannel sub =
                        myNamespaceToSubscriberChannel.get(namespace);

                    if (sub != null) {
                        sub.disableSubscription();
                    }
                }
                else {
                    deleteSubscriberChannel(namespace);
                }
            }
        }
    }

    /**
     * Returns the {@link DurableSwiftAdapter} instance that provides
     * utilities for certain durable SWIFT services.
     *
     * <p>Note that this method can return null if durable services are
     * not enabled in SWIFT.</p>
     */
    public DurableSwiftAdapter getDurableSwiftAdapter()
    {
        return myDurableSwiftAdapter;
    }

    /**
     * Returns the SwiftStatsComputer used to compute interval/cumulative
     * SWIFT stats.
     */
    public SwiftStatsComputer getSwiftStatsComputer()
    {
        return mySwiftStatsComputer;
    }

    /**
     * Sets the callback that should process received messages in the
     * SWIFT EventDispatcher thread. Currently, messages received
     * over durable channels are dispatched to this callback since
     * they are processed in the EventQueue thread.
     */
    public void setSwiftEventQueueCallback(SwiftEventQueueCallback callback)
    {
        mySwiftEventQueueCallback = callback;
    }

    /**
     * Sets the callback for handling received messages directly in
     * the SWIFT I/O threads. Only data, request and response messages
     * received over non-durable channels are dispatched to this
     * callback.
     */
    public void setSwiftReceiveCallback(SwiftReceiveCallback callback)
    {
        mySwiftReceiveCallback = callback;
    }

    /**
     * Sets the callback for handling flush related notifications received
     * from SWIFT after {@link #flush(String, Object)} has been invoked.
     */
    public void setSwiftFlushCallback(SwiftFlushCallback callback)
    {
        mySwiftFlushCallback = callback;
    }

    /**
     * Sets the callback that should be receiving all namespace
     * status change notifications.
     */
    public void setSwiftNamespaceStatusCallback(
        SwiftNamespaceStatusCallback callback)
    {
        myNamespaceStatusCallback = callback;
    }

    /**
     * Sets the specified callback that processes the sharp server information
     * corresponding to a given resolver domain.
     *
     * @param callback The specified callback.
     */
    public void setResolverSharpServerInfoCallback(
        ResolverSharpServerInfoCallback callback)
    {
        myResolverSharpServerInfoCallback = callback;
    }

    /**
     * Copies the given data message contents into a new ByteBuffer and
     * returns the same. This is required so that this byte array can be
     * safely reused by the user.
     *
     * @param data       The data message bytes to be sent.
     * @param offset     The offset of the first byte to be read from
     *                   the given data message.
     * @param length     The number of valid bytes to send from the
     *                   given message.
     * @param isDurable  Flag indicating if the given message is being sent
     *                   over a durable channel.
     * @return The ByteBuffer to be sent.
     */
    protected ByteBuffer copyData(byte[] data,
                                  final int offset,
                                  final int length,
                                  boolean isDurable,
                                  Segment segment)
    {
        int hdrSize = 0;

        if (isDurable) {
            hdrSize = SwiftMessage.DurableData.getSerializedLengthWithoutBuffer();
        }
        else {
            hdrSize = SwiftMessage.Data.getSerializedLengthWithoutBuffer();
        }

        hdrSize += NetworkLayer.MAX_NETWORK_LAYER_HEADER_LENGTH;

        // This buffer is dedicated storage for the message and the channel,
        // it should not be re-used for any other purpose till it is released.
        int sigLength = 0;
        if (segment != null) {
            sigLength = segment.getSize();
        }
        ByteBuffer buf = SwiftByteBufferPool.shared().getInstance(hdrSize + sigLength + length);

        buf.position(hdrSize);
        if (segment != null) {
            segment.writeTo(buf);
        }
        buf.put(data, offset, length);
        buf.flip();

        // XXX Move the position to where the serialized data starts.
        // This is a hack to work around the fact that downstream
        // code currently has no other way to determine this reliably.
        buf.position(hdrSize);

        return buf;
    }

    /**
     * Copies the data message contents into a ByteBuffer and returns
     * the same. We copy this so that the byte array can be safely
     * reused by the caller.
     *
     * @param message the request or response message bytes to be sent.
     * @param offset  the offset of the first byte to be read from
     *                the given data message.
     * @param length  the number of valid bytes to send from the
     *                given message.
     * @param type    the actual SWIFT message type to be sent.
     * @param token   The associated RequestToken object.
     * @return The ByteBuffer to be sent.
     */
    private ByteBuffer copyRequestResponse(byte[] message,
                                           final int offset,
                                           final int length,
                                           MessageType type,
                                           RequestToken token,
                                           Segment segment)
    {
        // Note that Serialized length would be different depending on the
        // message type.
        int hdrSize = 0;

        switch (type) {
        case REQUEST:
            hdrSize = SwiftMessage.Request.getSerializedLengthWithoutBuffer(token);
            break;
        case WRITE:
            hdrSize = SwiftMessage.Write.getSerializedLengthWithoutBuffer();
            break;
        case RESPONSE:
            hdrSize = SwiftMessage.Response.getSerializedLengthWithoutBuffer(token);
            break;
        case DURABLE_REQUEST:
            hdrSize = SwiftMessage.DurableRequest.getSerializedLengthWithoutBuffer(token);
            break;
        case DURABLE_WRITE:
            hdrSize = SwiftMessage.DurableWrite.getSerializedLengthWithoutBuffer();
            break;
        case DURABLE_RESPONSE:
            hdrSize = SwiftMessage.DurableResponse.getSerializedLengthWithoutBuffer(token);
            break;
        default:
            throw new IllegalArgumentException(
                "Invalid message type : " + type);
        }

        hdrSize += NetworkLayer.MAX_NETWORK_LAYER_HEADER_LENGTH;

        // This buffer is dedicated storage for the message and the channel,
        // it should not be re-used for any other purpose
        int segmentLength = 0;
        if (segment != null) {
            segmentLength = segment.getSize();
        }
        ByteBuffer buf = SwiftByteBufferPool.shared()
                                            .getInstance(
                                                hdrSize + segmentLength + length);

        buf.position(hdrSize);
        if (segment != null) {
            segment.writeTo(buf);
        }
        buf.put(message, offset, length);
        buf.flip();

        // XXX Move the position to where the serialized data starts.
        // This is a hack to work around the fact that downstream
        // code currently has no other way to determine this reliably.
        buf.position(hdrSize);

        return buf;
    }

    /**
     * Gets the ResolverClient instance to use to resolve the given
     * namespace. This ResolverClient is used to communicate with the
     * corresponding domain resolver. If no ResolverClient presently
     * exists for this namespace's domain, this method creates a new
     * one and initializes its connection with the corresponding
     * domain resolver.
     *
     * @param fullNamespace the namespace that is to be resolved.
     * @return the ResolverClient which is to be used to resolve
     *         the given namespace.
     */
    private ResolverClient getResolverClient(String fullNamespace)
    {
        String domainStr = getResolverDomainName(fullNamespace);

        if ((domainStr == null) || domainStr.isEmpty()) {
            throw new IllegalArgumentException(
                "Invalid domain name: " + domainStr
                + " in namespace " + fullNamespace);
        }

        ResolverClient rc = myDomainToResolverClient.get(domainStr);

        if (rc == null) {
            rc = ResolverClient.createResolverClient(
                myDispatcher,
                myTCPNetworkLayer,
                myMulticastNetworkLayer,
                domainStr,
                myRootResolver,
                myHbScheduler,
                myClientId,
                myReceivingChannelRegistry,
                mySwiftReceiveCallback,
                mySwiftEventQueueCallback,
                myNamespaceStatusCallback,
                false);

            rc.connect();
            myDomainToResolverClient.put(domainStr, rc);
        }

        return rc;
    }

    /**
     * Gets the Swift resolver domain corresponding to the specified
     * client namespace.
     *
     * @param namespace the specified client specific namespace.
     * @return the swift resolver domain name extracted from the
     *         specified namespace.
     */
    private String getResolverDomainName(String namespace)
    {
        // TODO: Make this more efficient. Note that we currently
        // do the parsing assuming that the resolvers are running on
        // /rsv/<domain-name>/ kind of namespaces.

        // Extract the domain name out of the full namespace.
        // Domain name is between two '/' characters.
        // We should try to improve this scheme.
        int startSlash = namespace.indexOf('/', 0);
        int middleSlash = namespace.indexOf('/', startSlash + 1);
        int endSlash = namespace.indexOf('/', middleSlash + 1);

        return namespace.substring(middleSlash + 1, endSlash);
    }

    /**
     * Gets the PublisherChannel to be used for sending over the specified
     * namespace. If there is no already existing publisher for this
     * namespace, this method creates one and returns.
     *
     * @param namespace the namespace for which we need the publisher channel.
     * @return the PublisherChannel corresponding to the given namespace.
     */
    protected PublisherChannel getPublisherChannel(String namespace)
    {
        PublisherChannel pubCh = myNamespaceToPublisherChannel.get(namespace);

        if (pubCh == null) {
            synchronized (myDispatcher) {
                pubCh = getResolverClient(namespace).
                    instantiatePublisherChannel(namespace);
            }
            myNamespaceToPublisherChannel.put(namespace, pubCh);
        }

        return pubCh;
    }

    /**
     * Check if we are publishing on the given namespace.
     *
     * @param namespace The namespace which needs to be checked.
     * @return True if we are publishing on this namespace, false otherwise.
     */
    protected boolean isPublishing(final String namespace)
    {
        return myNamespaceToPublisherChannel.containsKey(namespace);
    }

    /**
     * Creates a SubscriberChannel for the given namespace and registers
     * it with the corresponding ResolverClient.
     *
     * @param namespace The namespace to which we want to subscribe.
     * @param shouldSubscribe Flag to indicate if the subscriber has to
     *                        subscribe to the given namespace or is just
     *                        used to send requests to the publisher on that
     *                        namespace.
     */
    private void createSubscriberChannel(String namespace,
                                         boolean shouldSubscribe)
    {
        if (namespace.endsWith(WILDCARD_SUFFIX)) {
            String regex = constructWildcardPattern(namespace);
            getResolverClient(regex).instantiateRegexChannel(regex);
        }
        else {
            SubscriberChannel subChannel =
                myNamespaceToSubscriberChannel.get(namespace);

            if (subChannel == null) {

                subChannel = getResolverClient(namespace)
                    .instantiateSubscriberChannel(namespace,
                                                  shouldSubscribe);
                myNamespaceToSubscriberChannel.put(namespace, subChannel);
            }
            //
            // If there is a subscriber already which has not yet subscribed
            // but is being used to send requests to the publisher, we enable
            // subscription for this existing subscriber.
            //
            else if (!subChannel.isSubscribed() && shouldSubscribe) {
                getResolverClient(namespace).enableSubscription(subChannel);
            }
        }
    }

    /**
     * Deletes the publisher channel associated with the given namespace and
     * frees up all related resources.
     *
     * @param namespace the namespace for which the publisher channel has to
     *                   be deleted.
     */
    private void deletePublisherChannel(String namespace)
    {
        PublisherChannel srcCh = myNamespaceToPublisherChannel.remove(namespace);

        if (srcCh != null) {
            getResolverClient(namespace).deleteChannel(srcCh);
        }
    }

    /**
     * Deletes the SubscriberChannel for the given namespace.
     *
     * @param namespace The namespace for which the SubscriberChannel
     *                  has to be deleted.
     */
    private void deleteSubscriberChannel(String namespace)
    {
        if (namespace.endsWith(WILDCARD_SUFFIX)) {
            namespace = constructWildcardPattern(namespace);
        }

        myNamespaceToSubscriberChannel.remove(namespace);
        getResolverClient(namespace).unsubscribe(namespace);
    }

    /**
     * Constructs a Swift's wildcard pattern namespace for the given
     * regex namespace.
     *
     * @param namespace The regex namespace which need to be converted to
     *                  Swift's wildcard pattern string.
     * @return Swift's wild card pattern string.
     */
    private String constructWildcardPattern(String namespace)
    {
        int index = namespace.indexOf(WILDCARD_SUFFIX);

        if (index == -1) {
            throw new IllegalArgumentException(
                "Illegal regex namespace '" + namespace + "'");
        }

        return namespace.substring(0, index) + "/.*";
    }

    /**
     * Handles a SwiftMessage delivered by the EventDispatcher.
     *
     * @param msg The given SwiftMessage.
     * @return true if this message was processed by this EventReceiver,
     *         false in case it was not processed here and is intended
     *         for other EventReceivers.
     */
    private boolean handleSwiftMessage(SwiftMessage msg)
    {
        //
        // TODO: We should perhaps avoid too many instanceof checks
        // especially instanceof SwiftMessage check here since
        // such instanceof checks on interface or abstract types
        // could be expensive.
        //
        if ((msg instanceof SwiftMessage.DurableData) ||
            (msg instanceof SwiftMessage.RetransmissionResponse) ||
            (msg instanceof SwiftMessage.RetransmissionFailedResponse) ||
            (msg instanceof SwiftMessage.Heartbeat))
        {
            DurableSubscriberChannel sub =
                (DurableSubscriberChannel) msg.getChannel();
            sub.receive(msg);
            return true;
        }

        if (msg instanceof SwiftMessage.DurableResponse) {

            SwiftMessage.DurableResponse response =
                (SwiftMessage.DurableResponse) msg;

            DurableSubscriberChannel subCh =
                myRequestTokenToDurableSubscriber.get(
                    response.getRequestToken());

            if (subCh != null) {
                subCh.receive(response);
            }
            myRequestTokenToDurableSubscriber.remove(
                response.getRequestToken());
            mySubscriberRequestTokenList.remove(response.getRequestToken());
            return true;
        }

        if (msg instanceof SwiftMessage.DurableRequest) {

            DurablePublisherChannel pubCh =
                (DurablePublisherChannel) msg.getChannel();

            SwiftMessage.DurableRequest request =
                (SwiftMessage.DurableRequest) msg;

            //
            // Add a mapping from the RequestToken to the
            // DurablePublisherChannel so that we can lookup
            // the session key information from the publisher
            // while responding to this request.
            //
            myRequestTokenToDurablePublisher.put(request.getRequestToken(),
                                                 pubCh);
            myPublisherRequestTokenList.add(request.getRequestToken());
            pubCh.handleRequestMessage(request);
            return true;
        }

        if (msg instanceof SwiftMessage.DurableWrite) {
            DurablePublisherChannel pub =
                (DurablePublisherChannel) msg.getChannel();

            pub.handleWriteMessage((SwiftMessage.DurableWrite) msg);
            return true;
        }

        if ((msg instanceof SwiftMessage.RetransmissionRequest) ||
            (msg instanceof SwiftMessage.TransmissionAck))
        {
            DurablePublisherChannel pub =
                (DurablePublisherChannel) msg.getChannel();

            pub.handleControlMessage(msg);
            return true;
        }

        if (msg instanceof SwiftMessage.SnapshotLocationServerInfo) {

            final SwiftMessage.SnapshotLocationServerInfo
                snapshotLocationServerInfo =
                    (SwiftMessage.SnapshotLocationServerInfo) msg;

            final String domain = snapshotLocationServerInfo.getDomain();
            final InetSocketAddress snapshotLocationServerAddr =
                snapshotLocationServerInfo.getSnapshotLocationServerAddress();

            if (myResolverSharpServerInfoCallback != null) {
                myResolverSharpServerInfoCallback
                    .onReceiveResolverSharpServerInfo(
                        domain, snapshotLocationServerAddr);
            }

            return true;
        }

        if (msg instanceof SwiftMessage.NotifySnapshotLocationServerInfo) {

            SwiftMessage.NotifySnapshotLocationServerInfo
                snapshotLocationServerInfo =
                    (SwiftMessage.NotifySnapshotLocationServerInfo) msg;

            final Map<String, InetSocketAddress> snapshotLocationServerInfoMap =
                snapshotLocationServerInfo.getSnapshotLocationServerAddressMap();

            if (myResolverSharpServerInfoCallback != null) {

                for (Map.Entry<String, InetSocketAddress> entry :
                    snapshotLocationServerInfoMap.entrySet())
                {
                    myResolverSharpServerInfoCallback
                        .onReceiveResolverSharpServerInfo(
                            entry.getKey(), entry.getValue());
                }
            }

            return true;
        }

        return false;
    }

    /**
     * Handles any SwiftTimerEvent delivered by the EventDispatcher.
     *
     * @param timerEvent The given SwiftTimerEvent.
     */
    private void handleSwiftTimerEvent(SwiftTimerEvent timerEvent)
    {
        // If this event that has been cancelled, then simply drop the event.
        if (timerEvent.isCancelled()) {

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.finest("Dropping cancelled event of type "
                           + timerEvent.getClass().getSimpleName());
            }
            return;
        }

        if (timerEvent instanceof SelfAckEvent) {
            SelfAckEvent ack = (SelfAckEvent) timerEvent;
            String namespace = ack.getNamespace();

            DurablePublisherChannel pub = (DurablePublisherChannel)
                myNamespaceToPublisherChannel.get(namespace);

            if (pub != null) {
                pub.selfAckCallback();
            }

            // Release this SelfAckEvent to pool.
            ack.releaseInstance();
        }
        else if (timerEvent instanceof SendHeartbeatEvent) {
            SendHeartbeatEvent event = (SendHeartbeatEvent) timerEvent;
            String namespace = event.getNamespace();

            DurablePublisherChannel pub = (DurablePublisherChannel)
                myNamespaceToPublisherChannel.get(namespace);

            if (pub != null) {
                pub.receiveHeartbeatCallback();
            }
        }
        else if (timerEvent instanceof CheckRetransmissionEvent) {

            CheckRetransmissionEvent event = (CheckRetransmissionEvent) timerEvent;
            DurableSubscriberChannel sub = (DurableSubscriberChannel)
                myNamespaceToSubscriberChannel.get(event.getNamespace());

            if (sub != null) {
                sub.receiveCheckRetransmissionEvent(event);
            }

            // Release this CheckRetransmissionEvent to pool.
            event.releaseInstance();
        }
        else if (timerEvent instanceof CheckHeartbeatEvent) {
            CheckHeartbeatEvent event = (CheckHeartbeatEvent) timerEvent;

            DurableSubscriberChannel sub = (DurableSubscriberChannel)
                myNamespaceToSubscriberChannel.get(event.getNamespace());

            if (sub != null) {
                sub.receiveCheckHeartbeatEvent(event);
            }
        }
        else if (timerEvent instanceof CheckDurableRegistrationEvent) {
            CheckDurableRegistrationEvent event =
                (CheckDurableRegistrationEvent) timerEvent;

            DurablePublisherChannel pub = (DurablePublisherChannel)
                myNamespaceToPublisherChannel.get(event.getNamespace());

            if (pub != null) {
                pub.checkDurableRegistration(
                    event, getResolverClient(event.getNamespace()));
            }
        }
    }

    /**
     * Handler invoked by EventDispatcher.
     *
     * @param obj the dispatched object.
     */
    @Override
    public void handle(Object obj)
    {
        if (obj instanceof UserEvent) {
            UserEvent event = (UserEvent) obj;
            event.run();
            event.releaseToPool();
        }
        else if (obj instanceof SwiftMessage) {

            SwiftMessage msg = (SwiftMessage) obj;

            if (handleSwiftMessage(msg)) {
                // Release to the pool if this message has been
                // processed here.
                msg.releaseInstance();
            }
        }
        else if (obj instanceof SwiftTimerEvent) {
            handleSwiftTimerEvent((SwiftTimerEvent) obj);
        }
        else if (obj instanceof TCPNetworkLayerFlushDoneEvent) {
            TCPNetworkLayerFlushDoneEvent event =
                (TCPNetworkLayerFlushDoneEvent) obj;

            event.getFlusher().networkLayerFlushed(true);
        }
    }

    /**
     * Get the {@link EventDispatcher} instance.
     *
     * @return The {@link EventDispatcher} instance.
     */
    protected final EventDispatcher getDispatcher()
    {
        return myDispatcher;
    }

    /**
     * Registers the required MBeans with the MBeanServer.
     */
    private void registerMBeans()
    {
        try {
            DPlatformMBeanServer.registerMBean(new NamespaceInfoDMBeanImpl());

            // Register the SONAR MBeans if we are configured to expose them.
            if (SwiftProperties.isExposeMBeansToSonar()) {

                DPlatformMBeanServer.registerMBean(
                    new PublisherStats(mySwiftStatsComputer));

                DPlatformMBeanServer.registerMBean(
                    new SubscriberStats(mySwiftStatsComputer));

                DPlatformMBeanServer.registerMBean(
                    new QueueSizeStats(mySwiftStatsComputer));
            }
        }
        catch (NotCompliantMBeanException e) {
            throw new RuntimeException("MBean is not JMX compliant.", e);
        }
    }

    /**
     * Returns durable publisher namespace corresponding to the given token.
     */
    protected String getPublisherNamespace(RequestToken requestToken)
    {
        DurablePublisherChannel pubCh = myRequestTokenToDurablePublisher.get(requestToken);
        if (pubCh != null) {
            return pubCh.getNamespace();
        }
        return null;
    }

    /**
     * Returns durable subscriber namespace corresponding to the given token.
     */
    protected String getSubscriberNamespace(RequestToken requestToken)
    {
        DurableSubscriberChannel subscriberChannel =
            myRequestTokenToDurableSubscriber.get(requestToken);
        if (subscriberChannel != null) {
            return subscriberChannel.getNamespace();
        }
        return null;
    }

    /**
     * Implementation of {@link DurableSwiftAdapter} that provides
     * certain utility methods for users of Durable SWIFT services.
     */
    private class DurableSwiftAdapterImpl implements DurableSwiftAdapter
    {
        /**
         * {@inheritDoc}
         */
        @Override
        public void ackTransmission(final String namespace,
                                    final int messageNum)
        {
            if (SwiftProperties.isSendInEventQueueThreadEnabled()) {

                myDispatcher.put(new UserEvent() {
                    @Override
                    public void run()
                    {
                        ackTransmissionNow(namespace, messageNum);
                    }
                });
            }
            else {
                synchronized (myDispatcher) {
                    ackTransmissionNow(namespace, messageNum);
                }
            }
        }

        /**
         * Sends acknowledgement for the transmissions up to the given
         * message number on the specified namespace. Note that this should
         * be called under the EventDispatcher lock to ensure thread safety.
         *
         * @param namespace  The namespace on which we want to acknowledge the
         *                   transmissions.
         * @param messageNum The message number up to which we are acknowledging
         *                   the receipt of messages.
         */
        private void ackTransmissionNow(final String namespace,
                                        final int messageNum)
        {
            SubscriberChannel sub =
                myNamespaceToSubscriberChannel.get(namespace);

            if ((sub == null) || !sub.isDurable()) {
                LOG.warning(
                    "Ignoring attempt to acknowledge transmissions on"
                    + " namespace " + namespace
                    + " since there is no durable subscriber.");
                return;
            }

            ((DurableSubscriberChannel) sub).ackTransmission(messageNum);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void assertAndAckMsgNum(final String namespace,
                                       final int messageNum)
        {
            if (SwiftProperties.isSendInEventQueueThreadEnabled()) {

                myDispatcher.put(new UserEvent() {
                    @Override
                    public void run()
                    {
                        assertAndAckMsgNumNow(namespace, messageNum);
                    }
                });
            }
            else {
                synchronized (myDispatcher) {
                    assertAndAckMsgNumNow(namespace, messageNum);
                }
            }
        }

        /**
         * Asserts that the publisher has sent messages at least till the
         * given message number for the specified durable namespace. This
         * method also acknowledges the receipt of messages till given
         * message number.
         *
         * <p>Note that this should be called under the EventDispatcher lock
         * to ensure thread safety.
         *
         * @param namespace  The namespace for which user wants to assert and
         *                   ack highest message number.
         * @param messageNum The message number up to which we want to assert and
         *                   acknowledge publisher's transmissions.
         */
        private void assertAndAckMsgNumNow(final String namespace,
                                           final int messageNum)
        {
            PublisherChannel pub =
                myNamespaceToPublisherChannel.get(namespace);

            if ((pub == null) || !pub.isDurable()) {
                LOG.warning(
                    "Ignoring attempt to assert and acknowledge"
                    + " transmissions on namespace " + namespace
                    + " since there is no durable publisher.");
                return;
            }

            ((DurablePublisherChannel) pub)
                .assertAndAckMessageNum(messageNum);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void replayAllMessagesFromLogs(final String namespace)
        {
            if (SwiftProperties.isSendInEventQueueThreadEnabled()) {
                myDispatcher.put(new UserEvent() {
                    @Override
                    public void run()
                    {
                        replayAllMessagesFromLogsNow(namespace);
                    }
                });
            }
            else {
                synchronized (myDispatcher) {
                    replayAllMessagesFromLogsNow(namespace);
                }
            }
        }

        /**
         * Replays all the messages from publisher logs for the specified
         * namespace.
         *
         * <p>Note that this is called under the EventDispatcher lock to
         * ensure thread safety.
         *
         * @param namespace The namespace on which the publisher should replay
         *                  all messages from its logs.
         */
        private void replayAllMessagesFromLogsNow(String namespace)
        {
            PublisherChannel pub =
                myNamespaceToPublisherChannel.get(namespace);

            if ((pub == null) || !pub.isDurable()) {
                LOG.warning(
                    "Ignoring the attempt to replay all messages from logs"
                    + " for the namespace " + namespace
                    + " since there is no durable publisher.");
                return;
            }

            ((DurablePublisherChannel) pub).replayMessages(
                SequenceNum.NULL, SequenceNum.MOST_RECENT);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void replayMostRecentMessage(final String namespace)
        {
            if (SwiftProperties.isSendInEventQueueThreadEnabled()) {
                myDispatcher.put(new UserEvent() {
                    @Override
                    public void run()
                    {
                        replayMostRecentMessageNow(namespace);
                    }
                });
            }
            else {
                synchronized (myDispatcher) {
                    replayMostRecentMessageNow(namespace);
                }
            }
        }

        /**
         * Replays the most recently transmitted message for the specified
         * durable namespace.
         *
         * <p>Note that this is called under the EventDispatcher lock to
         * ensure thread safety.
         *
         * @param namespace The namespace on which the publisher should replay
         *                  its most recent message.
         */
        private void replayMostRecentMessageNow(String namespace)
        {
            PublisherChannel pub =
                myNamespaceToPublisherChannel.get(namespace);

            if ((pub == null) || !pub.isDurable()) {
                LOG.warning(
                    "Ignoring the attempt to replay most recent message"
                    + " for the namespace " + namespace
                    + " since there is no durable publisher.");
                return;
            }

            ((DurablePublisherChannel) pub).replayMessages(
                SequenceNum.MOST_RECENT, SequenceNum.MOST_RECENT);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void requestMostRecentMessage(final String namespace)
        {
            if (SwiftProperties.isSendInEventQueueThreadEnabled()) {
                myDispatcher.put(new UserEvent() {
                    @Override
                    public void run()
                    {
                        requestMostRecentMessageNow(namespace);
                    }
                });
            }
            else {
                synchronized (myDispatcher) {
                    requestMostRecentMessageNow(namespace);
                }
            }
        }

        /**
         * Requests retransmission of the most recent message from publisher
         * on the given namespace.
         *
         * <p>Note that this is called under the EventDispatcher lock to
         * ensure thread safety.
         *
         * @param namespace The namespace for which the most recent message
         *                  is to be requested.
         */
        private void requestMostRecentMessageNow(final String namespace)
        {
            // Get the SubscriberChannel used to send request message to
            // the publisher.
            SubscriberChannel sub =
                myNamespaceToSubscriberChannel.get(namespace);

            if ((sub == null) || !sub.isDurable()) {
                LOG.warning(
                    "Not sending retransmission request for most recent"
                    + " message on namespace " + namespace
                    + " since there is no durable subscriber.");
                return;
            }

            ((DurableSubscriberChannel) sub).sendRetransmissionRequest(
                SequenceNum.MOST_RECENT, SequenceNum.MOST_RECENT);
        }
    }

    /**
     * Helper class to flatten namespace information into a table.
     */
    public static class NamespaceInfo implements Serializable
    {
        private static final long serialVersionUID = 1L;

        /**
         * List of column names to be displayed in the table.
         */
        public static final List<String> NAMESPACE_TABLE_COLUMNS =
            Collections.unmodifiableList(
                Arrays.asList("Namespace", "Published", "Subscribed",
                              "Durable", "ChannelId", "TransportType",
                              "MulticastAddress"));

        /**
         * The namespace.
         */
        private final String myNamespace;

        /**
         * Flag to indicate whether the given namespace has been published.
         */
        private final boolean myIsPublished;

        /**
         * Flag to indicate whether the given namespace has been subscribed.
         */
        private final boolean myIsSubscribed;

        /**
         * Flag to indicate whether the given namespace is durable.
         */
        private final boolean myIsDurable;

        /**
         * ChannelId assigned to a given namespace.
         */
        private final String myChannelId;

        /**
         * The transport type configured for the given namespace.
         */
        private final String myTransportType;

        /**
         * Multicast Address being used for the given namespace.
         */
        private final String myMulticastAddress;

        /**
         * Constructor.
         *
         * @param namespace The given namespace.
         * @param isPublished Flag to indicate whether the given namespace is
         *                    published.
         * @param isSubscribed Flag to indicate whether the given namespace
         *                     has been subscribed.
         * @param isDurable Flag to indicate whether the given namespace is
         *                  durable.
         * @param channelId ChannelId assigned to the given namespace.
         * @param transportType The default transport type being used.
         * @param mcastAddress The multicast address being used for the
         *                     given namespace.
         */
        public NamespaceInfo(final String namespace,
                             final boolean isPublished,
                             final boolean isSubscribed,
                             final boolean isDurable,
                             final String channelId,
                             final String transportType,
                             final String mcastAddress)
        {
            myNamespace = namespace;
            myIsPublished = isPublished;
            myIsSubscribed = isSubscribed;
            myIsDurable = isDurable;
            myChannelId = channelId;
            myTransportType = transportType;
            myMulticastAddress = mcastAddress;
        }

        /**
         * Returns the namespace to be exposed.
         */
        public String getNamespace()
        {
            return myNamespace;
        }

        /**
         * Returns the flag indicating whether the namespace has been published.
         */
        public boolean isPublished()
        {
            return myIsPublished;
        }

        /**
         * Returns the flag indicating whether the namespace has been
         * subscribed.
         */
        public boolean isSubscribed()
        {
            return myIsSubscribed;
        }

        /**
         * Returns the flag indicating whether the given namespace is durable.
         */
        public boolean isDurable()
        {
            return myIsDurable;
        }

        /**
         * Returns the ChannelId assigned to the given namespace.
         */
        public String getChannelId()
        {
            return myChannelId;
        }

        /**
         * Returns the transport type (TCP or MCAST) being used for the
         * given namespace.
         */
        public String getTransportType()
        {
            return myTransportType;
        }

        /**
         * Returns the multicast address over which the given namespace
         * is being published.
         */
        public String getMulticastAddress()
        {
            return myMulticastAddress;
        }
    }

    /**
     * DMBean interface to expose namespace related state like ChannelId,
     * transport type, multicast address and list of publishers/subscribers
     * for a given namespace.
     */
    public interface NamespaceInfoDMBean
    {
        /**
         * Gets the table with information about all the namespaces
         * being managed by this SwiftClient.
         */
        Set<NamespaceInfo> getNamespaceInfoTable();

        /**
         * Gets the column names to be displayed in the table.
         */
        List<String> getNamespaceInfoTableColumnNames();

        /**
         * Gets the list of publishers on a given namespace.
         *
         * @param namespace The given namespace for which we want to lookup
         *                  the list of publishers.
         */
        String getPublishers(String namespace);

        /**
         * Gets the list of subscribers for a given namespace.
         *
         * @param namespace The given namespace for which we want to lookup
         *                  the list of subscribers.
         */
        String getSubscribers(String namespace);

        /**
         * Returns the ClientId.
         */
        String getClientId();
    }

    /**
     * DMBean implementation to expose namespace related state.
     */
    public class NamespaceInfoDMBeanImpl extends StandardMBean
        implements NamespaceInfoDMBean
    {
        /**
         * The string used to indicate that there are no publishers or
         * subscribers on a particular namespace.
         */
        private static final String NONE = "None";

        /**
         * Constructor.
         *
         * @throws NotCompliantMBeanException if the MBean is not JMX compliant.
         */
        public NamespaceInfoDMBeanImpl() throws NotCompliantMBeanException
        {
            super(NamespaceInfoDMBean.class);
        }

        /**
         * Collects the namespace state information. Note that all the
         * collections support concurrent access, so this method is
         * thread-safe.
         */
        @Override
        public Set<NamespaceInfo> getNamespaceInfoTable()
        {
            Set<NamespaceInfo> table = new HashSet<>();

            for (Map.Entry<String, PublisherChannel> entry :
                 myNamespaceToPublisherChannel.entrySet())
            {
                final String namespace = entry.getKey();
                final PublisherChannel pubCh = entry.getValue();
                final boolean isDurable = pubCh.isDurable();

                final String transportType =
                    pubCh.getTransportType().toString();

                String multicastAddress = null;
                if (pubCh.getTransportType() == TransportType.MULTICAST) {
                    multicastAddress =
                        SwiftConfig.getConfig(namespace).getMulticastAddress();
                }

                String channelId = null;
                if (pubCh.getChannelId() != null) {
                    channelId = pubCh.getChannelId().toString();
                }

                final boolean isSubscribed =
                    myNamespaceToSubscriberChannel.containsKey(namespace);

                table.add(new NamespaceInfo(namespace,
                                            true,
                                            isSubscribed,
                                            isDurable,
                                            channelId,
                                            transportType,
                                            multicastAddress));
            }

            for (Map.Entry<String, SubscriberChannel> entry :
                 myNamespaceToSubscriberChannel.entrySet())
            {
                final String namespace = entry.getKey();

                //
                // If the application is publishing as well as subscribing
                // to a namespace, we only want to show one entry for this
                // namespace in the table.
                //
                if (isPublishing(namespace)) {
                    continue;
                }

                final SubscriberChannel subCh = entry.getValue();
                final boolean isDurable = subCh.isDurable();

                String channelId = null;
                if (subCh.getChannelId() != null) {
                    channelId = subCh.getChannelId().toString();
                }

                String transportType = null;
                String multicastAddress = null;

                if (subCh.getTransportType() != null) {
                    transportType = subCh.getTransportType().toString();

                    if (subCh.getTransportType() == TransportType.MULTICAST) {
                        multicastAddress =
                            SwiftConfig.getConfig(namespace).
                                getMulticastAddress();
                    }
                }

                table.add(new NamespaceInfo(namespace,
                                            false,
                                            true,
                                            isDurable,
                                            channelId,
                                            transportType,
                                            multicastAddress));
            }

            return table;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public List<String> getNamespaceInfoTableColumnNames()
        {
            return NamespaceInfo.NAMESPACE_TABLE_COLUMNS;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public String getSubscribers(String namespace)
        {
            PublisherChannel pubCh =
                myNamespaceToPublisherChannel.get(namespace);

            if ((pubCh != null) && (pubCh.getTcpNetworkChannel() != null)) {
                Set<ClientId> subscribers =
                    pubCh.getTcpNetworkChannel().getRemotePeers();

                if (!subscribers.isEmpty()) {
                    return subscribers.toString();
                }
            }

            return NONE;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public String getPublishers(String namespace)
        {
            SubscriberChannel subCh =
                myNamespaceToSubscriberChannel.get(namespace);

            if ((subCh != null) && (subCh.getTcpNetworkChannel() != null)) {
                Set<ClientId> publishers =
                    subCh.getTcpNetworkChannel().getRemotePeers();

                if (!publishers.isEmpty()) {
                    return publishers.toString();
                }
            }

            return NONE;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public String getClientId()
        {
            return myClientId.toString();
        }
    }

}
