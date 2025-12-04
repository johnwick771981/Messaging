

package johnwick771981.smart.swift;

import static johnwick771981.smart.swift.NamedChannelDatabase.TransportType.MULTICAST;
import static johnwick771981.smart.swift.NamedChannelDatabase.TransportType.TCP;

import johnwick771981.common.svcdirector.Service;
import johnwick771981.common.svcdirector.ServiceDirector;
import johnwick771981.common.svcdirector.ServiceDirectorException;
import johnwick771981.common.util.ApplicationException;
import johnwick771981.common.util.LogFactory;
import johnwick771981.common.util.SameThreadWorker;
import johnwick771981.common.util.Timestamp;
import johnwick771981.common.util.Worker;
import johnwick771981.common.util.concurrent.ThreadUtil;

import johnwick771981.smart.registry.NamespaceRegistrationStatus;
import johnwick771981.smart.swift.NamedChannelDatabase.ChannelDirection;
import johnwick771981.smart.swift.NamedChannelDatabase.TransportType;
import johnwick771981.smart.swift.event.NamespaceRegistrationAction;
import johnwick771981.smart.swift.stats.SwiftResolverMessageStats;
import johnwick771981.smart.swift.stats.SwiftStatistics;

import java.net.InetAddress;
import java.net.InetSocketAddress;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Pattern;

/**
 * The ResolverClient is used to register and unregister NamedChannels.
 * It connects to a DomainResolver running on a remote machine, and uses
 * it to assign IDs and remote peers to its channels.
 *
 * To resolve channels using the CentralResolver, one can create a
 * ResolverClient using the static createRootResolverClient() method.
 
 * To resolve channels using a regular DomainResolver, one creates a
 * ResolverClient using createResolverClient() method, which takes a
 * "parent" resolver client (which will typically be the ResolverClient that's
 * talking to the CR).
 
 * Before using a ResolverClient to register channels, one must call
 * connect(), which will cause the ResolverClient to try to establish a
 * connection to its DomainResolver. If the connection cannot be immediately
 * opened, the ResolverClient will automatically re-try periodically.
 
 * If a NamedChannel is registered with the ResolverClient while the
 * ResolverClient is not yet connected to its DomainResolver, the request
 * will not be processed immediately. However, as soon as a connection
 * can be established, the ResolverClient will replay the last operation
 * it performed on all its NamedChannels (be it registering or unregistering).
 * So, the user can simply call register() or unregister() and be assured
 * that as long as the connect() eventually succeeds, their requests will
 * all eventually go through.
 
 * The same guarantee applies if a connection is established and then lost
 * (e.g. due to the DomainResolver process crashing). Upon a successful
 * reconnect, the most recent (un)registration request for each NamedChannel
 * will be replayed.
 *
 */
public class ResolverClient implements EventReceiver
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(ResolverClient.class);

    /**
     * String indicating a wildcard topic.
     */
    private static final String WILD_CARD_STRING = "*";

    /**
     * The domain name for the Central Resolver. This is analogous to the
     * domain of a DomainResolver; we just use this as an identifier here
     * while logging.
     */
    public static final String ROOT_DOMAIN = "root";

    /**
     * String used by clients to specify the SWIFT Multicast transport.
     */
    private static final String TRANSPORT_TYPE_MCAST = "MULTICAST";

    /**
     * String used by clients to specify the SWIFT TCP transport.
     */
    private static final String TRANSPORT_TYPE_TCP = "TCP";

    /**
     * Namespace prefix used for SWIFT's internal namespaces to
     * communicate with the resolvers.
     */
    private static final String RSV = "/rsv";

    /**
     * Character which separates different fields in SWIFT namespaces.
     */
    private static final String SEPARATOR = "/";

    /**
     * The null pid we use to construct the ClientId of the
     * CentralResolver from the configured host:port addresses.
     */
    private static final int NULL_PID = 0;

    /**
     * The maximum lookup attempts for Central Resolver service name resolution
     * before we give up and abort. Note that this is the behavior for newly
     * launched clients. Clients that had resolved the Central Resolver
     * location earlier will keep trying lookups indefinitely as part of
     * timeout processing.
     */
    private static final int MAX_SERVICE_LOOKUP_ATTEMPTS =
        SwiftProperties.getMaxCentralResolverServiceLookUpAttempts();

    /**
     * Initial time delay in milliseconds for Central Resolver location
     * lookup retries in case of any failures.
     */
    private static final long INITIAL_SVC_LOOKUP_RETRY_INTERVAL_MS = 5 * 1000;

    /**
     * Maximum time delay in milliseconds for Central Resolver location
     * lookup retries in case of any failures.
     */
    private static final long MAX_SVC_LOOKUP_RETRY_INTERVAL_MS = 30 * 1000;

    /**
     * Time in nanoseconds after which the frequency of logging connection
     * attempts to the resolver is reduced if the connection remains
     * unsuccessful.
     */
    private static final long TIMEOUT_LOG_REDUCTION_THRESHOLD_NS =
        SwiftProperties.getTimeoutLogReductionThresholdMs() * 1000L * 1000L;

    /**
     * Frequency in nanoseconds at which connection attempts to the resolver
     * are logged after the connection has been down for the specified
     * threshold period.
     */
    private static final long REDUCED_TIMEOUT_LOG_FREQUENCY_NS =
        SwiftProperties.getReducedTimeoutLogFrequencyMs() * 1000L * 1000L;

    /**
     * The Service Director service name that we will use to resolve Central
     * Resolver's location.
     */
    private static final String CENTRAL_RESOLVER_SERVICE_NAME =
        SwiftProperties.getCentralResolverServiceName();

    /**
     * List of our configured CentralResolver addresses.
     */
    private static final List<InetSocketAddress> ourCRAddresses =
        SwiftProperties.getCentralResolverAddresses();

    /**
     * The constant representing the name of our central resolver.
     */
    private static final String CENTRAL_RESOLVER_STRING = "CentralResolver";

    /**
     * CliendId of the current Central Resolver to which we are connected
     * or making connection attempts. This gets changed as Central Resolver
     * location changes. We cache this to be able to remove stale Central
     * Resolver address from lower layers whenever we detect a change in
     * Central Resolver address.
     *
     * <p>Note that this is only used to track changes in Central Resolver
     * address since changes in Domain Resolver address is anyways handled
     * as part of processing notifications received from Central Resolver.
     */
    private ClientId myCurrentCentralResolverId;

    /**
     * The ClientId of the application using this ResolverClient.
     */
    private final ClientId myClientId;

    /**
     * Registry which maintains the mapping from NetworkChannel to the
     * corresponding NamedChannel which is registered to receive messages
     * arrived on that NetworkChannel.
     */
    private final ReceivingChannelRegistry myReceivingChannelRegistry;

    /**
     * The resolver domain corresponding to this ResolverClient.
     */
    private final String myResolverDomain;

    /**
     * The (@code ClientId} of the {@code DomainResolver} with which this
     * ResolverClient is communicating. This should not be final as our
     * Resolver's id will change if it gets restarted.
     */
    private ClientId myResolverId;

    /**
     * Our resolver registry creation time in milliseconds since the epoch.
     */
    private long myResolverRegistryCreationTimeMs;

    /**
     * The HeartbeatScheduler used to generate and monitor heartbeats on
     * the connection between the ResolverClient and the DomainResolver.
     */
    private final HeartbeatScheduler myHbScheduler;

    /**
     * The HeartbeatSession representing this ResolverClient's connection
     * to the DomainResolver.
     */
    private final HeartbeatSession myHbSession;

    /**
     * The worker used to dispatch SwiftMessage events to the appropriate
     * handlers.
     */
    private final SameThreadWorker myWorker =
        new SameThreadWorker("ResolverClientWorker");

    /**
     * The event dispatcher which dispatches messages to this ResolverClient.
     */
    private final EventDispatcher myDispatcher;

    /**
     * The underlying TCP communication layer.
     */
    private final TCPNetworkLayer myTCPNetworkLayer;

    /**
     * The underlying multicast network layer.
     */
    private final MulticastNetworkLayer myMulticastNetworkLayer;

    /**
     * The ResolverClient used to resolve our ResolverInput/OutputChannels
     * (if one is not needed, then this is null).
     */
    private final ResolverClient myParentResolver;

    /**
     * PublisherChannel used to send messages to the DomainResolver.
     */
    private final PublisherChannel myResolverOutputChannel;

    /**
     * SubscriberChannel used to receive messages from the DomainResolver.
     */
    private final SubscriberChannel myResolverInputChannel;

    /**
     * Callback that directly processes received messages in the I/O
     * threads. Only data, request and response messages received
     * over non-durable channels are dispatched to this callback.
     */
    private final SwiftReceiveCallback mySwiftReceiveCallback;

    /**
     * Callback that processes received messages in the SWIFT
     * EventDispatcher thread. Currently, messages received
     * over durable channels are dispatched to this callback.
     */
    private final SwiftEventQueueCallback mySwiftEventQueueCallback;

    /**
     * Callback that processes the namespace status change notifications.
     */
    private final SwiftNamespaceStatusCallback myNamespaceStatusCallback;

    /**
     * Flag indicating if this ResolverClient is being used by a SWIFT
     * resolver instead of a client.
     */
    private final boolean myIsRunningInResolverContext;

    /**
     * Index of our current CentralResolver address in the list of
     * configured CentralResolver addresses.
     */
    private static int ourCRAddressIndex = 0;

    /**
     * True if we have been receiving regular heartbeats from the
     * DomainResolver. This is set to true upon receiving the first
     * heartbeat, and set to false if the heartbeats ever time out.
     */
    private boolean myHasResolverConnection = false;

    /**
     * Flag indicating if the registrations done by this process are
     * still valid. This flag is updated based on the PublisherRegistration
     * messages received from the resolver for this domain.
     */
    private boolean myIsDurableRegistrationsValid = true;

    /**
     * True if the user wants this ResolverClient to be connected.
     */
    private boolean myShouldBeConnected = false;

    /**
     * True if this ResolverClient should send publish/subscribe requests
     * to the DomainResolver even if it has already sent those requests.
     * (This flag is used internally).
     */
    private boolean myShouldReplayRequests = false;

    /**
     * Timestamp (in nanoseconds) of the last logged timeout failure and
     * reconnect attempt with the resolver.
     */
    private long myLastLoggedTimestampNs = 0L;

    /**
     * Timestamp (in nanoseconds) of the first timeout event from the server
     * during continuous timeouts. Initialized to 0 to indicate no timeout
     * events have been received yet.
     */
    private long myFirstTimeoutEventTimestampNs = 0L;

    /**
     * The set of channels that are currently meant to be registered but
     * cannot yet be started because the DomainResolver hasn't replied
     * with an ID.
     */
    private final Set<NamedChannel> myChannelsWaitingForId =
        new HashSet<>();

    /**
     * Map from published namespaces to corresponding PublisherChannels.
     */
    private final Map<String, PublisherChannel> myPublisherChannelRegistry =
        new HashMap<>();

    /**
     * Map from subscribed namespaces to corresponding SubscriberChannels.
     */
    private final Map<String, SubscriberChannel> mySubscriberChannelRegistry =
        new HashMap<>();

    /**
     * Map from subscribed regex namespaces to corresponding
     * RegexSubscriberChannel.
     */
    private final Map<String, RegexSubscriberChannel> myRegexChannelRegistry =
        new HashMap<>();

    /**
     * The list of our remote peers with which the resolver has seen
     * timeout but are still connected to us.
     */
    private final Set<ClientId> myPeersTimedoutWithResolver =
        new HashSet<>();

    /**
     * The list of our remote peers which got abruptly disconnected from
     * us. We receive NotifyTcpConnectionFailure message for these peers
     * from our underlying TCPNetworkLayer.
     */
    private final Set<ClientId> myDisconnectedPeers = new HashSet<>();

    /**
     * Set of those namespaces to which we have subscribed because they
     * matched our user level regex subscription patterns.
     *
     * <p>We cache these namespaces so that we explicitly unsubscribe
     * to these when we unsubscribe the corresponding regex namespace.</p>
     */
    private final Set<String> mySubchannelNamespaces = new HashSet<>();

    /**
     * Set of namespaces for which the client application has
     * unsubscribed but unsubscribe message was not yet sent to the
     * resolver because resolver connection is down. When we connect
     * back to the resolver, we replay these unsubscription requests.
     */
    private final Set<String> myNamespacesPendingUnsubscriptions =
        new HashSet<>();

    /**
     * Map used for caching the unpublication information about the
     * namespaces for which the unpublish message was not sent to the
     * resolver. We use this cache to replay our pending unpublication
     * requests when we connect back to the resolver.
     */
    private final Map<String, TransportType>
        myNamespacesPendingUnpublication = new HashMap<>();

    /**
     * Set of durable namespaces published by this ResolverClient.
     */
    private final HashSet<String> myDurableNamespacesPublished =
        new HashSet<>();

    /**
     * SwiftStatistics instance to collect Swift related stats.
     */
    private final SwiftStatistics mySwiftStatistics;

    /**
     * SwiftResolverMessageStats to count all the messages sent to
     * our resolver.
     */
    private final SwiftResolverMessageStats myResolverMessagesSentStats;

    /**
     * SwiftResolverMessageStats to count all the messages received
     * from our resolver.
     */
    private final SwiftResolverMessageStats myResolverMessagesReceivedStats;

    /**
     * Exception to be thrown when the resolver registry is modified or
     * cleared while the client is still running. Client can handle this
     * exception to close all the resources being used and then close itself
     * if it is expected.
     */
    public static class RegistryModifiedException extends RuntimeException
        implements ApplicationException
    {
        private static final long serialVersionUID = 1L;

        /**
         * Constructor.
         */
        public RegistryModifiedException(String message)
        {
            super(message);
        }
    }

    /**
     * Handler for outgoing heartbeats.
     */
    private class HeartbeatHandler
        implements Worker.Handler<HeartbeatSession.OutgoingHeartbeatEvent>
    {
        @Override
        public void handle(HeartbeatSession.OutgoingHeartbeatEvent obj)
        {
            // Send a HEARTBEAT message with our ClientId to the Resolver.
            myResolverOutputChannel.send(
                new SwiftMessage.ClientHeartbeat(myClientId));
            myResolverMessagesSentStats.incrementClientHeartbeatMsgCount();
        }
    }

    /**
     * Handler for the ClientRegistered acknowledgement from the resolver.
     */
    private class ClientRegisteredHandler
        implements Worker.Handler<SwiftMessage.ClientRegistered>
    {
        @Override
        public void handle(SwiftMessage.ClientRegistered msg)
        {
            myResolverMessagesReceivedStats.incrementClientRegisteredMsgCount();

            long registryTime = msg.getResolverRegistryCreationTimeMs();

            LOG.info("Received acknowledgement that we are now connected to"
                     + " the resolver: " + msg.getResolverId()
                     + " with registry time: "
                     + Timestamp.getInstance(registryTime).toString());

            if (myShouldBeConnected) {

                // Check if the resolver's registry is cleared meanwhile.
                if (myResolverRegistryCreationTimeMs > 0 &&
                    myResolverRegistryCreationTimeMs != registryTime)
                {
                    throw new RegistryModifiedException(
                        "Detected that the " + myResolverDomain
                        + " resolver's registry creation timestamp is changed."
                        + " This means that the ChannelId registry was cleared"
                        + " for this domain. Aborting to avoid conflicts in"
                        + " the ChannelIds.");
                }

                myResolverRegistryCreationTimeMs = registryTime;
                handleResolverConnectionUp(msg.getResolverId());
            }
        }
    }

    /**
     * Handler for incoming heartbeats.
     */
    private class ServerHeartbeatHandler
        implements Worker.Handler<SwiftMessage.ServerHeartbeat>
    {
        @Override
        public void handle(SwiftMessage.ServerHeartbeat msg)
        {
            myResolverMessagesReceivedStats.incrementServerHeartbeatMsgCount();

            if (myShouldBeConnected) {

                myHbSession.giveHeartbeat();

                ClientId resolverId = msg.getResolverId();

                //
                // A change of resolver's ClientId from the current resolver
                // Id may indicate that the DomainResolver got restarted.
                // In that case, we reset our resolver id and replay all our
                // requests to the new resolver.
                //
                if (!resolverId.equals(myResolverId)
                    || !myHasResolverConnection)
                {
                    handleResolverConnectionUp(resolverId);
                }
            }
        }
    }

    /**
     * Handler for when the incoming heartbeat stream times out.
     */
    private class TimeoutHandler
        implements Worker.Handler<HeartbeatSession.TimeoutEvent>
    {
        @Override
        public void handle(HeartbeatSession.TimeoutEvent event)
        {
            if (myShouldBeConnected) {
                // Check if we should process this timeout event.
                if (!shouldProcessTimeout(event)) {
                    return;
                }

                // Store the timestamp for the first timeout event.
                if (myFirstTimeoutEventTimestampNs == 0) {
                    myFirstTimeoutEventTimestampNs = System.nanoTime();
                }

                // We should be connected but haven't received a heartbeat,
                // we need to start trying to reconnect.
                myHbScheduler.unregister(myHbSession);

                // We deliver domain status if we had resolver connection
                // (myHasResolverConnection is set) earlier and now
                // received this Timeout and if our durable registrations
                // are still valid.
                boolean deliverStatus = myHasResolverConnection
                    && myIsDurableRegistrationsValid;

                myHasResolverConnection = false;

                // Mark this domain as DOWN if our durable registrations
                // are valid.
                if (deliverStatus) {
                    deliverDomainStatus();
                }

                final boolean shouldLog = shouldLogDomainTimeout();
                if (shouldLog) {
                    LOG.warning("Connection with resolver for domain "
                                + myResolverDomain + " has timed out.");
                    myLastLoggedTimestampNs = System.nanoTime();
                }

                //
                // If this ResolverClient is talking to the CentralResolver
                // and has detected a timeout, we try to reconnect.
                //
                // If we are configured with fixed Central Resolver locations,
                // we failover to next Central Resolver from the configured
                // list which normally includes the primary and the backup
                // resolver addresses.
                //
                // If we are using SvcDirector, then we try to re-resolve
                // the Central Resolver location by looking up the Central
                // Resolver service name and then connect.
                //
                if (myParentResolver == null) {
                    if (CENTRAL_RESOLVER_SERVICE_NAME != null) {
                        reconnectToCentralResolverService();
                    }
                    else {
                        failoverToNextCentralResolverHost();
                    }
                }

                connect(shouldLog);
            }
        }
    }

    /**
     * Handler for SourceChannelId message received from the DomainResolver.
     * This message contains the ChannelId information for a publisher.
     */
    private class SourceChannelIdHandler
        implements Worker.Handler<SwiftMessage.SourceChannelId>
    {
        @Override
        public void handle(SwiftMessage.SourceChannelId msg)
        {
            myResolverMessagesReceivedStats.incrementSourceChannelIdMsgCount();

            final String    namespace = msg.getNamespace();
            final ChannelId channelId = msg.getChannelId();

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Received a SourceChannelId"
                        + " on " + msg.getChannel().getNamespace()
                        + " setting " + namespace
                        + " to ID " + channelId);
            }

            PublisherChannel pubCh = myPublisherChannelRegistry.get(namespace);

            if (pubCh != null) {
                startChannel(pubCh, channelId);
            }
        }
    }

    /**
     * Handler for ReceiverChannelId message received from the DomainResolver.
     * This message contains the necessary information to start receiving
     * messages on a given namespace.
     */
    private class ReceiverChannelIdHandler
        implements Worker.Handler<SwiftMessage.ReceiverChannelId>
    {
        @Override
        public void handle(SwiftMessage.ReceiverChannelId msg)
        {
            myResolverMessagesReceivedStats.incrementReceiverChannelIdMsgCount();

            final String        namespace     = msg.getNamespace();
            final ChannelId     channelId     = msg.getChannelId();
            final TransportType transport     = msg.getTransport();
            final InetAddress   multicastAddr = msg.getMulticastAddress();

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Received a ReceiverChannelId"
                        + " on " + msg.getChannel().getNamespace()
                        + " setting " + namespace
                        + " to ID " + channelId
                        + ", transport " + transport
                        + " and multicast address "
                        + multicastAddr);
            }

            // If we are subscribed to this namespace, then we setup
            // the required channels to receive messages.
            if (isSubscribed(namespace)) {

                SubscriberChannel subCh =
                    mySubscriberChannelRegistry.get(namespace);

                if (transport == MULTICAST) {
                    configureSubscriberMulticastAddress(subCh, multicastAddr);
                }

                //
                // The transport information was not available when this
                // subscriber channel was instantiated. So, we setup the
                // required NetworkChannels here based on the transport.
                //
                subCh.setupRequiredNetworkChannels(
                    myTCPNetworkLayer,
                    true, // We want subscribers to connect to publishers.
                          // Note that resolver channels are not setup from here.
                    myMulticastNetworkLayer,
                    transport
                );
                startChannel(subCh, channelId);
            }
            else if (!namespace.endsWith(WILD_CARD_STRING)) {
                //
                // If this namespace is not a wildcard namespace, we should
                // check if we had subscribed to a wildcard namespace earlier
                // that matches this namespace.
                //
                handleMatchingRegexSubscription(
                    namespace, channelId, transport, multicastAddr);
            }
            else {
                // We have received ChannelId for a namespace
                // which we did not subscribe.
                LOG.log(Level.WARNING,
                        "Received a ReceiverChannelId " + channelId
                        + " for " + namespace + " which is not subscribed.");
            }
        }
    }

    /**
     * Handler for RegexChannelId message received from the DomainResolver.
     * This message contains the ChannelId information for a regex subscriber.
     */
    private class RegexChannelIdHandler
        implements Worker.Handler<SwiftMessage.RegexChannelId>
    {
        @Override
        public void handle(SwiftMessage.RegexChannelId msg)
        {
            myResolverMessagesReceivedStats.incrementRegexChannelIdMsgCount();

            final String    namespace = msg.getNamespace();
            final ChannelId channelId = msg.getChannelId();

            LOG.info("Received a RegexChannelId"
                     + " on " + msg.getChannel().getNamespace()
                     + ", assigning ChannelId: " + channelId
                     + " to namespace: " + namespace);

            if (isSubscribed(namespace)) {
                //
                // If we had earlier subscribed to this regex namespace,
                // then we create a multicast based RegexSubscriberChannel here
                // and start the same.
                //
                RegexSubscriberChannel regexCh =
                    myRegexChannelRegistry.get(namespace);

                startChannel(regexCh, channelId);
            }
            else {
                // We do not expect to receive ChannelId for a regex namespace
                // which we did not subscribe.
                LOG.log(Level.WARNING,
                        "Received a RegexChannelId "
                        + channelId + " for " + namespace
                        + " which is not subscribed.");
            }
        }
    }

    /**
     * Handler for NotifyMulticastPublishRejected message received
     * from the DomainResolver.
     *
     * <p>A NotifyMulticastPublishRejected message indicates that the
     * namespace we are trying to publish is already being published
     * over another multicast address and hence the resolver rejected
     * our publish request. This may indicate inconsistencies in our
     * multicast configurations and we simply abort here.</p>
     */
    private static class NotifyMulticastPublishRejectedHandler
        implements Worker.Handler<SwiftMessage.NotifyMulticastPublishRejected>
    {
        @Override
        public void handle(SwiftMessage.NotifyMulticastPublishRejected msg)
        {
            final String         namespace = msg.getNamespace();
            final InetAddress existingAddr = msg.getExistingMulticastAddress();

            throw new RuntimeException(
                "Cannot publish namespace " + namespace + " over "
                + SwiftConfig.getConfig(namespace).getMulticastAddress()
                + ", since it is already being published "
                + "over another multicast address "
                + existingAddr.getHostAddress()
            );
        }
    }

    /**
     * Handler for NotifyPeerTimeoutWithResolver message from resolver.
     */
    private class NotifyPeerTimeoutWithResolverHandler
        implements Worker.Handler<SwiftMessage.NotifyPeerTimeoutWithResolver>
    {
        @Override
        public void handle(SwiftMessage.NotifyPeerTimeoutWithResolver msg)
        {
            myResolverMessagesReceivedStats
                .incrementNotifyPeerTimeoutWithResolverMsgCount();

            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Received notification that the " + myResolverDomain
                        + " domain resolver has seen timeout with the client "
                        + msg.getClientId());
            }

            // Check if we are actually connected to this peer which got
            // disconnected from the resolver.
            if (myTCPNetworkLayer.isConnected(msg.getClientId())) {

                //
                // If we are still connected to this peer, this means that
                // the resolver-peer link has some problem. In order to
                // allow optimistic continuation of communication, we don't
                // want to disturb or close our connection with this peer if
                // it is actually UP. In this case, we just cache this
                // resolver notification for later use.
                //
                LOG.info("Connection with peer " + msg.getClientId()
                         + " is actually UP but this peer has timed out"
                         + " with the " + myResolverDomain + " resolver."
                         + " This generally indicates some problem"
                         + " with resolver-client link.");

                // Note that if this client connects back to the resolver,
                // we will remove it from this set as part of handling
                // NotifyPublish/NotifySubscribe messages.
                myPeersTimedoutWithResolver.add(msg.getClientId());
            }
            else {
                // If we are also disconnected to this peer, then it most
                // certainly means that this peer is no longer alive.
                // So, we remove it from our state.
                removePeer(msg.getClientId());
                myDisconnectedPeers.remove(msg.getClientId());
            }
        }
    }

    /**
     * Handler for NotifyPeerDisconnectedFromResolver messages from resolver.
     */
    private class NotifyPeerDisconnectedFromResolverHandler
        implements Worker.Handler<SwiftMessage.NotifyPeerDisconnectedFromResolver>
    {
        @Override
        public void handle(SwiftMessage.NotifyPeerDisconnectedFromResolver msg)
        {
            myResolverMessagesReceivedStats
                .incrementNotifyPeerDiscFromResolverMsgCount();

            LOG.info("Received notification that client "
                     + msg.getClientId()
                     + " is disconnected from the resolver.");

            // Remove the peer from our state.
            removePeer(msg.getClientId());
            myDisconnectedPeers.remove(msg.getClientId());
        }
    }

    /**
     * Handler for NotifyTcpConnectionFailure messages from our TCPNetworkLayer.
     */
    private class NotifyTcpConnectionFailureHandler
        implements Worker.Handler<SwiftMessage.NotifyTcpConnectionFailure>
    {
        @Override
        public void handle(SwiftMessage.NotifyTcpConnectionFailure msg)
        {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(
                    Level.FINEST,
                    "Received NotifyTcpConnectionFailure notification for peer "
                    + msg.getClientId());
            }

            // Check whether we have received any notification that resolver
            // has seen timeout with this peer.
            if (myPeersTimedoutWithResolver.remove(msg.getClientId())) {

                // Remove this peer from our state since resolver also thinks
                // that this client is down. Probably, this peer is not alive.
                removePeer(msg.getClientId());
                return;
            }

            //
            // If we didn't receive any notification from the resolver about
            // this disconnected peer yet, it could be one of the following
            // cases:
            //
            // 1. The peer is actually up, so the resolver didn't notify
            // and we should keep trying to connect till we succeed.
            //
            // 2. The peer is down but the resolver hasn't notified yet. In
            // this case, we should try to connect till the resolver notifies
            // us in which case we will be sure that the peer is really dead.
            // This peer will be removed from our state on getting this
            // notification from the resolver.
            //
            // 3. The peer is down and the resolver itself is down and so
            // couldn't notify us. In this case, resolver would not notify
            // about the disconnected peer even when it comes up since it
            // builds its state afresh. However, we will resync with the
            // resolver then and remove this peer from our state.
            //
            // 4. If the resolver is up but momentarily disconnected from us
            // due to some transient issue, we would miss resolver's
            // notification about this peer. However, in this case too,
            // we would resync with the resolver on connecting back and
            // remove this peer from our state.
            //
            // Since these cases will be handled either on receiving resolver
            // notification or on resyncing state with the resolver, we don't
            // remove this client from our state for now and let the underlying
            // network layer retry connection attempts.
            //
            myDisconnectedPeers.add(msg.getClientId());

            //
            // We also use the NotifyTcpConnectionFailure message to detect if
            // we are actually disconnected from the resolver itself. If yes, we
            // unset the flag myHasResolverConnection so that we will resync
            // with resolver when we connect back and receive first heartbeat.
            //
            TCPNetworkChannel networkChannel =
                myResolverInputChannel.getTcpNetworkChannel();

            if (networkChannel.hasRemotePeer(msg.getClientId())) {
                LOG.info("Lost connection to " + myResolverDomain
                         + " resolver with ClientId: " + msg.getClientId());

                myHasResolverConnection = false;
                myHbScheduler.unregister(myHbSession);

                if (myIsDurableRegistrationsValid) {
                    deliverDomainStatus();
                }

                // Try connecting to the resolver again.
                connect();
            }
        }
    }

    /**
     * Handler for NOTIFY_PUBLISH messages from the DomainResolver.
     */
    private class NotifyPublishHandler
        implements Worker.Handler<SwiftMessage.NotifyPublish>
    {
        @Override
        public void handle(SwiftMessage.NotifyPublish msg)
        {
            myResolverMessagesReceivedStats.incrementNotifyPublishMsgCount();

            // Since resolver is now connected to this peer and notifying us
            // about it, this peer should be removed from the set of peers
            // timed out with the resolver.
            myPeersTimedoutWithResolver.remove(msg.getClientId());

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST, "Received NotifyPublish"
                    + " on " + msg.getChannel().getNamespace()
                    + " about process " + msg.getClientId()
                    + " and namespace " + msg.getNamespace());
            }

            SubscriberChannel subCh =
                mySubscriberChannelRegistry.get(msg.getNamespace());

            // Tell the subscriber channel about the new publisher
            // that showed up.
            if (subCh != null) {
                subCh.addPublisher(msg.getClientId());
            }
        }
    }

    /**
     * Handler for NOTIFY_UNPUBLISH messages from the DomainResolver.
     */
    private class NotifyUnpublishHandler
        implements Worker.Handler<SwiftMessage.NotifyUnpublish>
    {
        @Override
        public void handle(SwiftMessage.NotifyUnpublish msg)
        {
            myResolverMessagesReceivedStats.incrementNotifyUnpublishMsgCount();

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST, "Received NotifyUnpublish"
                    + " on " + msg.getChannel().getNamespace()
                    + " about process " + msg.getClientId()
                    + " and namespace " + msg.getNamespace());
            }

            SubscriberChannel subCh =
                mySubscriberChannelRegistry.get(msg.getNamespace());

            // Tell the subscriber channel about the publisher that
            // went away.
            if (subCh != null) {
                subCh.removePublisher(msg.getClientId());
            }
        }
    }

    /**
     * Handler for NOTIFY_SUBSCRIBE messages from the DomainResolver.
     */
    private class NotifySubscribeHandler
        implements Worker.Handler<SwiftMessage.NotifySubscribe>
    {
        @Override
        public void handle(SwiftMessage.NotifySubscribe msg)
        {
            myResolverMessagesReceivedStats.incrementNotifySubscribeMsgCount();

            // Since resolver is now connected to this peer and notifying us
            // about it, this peer should be removed from the set of peers
            // timed out with the resolver.
            myPeersTimedoutWithResolver.remove(msg.getClientId());

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST, "Received NotifySubscribe"
                    + " on " + msg.getChannel().getNamespace()
                    + " about process " + msg.getClientId()
                    + " and namespace " + msg.getNamespace());
            }

            PublisherChannel pubCh =
                myPublisherChannelRegistry.get(msg.getNamespace());

            // Tell the publisher channel about the new subscriber that
            // showed up.
            if (pubCh != null) {
                pubCh.addSubscriber(msg.getClientId());
            }
        }
    }

    /**
     * Handler for NOTIFY_UNSUBSCRIBE messages from the DomainResolver.
     */
    private class NotifyUnsubscribeHandler
        implements Worker.Handler<SwiftMessage.NotifyUnsubscribe>
    {
        @Override
        public void handle(SwiftMessage.NotifyUnsubscribe msg)
        {
            myResolverMessagesReceivedStats.incrementNotifyUnsubscribeMsgCount();

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST, "Received NotifyUnsubscribe"
                    + " on " + msg.getChannel().getNamespace()
                    + " about process " + msg.getClientId()
                    + " and namespace " + msg.getNamespace());
            }

            PublisherChannel pubCh =
                myPublisherChannelRegistry.get(msg.getNamespace());

            // Tell the publisher channel about the subscriber that
            // went away.
            if (pubCh != null) {
                pubCh.removeSubscriber(msg.getClientId());
            }
        }
    }

    /**
     * Handler for CLIENT_VERSION_MISMATCH message from the CentralResolver.
     *
     * <p>This message indicates the incompatibility between the SWIFT code
     * being used by this client and the CentralResolver.
     */
    private static class ClientVersionMismatchHandler
        implements Worker.Handler<SwiftMessage.ClientVersionMismatch>
    {
        @Override
        public void handle(SwiftMessage.ClientVersionMismatch msg)
        {
            throw new RuntimeException(
                "SWIFT version in use " + SwiftProperties.SWIFT_VERSION
                + " is not compatible with the CentralResolver's version "
                + msg.getResolverVersion()
            );
        }
    }

    /**
     * Handler for DurablePublishResponse message from the DomainResolver.
     */
    private class DurablePublishResponseHandler
        implements Worker.Handler<SwiftMessage.DurablePublishResponse>
    {
        @Override
        public void handle(SwiftMessage.DurablePublishResponse msg)
        {
            myResolverMessagesReceivedStats.incrementDurablePublishRespMsgCount();

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Received DurablePublishResponse message for "
                        + msg.getNamespace() + " with status "
                        + msg.getStatus() + ", session key "
                        + msg.getSessionKey() + " and ClientId "
                        + msg.getClientId());
            }

            PublisherChannel channel =
                myPublisherChannelRegistry.get(msg.getNamespace());

            // If we don't have an active channel for this namespace,
            // then we don't need to process this response since we
            // would have unpublished.
            if (channel == null) {
                return;
            }

            if (!channel.isDurable()) {
                LOG.warning(
                    "Received DurablePublishResponse message for"
                    + " non-durable namespace " + msg.getNamespace());
                return;
            }

            DurablePublisherChannel pubCh = (DurablePublisherChannel) channel;

            if (pubCh.isRegistered()) {

                // We are already registered, so we only want to react
                // to this message if this message indicates that we have
                // permanently lost our registration.  It is only lost
                // entirely if it has been assigned to another process.
                // Note that as long as the Resolver knows about us,
                // it will re-activate it whenever that becomes possible.
                //
                // A special case: if the namespace has been marked as
                // RELEASED, then the Resolver will not reactivate the
                // namespace automatically for us (this happens when we
                // unpublish) -- in which case we shouldn't get here --
                // or some human manually releases our registration,
                // likely for a legitimate reason.  In this case, the
                // loss is permanent.
                if (!msg.getClientId().equals(myClientId) ||
                    msg.getStatus() == NamespaceRegistrationStatus.RELEASED)
                {
                    pubCh.disableRegistration(ResolverClient.this);

                    LOG.info("Unpublishing the durable namespace "
                             + pubCh.getNamespace()
                             + " since the registration is given to"
                             + " some other client and resolver"
                             + " responded with " + msg);
                    return;
                }
            }

            boolean isRegistered =
                pubCh.updateRegistration(msg.getClientId(),
                                         msg.getSessionKey(),
                                         msg.getStatus());

            // Start the channel if the registration succeeds.
            if (isRegistered) {
                startChannel(pubCh, msg.getChannelId());
            }
        }
    }

    /**
     * Handler for PublisherRegistrationStatus message from the DomainResolver.
     */
    private class PublisherRegistrationStatusHandler
        implements Worker.Handler<SwiftMessage.PublisherRegistrationStatus>
    {
        @Override
        public void handle(SwiftMessage.PublisherRegistrationStatus msg)
        {
            myResolverMessagesReceivedStats.incrementPublisherRegistrationMsgCount();

            if (!msg.getClientId().equals(myClientId)) {
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.finest("Ignoring the message " + msg
                               + " since it is not for this process.");
                }
                return;
            }

            LOG.info("Received " + msg + " from the resolver.");

            switch (msg.getStatus()) {

            case STALE:

                // If the publisher's namespaces have been marked STALE and
                // we're presently active, then this event applies to us and
                // we need to mark ourselves stale.  The Resolver will
                // reactivate us when it can.
                if (myIsDurableRegistrationsValid) {

                    myIsDurableRegistrationsValid = false;

                    // This only triggers a DOWN status if the connection
                    // itself is currently considered to be UP.
                    if (myHasResolverConnection) {
                        deliverDomainStatus();

                        // If we get here, DomainResolver would have seen a
                        // a heartbeat timeout with us though we still believe
                        // that we are properly connected to it.
                        //
                        // When this happens we try to reconnect to resolver
                        // (and replay our requests) to assert the situation.
                        // Otherwise, DomainResolver would remove us from its
                        // state.
                        myHasResolverConnection = false;
                        connect();
                    }
                }
                break;

            case ACTIVE:

                // If the publisher's namespaces have been marked ACTIVE and
                // we're presently stale, then this event applies to us and
                // we need to mark ourselves active.  Note that we should
                // already have our session key since we were already active
                // once before.
                if (!myIsDurableRegistrationsValid) {

                    myIsDurableRegistrationsValid = true;

                    // This only triggers an UP status if the connection
                    // itself is currently considered to be UP too.
                    if (myHasResolverConnection) {
                        deliverDomainStatus();
                    }
                }
                break;

            default:
                LOG.severe("Unexpected publisher registration status "
                           + "with ExternalId: "
                           + msg.getStatus().getExternalId());
            }
        }
    }

    // ----------------------------------------------------------------------

    /**
     * Constructor.
     */
    private ResolverClient(
        String resolverDomain,
        EventDispatcher eventDispatcher,
        HeartbeatScheduler hbScheduler,
        ClientId clientId,
        ReceivingChannelRegistry receivingChannelRegistry,
        TCPNetworkLayer networkLayer,
        MulticastNetworkLayer multicastNetworkLayer,
        PublisherChannel outputChannel,
        SubscriberChannel inputChannel,
        ClientId centralResolverId,
        ResolverClient parentResolver,
        SwiftReceiveCallback receiveCb,
        SwiftEventQueueCallback queueCb,
        SwiftNamespaceStatusCallback namespaceStatusCallback,
        boolean isRunningInResolverContext)
    {
        myResolverDomain = resolverDomain;
        myDispatcher = eventDispatcher;
        myDispatcher.registerReceiver(ResolverClient.this);
        myHbScheduler = hbScheduler;
        myClientId = clientId;
        myReceivingChannelRegistry = receivingChannelRegistry;
        myHbSession = new HeartbeatSession(clientId, eventDispatcher);

        myTCPNetworkLayer = networkLayer;
        myMulticastNetworkLayer = multicastNetworkLayer;
        myCurrentCentralResolverId = centralResolverId;
        myParentResolver = parentResolver;

        myResolverOutputChannel = outputChannel;
        myResolverInputChannel = inputChannel;

        mySwiftReceiveCallback = receiveCb;
        myNamespaceStatusCallback = namespaceStatusCallback;
        mySwiftEventQueueCallback = queueCb;
        myIsRunningInResolverContext = isRunningInResolverContext;

        mySwiftStatistics = SwiftStatistics.getInstance(myClientId);
        myResolverMessagesReceivedStats =
            mySwiftStatistics.getTotalResolverMessagesReceivedStats();
        myResolverMessagesSentStats =
            mySwiftStatistics.getTotalResolverMessagesSentStats();

        // Connect the handlers of the worker.
        initHandlers();

        myHbScheduler.start();
    }

    /**
     * Tries to resolve Central Resolver location and returns appropriate
     * Central Resolver ClientId. Note that this method is called only during
     * startup when client wants to connect to Central Resolver. Thereafter
     * if there is any change in Central Resolver location, it's new address
     * lookup will be handled as part of timeout processing.
     */
    private static ClientId resolveCentralResolverServiceLocation()
    {
        int numAttempts = 0;
        long sleepTimeMs = 0;

        while (numAttempts++ < MAX_SERVICE_LOOKUP_ATTEMPTS) {
            try {
                ClientId crClientId = getCentralResolverServiceLocation();

                LOG.info("Successfully looked up service '"
                         + CENTRAL_RESOLVER_SERVICE_NAME + "' after "
                         + numAttempts + " attempt(s). " + " Central Resolver "
                         + "ClientId: " + crClientId);

                // Update the Multicast header version once we successfully
                // resolver Central Resolver's location. Note that when using
                // service director, we use service name for multicast header
                // version since this will not change for a given resolver
                // system (prod/test).
                MulticastNetworkLayer.
                    updateMcastHeaderVersion(CENTRAL_RESOLVER_SERVICE_NAME);

                return crClientId;
            }
            catch (ServiceDirectorException e) {
                LOG.warning("Service name lookup attempt for '"
                            + CENTRAL_RESOLVER_SERVICE_NAME + "' failed due to "
                            + "Service Director exception: " + e);
            }

            sleepTimeMs += INITIAL_SVC_LOOKUP_RETRY_INTERVAL_MS;

            if (sleepTimeMs > MAX_SVC_LOOKUP_RETRY_INTERVAL_MS) {
                sleepTimeMs = MAX_SVC_LOOKUP_RETRY_INTERVAL_MS;
            }

            LOG.info("Retrying look up for service '" +
                     CENTRAL_RESOLVER_SERVICE_NAME + "' after " + sleepTimeMs
                     + " ms " + "(attempt " + numAttempts + "/"
                     + MAX_SERVICE_LOOKUP_ATTEMPTS + ")");

            ThreadUtil.sleep(sleepTimeMs);
        }

        // We have exhausted our service lookup attempts and couldn't locate
        // Central Resolver. We cannot continue in this case.
        throw new RuntimeException("Couldn't resolve Central Resolver address "
            + "using '" + CENTRAL_RESOLVER_SERVICE_NAME + "' in "
            + MAX_SERVICE_LOOKUP_ATTEMPTS + " attempts. Aborting client.");
    }

    /**
     * Creates a ResolverClient that talks to the CentralResolver.
     *
     * @return A new ResolverClient instance.
     */
    public static ResolverClient createRootResolverClient(
        EventDispatcher eventDispatcher,
        TCPNetworkLayer networkLayer,
        HeartbeatScheduler hbScheduler,
        ClientId clientId,
        ReceivingChannelRegistry receivingChannelRegistry,
        SwiftNamespaceStatusCallback namespaceStatusCb,
        boolean isRunningInResolverContext)
    {
        if ((CENTRAL_RESOLVER_SERVICE_NAME == null) &&
            (ourCRAddresses == null || ourCRAddresses.isEmpty()))
        {
            throw new RuntimeException(
                "CentralResolver service name/host(s) not specified.");
        }

        ClientId centralResolverId = null;

        if (CENTRAL_RESOLVER_SERVICE_NAME != null) {
            centralResolverId = resolveCentralResolverServiceLocation();
        }
        else {
            centralResolverId =
                getConfiguredCentralResolverClientId(ourCRAddressIndex);
        }

        return new ResolverClient(
        ROOT_DOMAIN,
        eventDispatcher,
        hbScheduler,
        clientId,
        receivingChannelRegistry,
        networkLayer,
        null,
        PublisherChannel.createRootChannel(
            networkLayer,
            centralResolverId,
            eventDispatcher,
            receivingChannelRegistry,
            clientId
        ),
        SubscriberChannel.createRootChannel(
            networkLayer,
            centralResolverId,
            eventDispatcher,
            receivingChannelRegistry,
            clientId
        ),
        centralResolverId,
        null,
        null,
        null,
        namespaceStatusCb,
        isRunningInResolverContext);
    }

    /**
     * Creates a ResolverClient that talks to a regular DomainResolver
     * (not the CentralResolver).
     *
     * @return A new ResolverClient
     */
    public static ResolverClient createResolverClient(
        EventDispatcher eventDispatcher,
        TCPNetworkLayer networkLayer,
        MulticastNetworkLayer multicastNetworkLayer,
        String resolverDomain,
        ResolverClient parentResolver,
        HeartbeatScheduler hbScheduler,
        ClientId clientId,
        ReceivingChannelRegistry receivingChannelRegistry,
        SwiftReceiveCallback receiveCb,
        SwiftEventQueueCallback queueCallback,
        SwiftNamespaceStatusCallback namespaceStatusCallback,
        boolean isRunningInResolverContext)
    {
        // Note that resolver channel namespaces already have
        // resolver domain in them. Currently, we only include the
        // host:port:pid portion of ClientId in these namespaces.
        // Also, ResolverClient talking to Domain Resolver does not
        // need to track Central Resolver ClientId since that may change
        // and will be tracked by our root/parent ResolverClient.
        return new ResolverClient(
            resolverDomain,
            eventDispatcher,
            hbScheduler,
            clientId,
            receivingChannelRegistry,
            networkLayer,
            multicastNetworkLayer,
            new PublisherChannel(
                RSV + SEPARATOR + resolverDomain
                + SEPARATOR + clientId.toString(false),
                new TCPNetworkChannel(networkLayer, true, eventDispatcher,
                                      receivingChannelRegistry),
                eventDispatcher,
                receivingChannelRegistry,
                clientId
            ),
            new SubscriberChannel(
                RSV + SEPARATOR + resolverDomain
                + SEPARATOR + clientId.toString(false),
                new TCPNetworkChannel(networkLayer, true, eventDispatcher,
                                      receivingChannelRegistry),
                eventDispatcher,
                receivingChannelRegistry,
                clientId
            ),
            null,
            parentResolver,
            receiveCb,
            queueCallback,
            namespaceStatusCallback,
            isRunningInResolverContext);
    }

    /**
     * Looks up the Central Resolver service location and returns the
     * client id of the CentralResolver.
     *
     * @throws ServiceDirectorException if service name look up fails.
     */
    private static ClientId getCentralResolverServiceLocation()
        throws ServiceDirectorException
    {
        Service tempServiceInstance =
            ServiceDirector.getFirstServiceInstance(CENTRAL_RESOLVER_SERVICE_NAME);

        // Return the Central Resolver address. Note that we resolve
        // it to appropriate tick/enterprise interface address here
        // so that we connect to the appropriate interface.
        InetSocketAddress crAddress = new InetSocketAddress(
            SwiftProperties.getHostAddress(tempServiceInstance.getHost()),
            tempServiceInstance.getPort());

        return ClientId.obtain(crAddress, NULL_PID, CENTRAL_RESOLVER_STRING);
    }

    /**
     * Returns the ClientId of the CentralResolver with the given index
     * in the configured CentralResolvers list.
     */
    public static ClientId getConfiguredCentralResolverClientId(int index)
    {
        // Since we do not know the pid of the CentralResolver,
        // we use special NULL pid to get ClientId of CentralResolver.
        return ClientId.obtain(
            ourCRAddresses.get(index), NULL_PID, CENTRAL_RESOLVER_STRING);
    }

    /**
     * Returns true if this TimeoutEvent should be processed. False, otherwise.
     *
     * <p>This timeout event should not be processed if
     * <ol>
     * <li>the heartbeat session with the resolver is up now
     * <li>if this TimeoutEvent was generated before the
     *     {@link SwiftProperties#getTimeoutPollPeriodMs()}
     *     from now is too old to process
     * </ol>
     */
    private boolean shouldProcessTimeout(HeartbeatSession.TimeoutEvent timeout)
    {
        //
        // Note that it's possible that there were server heartbeats sitting
        // in the queue waiting to be processed when this timeout was
        // triggered and enqueued. We need to process this TimeoutEvent
        // only if the heartbeat status with the resolver is still not up.
        //
        if (!myHbSession.hasTimedOut(System.nanoTime())) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Dropping the TimeoutEvent for " + myResolverId
                        + " since heartbeat session is up now.");
            }
            return false;
        }

        final long timeoutPollPeriodNs =
            SwiftProperties.getTimeoutPollPeriodMs() * 1000L * 1000L;

        //
        // We don't want to process TimeoutEvents that have been triggered
        // a while back and have been sitting in the EventQueue for too
        // long since it's possible that some heartbeats were received
        // and enqueued after this event. TimeoutChecker would trigger
        // another Timeout Event if we are still seeing heartbeat timeouts.
        // By doing this, we avoid triggering expensive protocol event
        // based on stale timeouts.
        //
        if ((System.nanoTime() - timeout.getEventCreationTimeNs()) >
            timeoutPollPeriodNs)
        {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Dropping stale TimeoutEvent for the "
                        + myResolverDomain + " resolver.");
            }
            return false;
        }

        return true;
    }

    /**
     * Checks if logging for a timeout event is due based on the elapsed time
     * since the first timeout event and the last logged time.
     */
    private boolean shouldLogDomainTimeout()
    {
        final long timeSinceFirstTimeout =
            System.nanoTime() - myFirstTimeoutEventTimestampNs;
        final long timeSinceLastLogged =
            System.nanoTime() - myLastLoggedTimestampNs;

        if (timeSinceFirstTimeout >= TIMEOUT_LOG_REDUCTION_THRESHOLD_NS) {
            return timeSinceLastLogged >= REDUCED_TIMEOUT_LOG_FREQUENCY_NS;
        }

        // Log all attempts before the threshold is hit.
        return true;
    }

    /**
     * Marks our connection with the resolver as up and replays
     * our requests to the resolver.
     *
     * @param resolverId ClientId of the resolver to which this ResolverClient
     *                   is now connected.
     */
    private void handleResolverConnectionUp(ClientId resolverId)
    {
        // If we've successfully received a ClientRegistered
        // that means we are now connected to the Resolver.
        LOG.info("Connection with the resolver " + resolverId
                 + " for domain " + myResolverDomain + " is UP.");

        myHbSession.giveHeartbeat();
        myResolverId = resolverId;
        myHasResolverConnection = true;

        // Reset the timeout event timestamp and last logged timestamp since
        // the connection is UP now.
        myFirstTimeoutEventTimestampNs = 0L;
        myLastLoggedTimestampNs        = 0L;

        // Mark this domain as UP if our durable registrations are valid.
        if (myIsDurableRegistrationsValid) {
            deliverDomainStatus();
        }

        // Re-publish and re-subscribe any channels that have previously
        // been registered.
        replayRequests();

        if (myParentResolver == null && CENTRAL_RESOLVER_SERVICE_NAME == null) {

            //
            // Update the multicast header version to be used, based on the
            // address of CentralResolver with which we are talking now. Note
            // that the multicast header version will need to be updated here
            // only if we are not using Service Director since in case of
            // Service Director, we update the header only one time based on
            // Central Resolver service name.
            //
            MulticastNetworkLayer.updateMcastHeaderVersion(
               ourCRAddresses.get(ourCRAddressIndex));
        }
    }

    /**
     * Attempts to reconnect to Central Resolver by looking up it's location
     * under Service Director.
     */
    private void reconnectToCentralResolverService()
    {
        ClientId newCRClientId = null;
        try {
            newCRClientId = getCentralResolverServiceLocation();

            LOG.info("Successfully looked up Central Resolver service '"
                     + CENTRAL_RESOLVER_SERVICE_NAME + "' with id: "
                     + newCRClientId);
        }
        catch (ServiceDirectorException e) {
            LOG.warning("Look up for Central Resolver service '"
                        + CENTRAL_RESOLVER_SERVICE_NAME + "' failed due to "
                        + "Service Director Exception: " + e);
        }

        if (newCRClientId != null &&
            !newCRClientId.equals(myCurrentCentralResolverId))
        {
            // Remove the current CentralResolver from our root channels.
            myResolverInputChannel.removePublisher(myCurrentCentralResolverId);
            myResolverOutputChannel.removeSubscriber(myCurrentCentralResolverId);

            LOG.info("Attempting to connect to the CentralResolver at new location: "
                     + newCRClientId.getAddr());

            // Add the new CentralResolver id to the root channels. This would
            // trigger connection attempts at the NetworkLayer.
            myResolverInputChannel.addPublisher(newCRClientId);
            myResolverOutputChannel.addSubscriber(newCRClientId);

            myCurrentCentralResolverId = newCRClientId;
        }
        else {
            LOG.info("Attempting to connect to CentralResolver at existing location: "
                     + myCurrentCentralResolverId.getAddr());
        }
    }

    /**
     * Attempts to switch to the next CentralResolver from the list
     * of configured CentralResolver addresses.
     */
    private void failoverToNextCentralResolverHost()
    {
        ClientId currentId = getConfiguredCentralResolverClientId(ourCRAddressIndex);

        // Get the index of the next CentralResolver address.
        ourCRAddressIndex = (ourCRAddressIndex + 1) % ourCRAddresses.size();
        ClientId nextId = getConfiguredCentralResolverClientId(ourCRAddressIndex);

        if (!nextId.equals(currentId)) {
            LOG.info("Attempting to connect to the CentralResolver at "
                     + nextId.getAddr());

            // Remove the current CentralResolver from our root channels.
            myResolverInputChannel.removePublisher(currentId);
            myResolverOutputChannel.removeSubscriber(currentId);

            // Add the new CentralResolver to the root channels. This would
            // trigger connection attempts at the NetworkLayer.
            myResolverInputChannel.addPublisher(nextId);
            myResolverOutputChannel.addSubscriber(nextId);

            // Update the current Central Resolver client id.
            myCurrentCentralResolverId = nextId;
        }
    }

    /**
     * @return The channel this ResolverClient uses to send to its
     *  DomainResolver.
     */
    public PublisherChannel getResolverPublisherChannel()
    {
        return myResolverOutputChannel;
    }

    /**
     * @return The channel this ResolverClient uses to receive from its
     *  DomainResolver.
     */
    public SubscriberChannel getResolverSubscriberChannel()
    {
        return myResolverInputChannel;
    }

    /**
     * Gets the depth of this ResolverClient in the hierarchy of
     * resolvers. If we're connecting to the CentralResolver, the
     * depth is 0, if we are connecting to a DomainResolver whose
     * parent is the CentralResolver our depth is 1, etc.
     *
     * @return This ResolverClient's depth.
     */
    public int getResolverHierarchyDepth()
    {
        if (myParentResolver == null) {
            return 0;
        }
        else {
            return 1 + myParentResolver.getResolverHierarchyDepth();
        }
    }

    /**
     * Returns true if this ResolverClient is currently replaying requests
     * to the resolver, false otherwise.
     */
    public boolean isReplayingRequests()
    {
        return myShouldReplayRequests;
    }

    /**
     * Enable/disable the mode that allows this ResolverClient to replay
     * requests to the Resolver.
     */
    public void setReplayRequests(boolean allowReplay)
    {
        myShouldReplayRequests = allowReplay;
    }

    /**
     * Connects to the DomainResolver. If the connection doesn't immediately
     * succeed, or succeeds but later goes down, the ResolverClient will
     * periodically try to re-connect.
     *
     * @param shouldLog Indicates whether connection attempts should be logged.
     */
    public void connect(boolean shouldLog)
    {
        // We want to be in a connected state.
        myShouldBeConnected = true;

        if (myParentResolver != null) {
            if (shouldLog) {
                LOG.info("Attempting to connect to resolver for domain "
                         + myResolverDomain);
            }

            // If we have parent resolver, register our DomainResolver
            // channels with Central Resolver.
            //
            // Note: We allow our registration requests to be replayed
            // to parent resolver by turning on replay mode for now.
            // This makes us replay requests for Domain Resolver
            // periodically when it goes unreachable which in
            // practice should be rare. See Prop#88782 for details.
            //
            myParentResolver.setReplayRequests(true);
            myResolverOutputChannel.register(myParentResolver);
            myResolverInputChannel.register(myParentResolver);
            myParentResolver.setReplayRequests(false);
        }
        else {
            if (shouldLog) {
                LOG.info("Attempting to connect to the Central Resolver at "
                         + myCurrentCentralResolverId);
            }

            // If we are talking to the CentralResolver, we need to send
            // it a CRConnect message so that it knows it should open up a
            // heartbeat session with us.
            myResolverOutputChannel.send(
                new SwiftMessage.CRConnect(
                    SwiftProperties.SWIFT_VERSION, myClientId));
            myResolverMessagesSentStats.incrementCRConnectMsgCount();
        }

        // Start the HbSession so that we know to reconnect if we don't
        // end up receiving any heartbeats.
        myHbScheduler.register(myHbSession);
    }

    /**
     * Connects to the DomainResolver. If the connection doesn't immediately
     * succeed, or succeeds but later goes down, the ResolverClient will
     * periodically try to re-connect. Always logs connection attempts.
     */
    public void connect()
    {
        // Always log by default.
        connect(true);
    }

    /**
     * Disconnects from the DomainResolver. Also unregisters all the
     * currently registered channels, so only call this when you're shutting
     * everything down.
     */
    public void disconnect()
    {
        if (myParentResolver == null) {
            LOG.info("Disconnecting from the CentralResolver.");
        }
        else {
            LOG.info("Disconnecting from resolver for domain "
                     + myResolverDomain);
        }

        myDispatcher.unregisterReceiver(ResolverClient.this);

        // Stop all the publisher/subscriber channels so that we close
        // the underlying connections and leave the multicast channels.
        // Note that instead of unregistering the channels individually,
        // we explicitly stop them since unregister generates unpublish
        // unsubscribe messages. We only want to send a single Disconnect
        // message to the resolver after stopping all channels.
        stopAllChannels();

        // Send a Disconnect message to the resolver.
        myResolverOutputChannel.send(new SwiftMessage.Disconnect(myClientId));
        myResolverMessagesSentStats.incrementDisconnectMsgCount();

        // turn off the HbSession so we don't try to reconnect later
        myHbScheduler.unregister(myHbSession);

        // set the connected state to false
        myHasResolverConnection = false;

        if (myParentResolver != null) {

            // try to disconnect from our Namespace Resolver
            myResolverOutputChannel.unregister(myParentResolver);
            myResolverInputChannel.unregister(myParentResolver);
        }
        else {
            //
            // Since channels with Central Resolver are not part of the
            // channel database, we do not need to unregister them.
            // We can directly stop these channels.
            //
            myResolverOutputChannel.stop();
            myResolverInputChannel.stop();
        }

        myShouldBeConnected = false;

        // Clear our channel registries.
        myRegexChannelRegistry.clear();
        myPublisherChannelRegistry.clear();
        mySubscriberChannelRegistry.clear();
    }

    /**
     * @return True if the ResolverClient has an open connection to its
     *  DomainResolver and has been receiving heartbeats from it.
     */
    public boolean isConnected()
    {
        return myHasResolverConnection;
    }

    /**
     * Checks if the given channel is currently supposed to be registered.
     *
     * @param channel The channel to check.
     * @return True if the channel is currently active, or if it's waiting
     *  for an ID from the DomainResolver.
     */
    private boolean wasRegistered(NamedChannel channel)
    {
        return channel.isStarted() || myChannelsWaitingForId.contains(channel);
    }

    /**
     * Checks if the registration request can be sent to the resolver for
     * the specified channel.
     *
     * @param channel The channel to be registered.
     * @return true if we should send the registration request to the resolver.
     */
    private boolean shouldRegister(NamedChannel channel)
    {
        final String namespace = channel.getNamespace();
        NamedChannel existingChannel =
            getChannel(namespace, channel.direction());

        if (existingChannel != null && !existingChannel.equals(channel)) {
            throw new IllegalStateException(
                "Cannot register same namespace "
                + namespace
                + " using two different channels"
            );
        }

        if (existingChannel != null
            && !myShouldReplayRequests)
        {
            // If this channel is a DurablePublisherChannel, we need to
            // register this channel until the registration succeeds.
            if (channel instanceof DurablePublisherChannel) {
                if (((DurablePublisherChannel) channel).isRegistered()) {
                    return false;
                }
            }
            // Otherwise, check if this channel was already registered.
            else if (wasRegistered(existingChannel)) {
                if (LOG.isLoggable(Level.FINE)) {
                    LOG.log(Level.FINE,
                            "Not registering the channel on "
                            + channel.getNamespace() + " since it is already "
                            + (channel.isStarted() ? "started."
                                : "registered and waiting for ChannelId from resolver."));
                }
                return false;
            }
        }

        myChannelsWaitingForId.add(channel);
        return true;
    }

    /**
     * Checks if the unregistration request can be sent to the resolver for
     * the specified channel.
     *
     * @param channel Channel to be unregistered.
     * @return true if we should send the unregistration request to the
     *         resolver.
     */
    private boolean shouldUnregister(NamedChannel channel)
    {
        final String namespace = channel.getNamespace();
        NamedChannel existingChannel =
            getChannel(namespace, channel.direction());

        if (existingChannel == null) {
            throw new IllegalStateException(
                "Attempt to unregister a channel for namespace "
                + namespace + " and direction " + channel.direction()
                + " though it was not previously registered."
            );
        }

        if (existingChannel != channel) {
            throw new IllegalStateException(
                "Tried to unregister a channel for namespace "
                + namespace
                + " that is having different identity from"
                + " the previously registered channel"
            );
        }

        if (!myShouldReplayRequests && !wasRegistered(channel)) {
            // We have already unregistered this channels and so we
            // do not need to unregister it again.
            return false;
        }

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Stopping the " + channel.getClass().getSimpleName()
                    + " for the namespace " + channel.getNamespace());
        }

        channel.stop();
        myChannelsWaitingForId.remove(channel);

        // Return true to indicate that the channel is stopped and
        // we can proceed to send unregistration request to the
        // resolver.
        return true;
    }

    /**
     * Returns the channel corresponding to specified namespace and direction.
     *
     * @param namespace The given namespace.
     * @param direction The direction of the channel to be retrieved.
     */
    private NamedChannel getChannel(String namespace, ChannelDirection direction)
    {
        switch (direction) {

        case OUTPUT:
            return myPublisherChannelRegistry.get(namespace);

        case INPUT:
            return mySubscriberChannelRegistry.get(namespace);

        case REGEX_INPUT:
            return myRegexChannelRegistry.get(namespace);

        default:
            throw new IllegalArgumentException(
                "Cannot retrieve a channel for namespace "
                + namespace
                + " and unknown direction "
                + direction
            );
        }
    }

    /**
     * Stops all the input, output and regex channels that we had
     * registered earlier. Note that we do not send any unpublish
     * or unsubscribe messages to the resolver in this case.
     */
    private void stopAllChannels()
    {
        for (NamedChannel channel : myPublisherChannelRegistry.values()) {
            channel.stop();
        }
        for (NamedChannel channel : mySubscriberChannelRegistry.values()) {
            channel.stop();
        }
        for (NamedChannel channel : myRegexChannelRegistry.values()) {
            channel.stop();
        }
    }

    /**
     * Enables the given channel for sending and sends a PUBLISH request
     * to the DomainResolver if necessary.
     *
     * @param channel The channel to publish.
     */
    public void publish(PublisherChannel channel)
    {
        final String namespace = channel.getNamespace();

        if (shouldRegister(channel)) {

            myPublisherChannelRegistry.put(namespace, channel);

            if (channel.isDurable()) {
                myDurableNamespacesPublished.add(namespace);
            }

            //
            // Attempt to send a Publish request to the resolver only if
            // connection with the resolver is currently UP, in which case
            // myHasResolverConnection is set. If we are not currently
            // connected to the resolver, we simply return for now and
            // replay this request later on when we get connected to the
            // resolver.
            //
            if (myHasResolverConnection) {

                final TransportType transport = channel.getTransportType();
                InetAddress mcastAddr = null;

                if (transport == MULTICAST) {
                    mcastAddr = SwiftConfig.getConfig(namespace)
                        .getMulticastSocketAddress()
                        .getAddress();
                }

                if (channel instanceof DurablePublisherChannel) {
                    DurablePublisherChannel publisher =
                        (DurablePublisherChannel) channel;

                    sendDurablePublish(
                        namespace, transport, mcastAddr,
                        publisher.determineRegistrationAction(),
                        publisher.getClientRequestKey(),
                        publisher.getSessionKey());
                }
                else {
                    sendPublish(namespace, transport, mcastAddr);
                }
            }
        }

        // Clear this namespace from our pending unpublications.
        myNamespacesPendingUnpublication.remove(namespace);
    }

    /**
     * Sends a publish message to the resolver for given namespace and
     * transport type.
     *
     * @param namespace The given namespace.
     * @param transport The given transport type.
     * @param mcastAddr The multicast address on which the publisher want
     *                  to send the updates.
     */
    private void sendPublish(
        String namespace, TransportType transport, InetAddress mcastAddr)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Sending publish to the resolver for namespace "
                    + namespace + " with transport type "
                    + transport + " and multicast address "
                    + mcastAddr);
        }

        myResolverOutputChannel.send(
            new SwiftMessage.Publish(
                myClientId, namespace, transport, mcastAddr));

        myResolverMessagesSentStats.incrementPublishMsgCount();
    }

    /**
     * Sends a DurablePublish message to the resolver for given namespace.
     *
     * @param namespace  The given namespace.
     * @param transport  The given transport type.
     * @param mcastAddr  The multicast address on which the publisher
     *                   want to send the updates.
     * @param action     The NamespaceRegistrationAction that
     *                   is requested by the publisher.
     * @param clientKey  The client registration key of the publisher.
     * @param sessionKey The session key used by the publisher.
     */
    private void sendDurablePublish(
        String namespace, TransportType transport,
        InetAddress mcastAddr, NamespaceRegistrationAction action,
        long clientKey, int sessionKey)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Sending DurablePublish to the resolver for namespace "
                    + namespace + " with transport type "
                    + transport + " and multicast address " + mcastAddr
                    + ", action " + action
                    + ", clientKey " + clientKey
                    + " and sessionKey " + sessionKey);
        }

        final String snapshotLocation =
            SwiftConfig.getConfig(namespace).getSnapshotLocation();

        SwiftMessage.DurablePublishRequest msg =
            new SwiftMessage.DurablePublishRequest(
                myClientId, namespace, transport, mcastAddr,
                action, clientKey, sessionKey, snapshotLocation);

        myResolverOutputChannel.send(msg);
        myResolverMessagesSentStats.incrementDurablePublishReqMsgCount();
    }

    /**
     * Disables the given channel for sending; sends an UNPUBLISH request
     * to the DomainResolver if necessary.
     *
     * @param channel The channel to unpublish.
     */
    public void unpublish(PublisherChannel channel)
    {
        if (shouldUnregister(channel)) {

            final String namespace = channel.getNamespace();
            final TransportType transport = channel.getTransportType();

            myPublisherChannelRegistry.remove(namespace);

            if (channel.isDurable()) {
                myDurableNamespacesPublished.remove(namespace);
            }

            //
            // Attempt to send Unpublish request to the resolver only if
            // connection with the resolver is currently UP, in which case
            // myHasResolverConnection is set. If we are not currently
            // connected to the resolver, we simply cache this unpublication
            // request and replay this request later on when we get connected
            // to the resolver.
            //
            if (myHasResolverConnection) {

                if (channel.isDurable()) {
                    sendDurableUnpublish(namespace, transport);
                }
                else {
                    sendUnpublish(namespace, transport);
                }
            }
            else {
                myNamespacesPendingUnpublication.put(namespace, transport);
            }
        }
    }

    /**
     * Sends the unpublication notification to the resolver for a given
     * namespace and transport.
     *
     * @param namespace The given namespace.
     * @param transport The transport used to publish the given namespace.
     */
    private void sendUnpublish(String namespace, TransportType transport)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(
                Level.FINEST,
                "Sending unpublish to the resolver for namespace "
                + namespace + " and transport type " + transport
            );
        }

        myResolverOutputChannel.send(
            new SwiftMessage.Unpublish(
                myClientId, namespace, transport.serialForm
            )
        );
        myResolverMessagesSentStats.incrementUnpublishMsgCount();
    }

    /**
     * Sends a DurableUnpublish message to the resolver for the given
     * namespace and transport type.
     *
     * @param namespace The given namespace.
     * @param transport The transport used to publish the given namespace.
     */
    private void sendDurableUnpublish(String namespace, TransportType transport)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Sending DurableUnpublish to the resolver for namespace "
                    + namespace + ", transport type " + transport);
        }

        myResolverOutputChannel.send(
            new SwiftMessage.DurableUnpublishRequest(
                myClientId, namespace, transport)
        );
        myResolverMessagesSentStats.incrementDurableUnpublishReqMsgCount();
    }

    /**
     * Enables the given channel for receiving and sends a SUBSCRIBE request
     * to the DomainResolver if necessary.
     *
     * @param channel the channel to subscribe.
     */
    public void subscribe(SubscriberChannel channel)
    {
        final String namespace = channel.getNamespace();

        if (shouldRegister(channel)) {
            mySubscriberChannelRegistry.put(namespace, channel);

            if (myHasResolverConnection) {
                if (channel.isSubscribed()) {
                    sendSubscribe(namespace);
                }
                else {
                    // If the channel doesn't need to subscribe, then we
                    // only want to locate the publisher of this namespace
                    // to send requests.
                    sendLocatePublisherMessage(namespace);
                }
            }
        }

        myNamespacesPendingUnsubscriptions.remove(namespace);
    }

    /**
     * Sends a SUBSCRIBE/SUBSCRIBE_REGEX request to the DomainResolver.
     *
     * @param namespace the namespace for which we are sending the
     *                  subscribe request to the resolver.
     */
    private void sendSubscribe(String namespace)
    {
        // Do not send subscribe message for the subchannel namespaces.
        if (mySubchannelNamespaces.contains(namespace)) {
            return;
        }

        if (isWildcardNamespace(namespace)) {
            //
            // If this ResolverClient is actually used by a DomainResolver
            // to talk to CentralResolver, send a RegisterDomainResolver
            // message instead of SubscriberRegex since the registration
            // of DomainResolver is a special kind of regex subscription.
            //
            if (myIsRunningInResolverContext && myParentResolver == null) {

                LOG.info("Sending registration request to Central Resolver "
                         +  "for domain " + namespace);

                myResolverOutputChannel.send(
                    new SwiftMessage.RegisterDomainResolver(
                        myClientId,
                        namespace,
                        SwiftProperties.isForceDomainTakeOver()));
                myResolverMessagesSentStats.incrementRegisterResolverMsgCount();
                return;
            }

            LOG.info("Sending regex subscription request to resolver "
                     + "for namespace " + namespace);

            myResolverOutputChannel.send(
                new SwiftMessage.SubscribeRegex(myClientId, namespace));
            myResolverMessagesSentStats.incrementSubscribeRegexMsgCount();
        }
        else {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Sending Subscribe request to the resolver "
                        + "for namespace " + namespace);
            }

            myResolverOutputChannel.send(
                new SwiftMessage.Subscribe(myClientId, namespace));
            myResolverMessagesSentStats.incrementSubscribeMsgCount();
        }
    }

    /**
     * Sends a LocatePublisher request to the DomainResolver.
     *
     * @param namespace The namespace for which we want to find the set of
     *                  publishers.
     */
    private void sendLocatePublisherMessage(String namespace)
    {
        if (isWildcardNamespace(namespace)) {
            LOG.warning("We do not support LocatePublisher feature for wildcard "
                        + " namespace " + namespace);
            return;
        }

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Sending LocatePublisher message to the resolver for the"
                    + " namespace " + namespace);
        }

        myResolverOutputChannel.send(
            new SwiftMessage.LocatePublisher(myClientId, namespace));
        myResolverMessagesSentStats.incrementLocatePublisherMsgCount();
    }

    /**
     * Disables the given channel for receiving and sends an UNSUBSCRIBE
     * request to the DomainResolver if necessary.
     *
     * @param channel The channel to unsubscribe.
     */
    public void unsubscribe(SubscriberChannel channel)
    {
        final String namespace = channel.getNamespace();
        LOG.info("Received unsubscribe request for channel for namespace: " +
                 namespace);

        if (shouldUnregister(channel)) {
            mySubscriberChannelRegistry.remove(namespace);

            if (myHasResolverConnection) {
                sendUnsubscribe(namespace);
            }
            else {
                // Cache the unsubscribed namespace so that we could send the
                // unsubscribe request to the resolver later on when we get
                // connected.
                myNamespacesPendingUnsubscriptions.add(namespace);
            }
        }
    }

    /**
     * Sends an UNSUBSCRIBE/UNSUBSCRIBE_REGEX request to the DomainResolver.
     *
     * @param namespace The namespace for which unsubscribe request is sent.
     */
    public void unsubscribe(String namespace)
    {
        LOG.info("Received unsubscribe request for namespace: " + namespace);
        if (isWildcardNamespace(namespace)) {
            RegexSubscriberChannel regexCh =
                myRegexChannelRegistry.get(namespace);

            if (regexCh != null) {
                regexCh.unregister(this);
            }
        }
        else {
            SubscriberChannel subCh = mySubscriberChannelRegistry.get(namespace);

            if (subCh != null) {
                subCh.unregister(this);
            }
        }
    }

    /**
     * Sends a UNSUBSCRIBE/UNSUBSCRIBE_REGEX request to the DomainResolver.
     *
     * @param namespace the namespace for which we are sending the
     *                  subscribe request to the resolver.
     */
    private void sendUnsubscribe(String namespace)
    {
        LOG.info("Sending UNSUBSCRIBE for namespace: " + namespace);
        if (isWildcardNamespace(namespace)) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Sending UNSUBSCRIBE_REGEX to the resolver for"
                        + " the namespace " + namespace);
            }

            myResolverOutputChannel.send(
                new SwiftMessage.UnsubscribeRegex(myClientId, namespace));
            myResolverMessagesSentStats.incrementUnsubscribeRegexMsgCount();
        }
        else {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Sending UNSUBSCRIBE to the resolver for the namespace "
                        + namespace);
            }

            myResolverOutputChannel.send(
                new SwiftMessage.Unsubscribe(myClientId, namespace));
            myResolverMessagesSentStats.incrementUnsubscribeMsgCount();
        }
    }

    /**
     * Enables the given regex channel for receiving; sends a subscribe
     * request to DomainResolver if necessary.
     *
     * @param channel The channel to subscribe.
     */
    public void subscribeRegex(RegexSubscriberChannel channel)
    {
        final String namespace = channel.getNamespace();

        if (shouldRegister(channel)) {
            myRegexChannelRegistry.put(namespace, channel);

            if (myHasResolverConnection) {
                sendSubscribe(namespace);
            }
        }

        myNamespacesPendingUnsubscriptions.remove(namespace);
    }

    /**
     * Disables the given regex channel for receiving; sends an
     * UNSUBSCRIBE_REGEX request to the DomainResolver if necessary.
     * Also unsubscribes all currently subscribed channels that match
     * the given regex!
     *
     * @param channel The channel to unsubsscribe.
     */
    public void unsubscribeRegex(RegexSubscriberChannel channel)
    {
        final String regexNamespace = channel.getNamespace();

        if (shouldUnregister(channel)) {
            myRegexChannelRegistry.remove(regexNamespace);

            // For this regex channel, we first unsubscribe each of the
            // subchannels.
            for (SubscriberChannel ch : channel.getSubChannels()) {
                unsubscribe(ch);
                mySubchannelNamespaces.remove(ch.getNamespace());
            }

            if (myHasResolverConnection) {
                // We now unregister the RegexSubscriberChannel as well.
                sendUnsubscribe(regexNamespace);
            }
            else {
                // Cache the unsubscribed namespace so that we could send the
                // unsubscribe request to the resolver later on when we get
                // connected.
                myNamespacesPendingUnsubscriptions.add(regexNamespace);
            }
        }
    }

    /**
     * Instantiates a publisher channel for the given namespace if not
     * already present.
     *
     * @param namespace The namespace for which a publisher channel is to
     *                  be instantiated.
     * @return The publisher channel for the given namespace.
     */
    public PublisherChannel instantiatePublisherChannel(String namespace)
    {
        PublisherChannel ch = myPublisherChannelRegistry.get(namespace);

        if (ch == null) {

            // Publisher channels should not initiate a TCP connection.
            TCPNetworkChannel tcpChannel = new TCPNetworkChannel(
                myTCPNetworkLayer,
                false,
                myDispatcher,
                myReceivingChannelRegistry
            );

            MulticastNetworkChannel mcastChannel = null;
            final TransportType transport = determineTransportType(namespace);

            if (transport == MULTICAST) {
                final SwiftConfig config = SwiftConfig.getConfig(namespace);
                if (config.getMulticastSocketAddress() == null) {
                    config.setMulticastAddressFromOpenRange();
                }

                mcastChannel = new MulticastNetworkChannel(
                    myMulticastNetworkLayer,
                    config.getMulticastSocketAddress(),
                    myDispatcher,
                    myReceivingChannelRegistry
                );
            }

            if (isDurable(namespace)) {
                ch = new DurablePublisherChannel(
                    namespace, tcpChannel, mcastChannel,
                    myDispatcher, transport, myClientId,
                    mySwiftEventQueueCallback,
                    myNamespaceStatusCallback,
                    myReceivingChannelRegistry
                );
            }
            else {
                ch = new PublisherChannel(
                    namespace, tcpChannel,
                    mcastChannel, myDispatcher,
                    transport, myReceivingChannelRegistry,
                    myClientId

                );
            }

            // Set the ReceiveCallback to be used when this channel receives
            // request messages.
            ch.setReceiveCallback(mySwiftReceiveCallback);
            ch.register(this);
        }
        return ch;
    }

    /**
     * Instantiates a subscriber channel for the given namespace if not already
     * present.
     *
     * @param namespace The namespace for which a subscriber channel is to be
     *                  instantiated.
     * @param shouldSubscribe Flag to indicate whether this channel should
     *                        actually subscribe to the given namespace or
     *                        it will be used only for sending requests.
     * @return The subscriber channel for the given namespace.
     */
    public SubscriberChannel instantiateSubscriberChannel(
        String namespace, boolean shouldSubscribe)
    {
        SubscriberChannel ch = mySubscriberChannelRegistry.get(namespace);
        if (ch == null) {

            //
            // We do not have the transport information yet, so we do not
            // create NetworkChannels here. The required channels will be
            // created when we receive the ReceiverChannelId message from
            // resolver which also provides other necessary information to
            // setup these NetworkChannels.
            //
            if (isDurable(namespace)) {
                ch = new DurableSubscriberChannel(
                    namespace, null, null, null, myDispatcher,
                    mySwiftReceiveCallback,
                    mySwiftEventQueueCallback,
                    myNamespaceStatusCallback,
                    myClientId,
                    myReceivingChannelRegistry);
            }
            else {
                ch = new SubscriberChannel(namespace, null, null, null,
                    myDispatcher, mySwiftReceiveCallback,
                    myReceivingChannelRegistry, myClientId);
            }

            // If this channel is used only to send requests currently,
            // disable subscription for this channel.
            if (!shouldSubscribe) {
                ch.disableSubscription();
            }
            ch.enableSendingRequests();
            ch.register(this);
        }

        return ch;
    }

    /**
     * Enables subscription for the given SubscriberChannel.
     *
     * @param channel The SubscriberChannel that need to be enabled
     *                for subscription.
     */
    public void enableSubscription(SubscriberChannel channel)
    {
        if (!channel.isSubscribed()) {
            channel.enableSubscription();

            //
            // Note that we want to send a subscribe message here irrespective
            // of whether we have already sent it. Because, we are enabling
            // this channel to receive and hence should inform the resolver to
            // notify publishers about our subscription.
            //
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Sending SUBSCRIBE to the resolver for the namespace "
                        + channel.getNamespace());
            }

            myResolverOutputChannel.send(
                new SwiftMessage.Subscribe(myClientId, channel.getNamespace()));
            myResolverMessagesSentStats.incrementSubscribeMsgCount();
        }
    }

    /**
     * Instantiates a regex channel for the specified namespace if not already
     * present.
     *
     * @param namespace The namespace for which a regex channel is to be
     *                  instantiated.
     * @return The regex channel for the specified regex namespace.
     */
    public RegexSubscriberChannel instantiateRegexChannel(String namespace)
    {
        RegexSubscriberChannel regexCh = myRegexChannelRegistry.get(namespace);

        if (regexCh == null) {
            regexCh = new RegexSubscriberChannel(namespace,
                                                 true,
                                                 myDispatcher,
                                                 myReceivingChannelRegistry,
                                                 myClientId);
            regexCh.register(this);
        }

        return regexCh;
    }

    /**
     * Unregisters the specified NamedChannel and removes it from our state.
     */
    public void deleteChannel(NamedChannel channel)
    {
        if (channel != null) {
            channel.unregister(this);
        }
    }

    /**
     * Checks whether this client is subscribed to a given namespace or not.
     *
     * @return true if this client has subscribed to the given namespace,
     *         false otherwise.
     */
    public boolean isSubscribed(String namespace)
    {
        return mySubscriberChannelRegistry.containsKey(namespace)
               || myRegexChannelRegistry.containsKey(namespace);

    }

    /**
     * Returns the publisher channel for the specified namespace.
     */
    public PublisherChannel getPublisherChannel(String namespace)
    {
        return myPublisherChannelRegistry.get(namespace);
    }

    /**
     * Returns the subscriber channel for the specified namespace.
     */
    public SubscriberChannel getSubscriberChannel(String namespace)
    {
        return mySubscriberChannelRegistry.get(namespace);
    }

    /**
     * Delivers DomainStatus via {@link SwiftNamespaceStatusCallback}.
     * This indicates the current status of this domain's durable
     * publisher registrations and if we are connected to the resolver.
     */
    private void deliverDomainStatus()
    {
        if (myNamespaceStatusCallback == null) {
            return;
        }

        boolean deliverStatus = false;

        // Deliver domain status notification if we have any durable
        // publications.
        if (!myDurableNamespacesPublished.isEmpty()) {
            deliverStatus = true;
        }

        // Since the DomainResolver need to know about the status of
        // root domain, deliver domain status if this ResolverClient is
        // talking to the parent resolver.
        if (myParentResolver == null) {
            deliverStatus = true;
        }

        if (deliverStatus) {
            boolean isUp =
                myHasResolverConnection && myIsDurableRegistrationsValid;

            if (isUp) {
                myNamespaceStatusCallback.domainUp(myResolverDomain);
            }
            else {
                myNamespaceStatusCallback.domainDown(myResolverDomain);
            }
        }
    }

    /**
     * Replays the most recent publish/subscribe requests
     * for each namespace.
     */
    private void replayRequests()
    {
        LOG.info("Replaying requests to the resolver for domain "
                 + myResolverDomain);

        // We first send a HEARTBEAT message to the resolver
        // so that it knows we are alive.
        myResolverOutputChannel.send(
            new SwiftMessage.ClientHeartbeat(myClientId));
        myResolverMessagesSentStats.incrementClientHeartbeatMsgCount();

        //
        // Before we replay requests and re-sync with resolver, we clear
        // all those peers which are currently disconnected from us because
        // some of them could be stale. If a peer is actually alive, we
        // would anyway connect back to it when we re-sync with resolver.
        //
        clearDisconnectedPeers();
        myShouldReplayRequests = true;

        for (PublisherChannel pubCh : myPublisherChannelRegistry.values()) {
            pubCh.register(this);
        }

        // Replay our pending unpublications, if any.
        if (!myNamespacesPendingUnpublication.isEmpty()) {
            for (Map.Entry<String, TransportType> entry :
                myNamespacesPendingUnpublication.entrySet())
            {
                if (isDurable(entry.getKey())) {
                    sendDurableUnpublish(entry.getKey(),
                                         entry.getValue());
                }
                else {
                    sendUnpublish(entry.getKey(), entry.getValue());
                }
            }
            myNamespacesPendingUnpublication.clear();
        }

        for (SubscriberChannel ch : mySubscriberChannelRegistry.values()) {
            ch.register(this);
        }

        for (RegexSubscriberChannel ch : myRegexChannelRegistry.values()) {
            ch.register(this);
        }

        // Replay our pending unsubscriptions, if any.
        if (!myNamespacesPendingUnsubscriptions.isEmpty()) {

            for (String namespace : myNamespacesPendingUnsubscriptions) {
                sendUnsubscribe(namespace);
            }

            myNamespacesPendingUnsubscriptions.clear();
        }

        myShouldReplayRequests = false;
    }

    /**
     * Starts the specified NamedChannel with the given ChannelId.
     *
     * @param channel The channel to be started.
     * @param channelId The ChannelId to be used to start the given channel.
     */
    private void startChannel(NamedChannel channel, ChannelId channelId)
    {
        myChannelsWaitingForId.remove(channel);

        final ChannelId existingChId = channel.getChannelId();

        if (existingChId != null && !existingChId.equals(channelId)) {
            throw new RegistryModifiedException(
                "Cannot assign a ChannelId " + channelId
                + " to the namespace " + channel.getNamespace()
                + ", which has previously been assigned "
                + "a different ChannelId " + existingChId
                + "; This could mean that the resolver registry is modified."
            );
        }

        if (!channel.isStarted()) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Starting a " + (channel.isDurable() ? "durable " : "")
                        + channel.direction() + " channel on "
                        + channel.getNamespace() + " with the ChannelId: "
                        + channelId);
            }
            channel.start(channelId);
        }
    }

    /**
     * Configures the given SubscriberChannel with given multicast address.
     *
     * <p>This method also handles the case where the SubscriberChannel
     * already has a multicast address assigned but is different from the
     * newly received address.
     *
     * @param subCh The SubscriberChannel for which we want to configure
     *              the multicast address.
     * @param mcastAddr The multicast address to be set for the given channel.
     */
    private void configureSubscriberMulticastAddress(SubscriberChannel subCh,
                                                     InetAddress mcastAddr)
    {
        String existingMcastAddr =
            SwiftConfig.getConfig(subCh.getNamespace()).getMulticastAddress();

        // Set the new multicast address in the config.
        SwiftConfig.getConfig(subCh.getNamespace()).setMulticastAddress(
            mcastAddr.getHostAddress());

        //
        // In case the new address is different from currently used address,
        // we can safely assume that the publisher has changed the multicast
        // address for this namespace because DomainResolver will not allow
        // the same namespace to be published over two addresses at the
        // same time. So, we need to handle this change in the address.
        //
        if (existingMcastAddr != null
            && !existingMcastAddr.equals(mcastAddr.getHostAddress()))
        {
            LOG.info("Switching the multicast address for namespace "
                     + subCh.getNamespace() + " from " + existingMcastAddr
                     + " to " + mcastAddr.getHostAddress());
            subCh.pickMulticastAddressChange(myMulticastNetworkLayer);
        }
    }

    /**
     * Removes the disconnected peers from state.
     */
    private void clearDisconnectedPeers()
    {
        for (ClientId clientId : myDisconnectedPeers) {
            // Check if we are still not connected to this peer.
            if (!myTCPNetworkLayer.isConnected(clientId)) {
                removePeer(clientId);
            }
        }

        myDisconnectedPeers.clear();
        myPeersTimedoutWithResolver.clear();
    }

    /**
     * Removes a client from our state and clears its connection.
     *
     * @param peerId The ClientId of the peer to be removed.
     */
    private void removePeer(ClientId peerId)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Removing the peer " + peerId + " from state.");
        }

        for (PublisherChannel pubCh : myPublisherChannelRegistry.values()) {
            pubCh.removeSubscriber(peerId);
        }

        for (SubscriberChannel subCh : mySubscriberChannelRegistry.values()) {
            subCh.removePublisher(peerId);
        }

        // Since the resolver channels are not part of channel registry,
        // we need to remove client from resolver channels explicitly.
        myResolverInputChannel.removePublisher(peerId);
        myResolverOutputChannel.removeSubscriber(peerId);
    }

    /**
     * A bit of special handling is needed for namespaces, we haven't
     * actually subscribed to, but match the regex namespace we would have
     * subscribed to earlier. Note that we receive ChannelId for such
     * specific namespaces from the resolver. In that case, we need to
     * create an SubscriberChannel for this namespace and add it to the
     * list of subchannels for RegexSubscriberChannel.
     *
     * @param namespace The non-regex namespace for which we received the
     *                  ChannelId message.
     * @param channelId The channelId in the ChannelId message received.
     * @param transportType The transportType for which ChannelId is received.
     * @param mcastAddr The multicast address assigned for the given namespace.
     *                  This will be null if transportType is TCP.
     */
    private void handleMatchingRegexSubscription(
        String namespace,
        ChannelId channelId,
        NamedChannelDatabase.TransportType transportType,
        InetAddress mcastAddr)
    {
        // for each currently registered RegexSubscriberChannel
        for (String regex : myRegexChannelRegistry.keySet()) {
            Pattern p = Pattern.compile(regex);

            // Check if the given namespace matches this regex.
            if (p.matcher(namespace).matches()) {
                RegexSubscriberChannel regexChannel =
                    myRegexChannelRegistry.get(regex);

                SubscriberChannel subChannel =
                    mySubscriberChannelRegistry.get(namespace);

                // Create a new SubscriberChannel if necessary
                if (subChannel == null) {
                    //
                    // The sub channel should mimic the behavior of
                    // RegexChannel with respect to initiating connection
                    // with the remote peers.
                    //
                    boolean shouldConnect =
                        regexChannel.shouldSubChannelsInitiateTcpConnection();

                    TCPNetworkChannel tcpNetworkChannel = new TCPNetworkChannel(
                         myTCPNetworkLayer, shouldConnect,
                         myDispatcher, myReceivingChannelRegistry
                    );

                    MulticastNetworkChannel mcastNetworkChannel = null;

                    if (transportType == MULTICAST) {
                        // Set the new multicast address in the config.
                        SwiftConfig.getConfig(namespace).setMulticastAddress(
                            mcastAddr.getHostAddress());

                        mcastNetworkChannel = new MulticastNetworkChannel(
                            myMulticastNetworkLayer,
                            SwiftConfig.getConfig(namespace)
                                       .getMulticastSocketAddress(),
                            myDispatcher,
                            myReceivingChannelRegistry
                        );
                    }

                    if (isDurable(namespace)) {
                        subChannel = new DurableSubscriberChannel(
                            namespace,
                            transportType,
                            tcpNetworkChannel,
                            mcastNetworkChannel,
                            myDispatcher,
                            mySwiftReceiveCallback,
                            mySwiftEventQueueCallback,
                            myNamespaceStatusCallback,
                            myClientId,
                            myReceivingChannelRegistry);
                    }
                    else {
                        subChannel = new SubscriberChannel(
                            namespace,
                            transportType,
                            tcpNetworkChannel,
                            mcastNetworkChannel,
                            myDispatcher,
                            mySwiftReceiveCallback,
                            myReceivingChannelRegistry,
                            myClientId);
                    }

                    mySubscriberChannelRegistry.put(namespace, subChannel);
                }
                else {
                    // If there is a channel already and transport type is
                    // MULTICAST, configure the subchannel with the newly
                    // received multicast address.
                    if (transportType == MULTICAST) {
                        configureSubscriberMulticastAddress(subChannel, mcastAddr);
                    }
                }

                // Enable this channel to send requests to the publisher.
                subChannel.enableSendingRequests();

                // Start the new channel if necessary.
                startChannel(subChannel, channelId);

                // Finally, put it into the RegexSubscriberChannel
                // as a matching subchannel.
                regexChannel.addSubChannel(subChannel);

                // Note that we need to make a note of all the sub channel
                // namespaces so that when we replay our subscriptions to the
                // resolver, we only want to replay the user-level regex
                // subscriptions, not the individual sub channel subscriptions.
                mySubchannelNamespaces.add(namespace);
            }
        }
    }

    /**
     * Determines the transport type to be used for sending or receiving
     * messages for the specified namespace.
     *
     * @param namespace The specified namespace.
     */
    private static TransportType determineTransportType(String namespace)
    {
        SwiftConfig config = SwiftConfig.getConfig(namespace);
        String transportName = config.getTransport();

        if (transportName == null) {
            transportName = SwiftProperties.getTransportProtocol();
        }

        if ((transportName == null)
            || transportName.equals(TRANSPORT_TYPE_MCAST))
        {
            return MULTICAST;
        }
        else if (transportName.equals(TRANSPORT_TYPE_TCP)) {
            return TCP;
        }
        else {
            if (LOG.isLoggable(Level.WARNING)) {
                LOG.warning("Namespace " + namespace
                            + " has unknown transport assigned: "
                            + transportName
                            + ", defaulting to use TCP transport");
            }
            return TCP;
        }
    }

    /**
     * Returns true if the given namespace ends with a wildcard character,
     * false otherwise.
     */
    private static boolean isWildcardNamespace(String namespace)
    {
        return namespace.endsWith(WILD_CARD_STRING);
    }

    /**
     * Returns true if the given namespace is durable.
     */
    private boolean isDurable(String namespace)
    {
        return SwiftConfig.getConfig(namespace).isDurable();
    }

    /**
     * Hooks up the ResolverClient's event handlers to its worker.
     */
    private void initHandlers()
    {
        // Handlers for internally generated events.
        myWorker.addClassHandler(HeartbeatSession.OutgoingHeartbeatEvent.class,
            new HeartbeatHandler());
        myWorker.addClassHandler(HeartbeatSession.TimeoutEvent.class,
            new TimeoutHandler());

        // Handlers for messages coming from the resolver.
        myWorker.addClassHandler(SwiftMessage.NotifyPublish.class,
            new NotifyPublishHandler());
        myWorker.addClassHandler(SwiftMessage.NotifySubscribe.class,
            new NotifySubscribeHandler());
        myWorker.addClassHandler(SwiftMessage.NotifyUnpublish.class,
            new NotifyUnpublishHandler());
        myWorker.addClassHandler(SwiftMessage.NotifyUnsubscribe.class,
            new NotifyUnsubscribeHandler());

        myWorker.addClassHandler(SwiftMessage.ClientRegistered.class,
            new ClientRegisteredHandler());
        myWorker.addClassHandler(SwiftMessage.ServerHeartbeat.class,
            new ServerHeartbeatHandler());

        myWorker.addClassHandler(SwiftMessage.SourceChannelId.class,
            new SourceChannelIdHandler());
        myWorker.addClassHandler(SwiftMessage.ReceiverChannelId.class,
            new ReceiverChannelIdHandler());
        myWorker.addClassHandler(SwiftMessage.RegexChannelId.class,
            new RegexChannelIdHandler());
        myWorker.addClassHandler(
            SwiftMessage.NotifyMulticastPublishRejected.class,
            new NotifyMulticastPublishRejectedHandler());

        myWorker.addClassHandler(
            SwiftMessage.NotifyPeerTimeoutWithResolver.class,
            new NotifyPeerTimeoutWithResolverHandler());

        myWorker.addClassHandler(
            SwiftMessage.NotifyPeerDisconnectedFromResolver.class,
            new NotifyPeerDisconnectedFromResolverHandler());

        myWorker.addClassHandler(
            SwiftMessage.NotifyTcpConnectionFailure.class,
            new NotifyTcpConnectionFailureHandler());

        myWorker.addClassHandler(SwiftMessage.DurablePublishResponse.class,
            new DurablePublishResponseHandler());
        myWorker.addClassHandler(SwiftMessage.PublisherRegistrationStatus.class,
            new PublisherRegistrationStatusHandler());

        // Handlers for the messages coming from CentralResolver.
        myWorker.addClassHandler(SwiftMessage.ClientVersionMismatch.class,
                                 new ClientVersionMismatchHandler());
    }

    /**
     * Receives events from the EventDispatcher and puts them onto the
     * ResolverClient's own private worker, if they apply to this
     * ResolverClient.
     */
    @Override
    public void handle(Object obj)
    {
        if (obj instanceof HeartbeatSession.HeartbeatEvent) {
            HeartbeatSession.HeartbeatEvent hbEvent =
                (HeartbeatSession.HeartbeatEvent) obj;

            // if the message is a hb message from our own
            // heartbeat session, we need to process it
            if (hbEvent.getSession().equals(myHbSession)) {
                myWorker.put(obj);

                return;
            }
        }
        else if (obj instanceof SwiftMessage) {

            if (obj instanceof SwiftMessage.NotifyTcpConnectionFailure ||
                obj instanceof SwiftMessage.NotifyPeerTimeoutWithResolver)
            {
                // We want to update each ResolverClient about
                // NotifyTcpConnectionFailure and
                // NotifyPeerTimeoutWithResolver notifications.
                myWorker.put(obj);
                return;
            }

            SwiftMessage msgEvent = (SwiftMessage) obj;

            // otherwise, if it's a message from our DomainResolver,
            // we need to process those too.
            if (myResolverInputChannel != null
                && myResolverInputChannel.equals(msgEvent.getChannel()))
            {
                myWorker.put(obj);
                return;
            }
        }
        // Otherwise ignore. This message was perhaps meant for other
        // registered receivers with the EventDispatcher.
    }
}
