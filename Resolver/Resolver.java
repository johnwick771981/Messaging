package johnwick771981.smart.swift;

import static johnwick771981.smart.swift.NamedChannelDatabase.ChannelDirection.INPUT;
import static johnwick771981.smart.swift.NamedChannelDatabase.ChannelDirection.OUTPUT;
import static johnwick771981.smart.swift.NamedChannelDatabase.ChannelDirection.REGEX_INPUT;
import static johnwick771981.smart.swift.NamedChannelDatabase.TransportType.MULTICAST;
import static johnwick771981.smart.swift.NamedChannelDatabase.TransportType.TCP;

import johnwick771981.common.jmx.DPlatformMBeanServer;
import johnwick771981.common.util.LogFactory;
import johnwick771981.common.util.ProcessInfo;
import johnwick771981.common.util.SameThreadWorker;
import johnwick771981.common.util.ShutdownTasks;
import johnwick771981.common.util.StatsCollector;
import johnwick771981.common.util.StatsCollectorScheduler;
import johnwick771981.common.util.TerminatingThreadGroup;
import johnwick771981.common.util.Worker;

import johnwick771981.smart.swift.NamedChannelDatabase.TransportType;
import johnwick771981.smart.swift.stats.SwiftResolverMessageStats;
import johnwick771981.smart.swift.stats.SwiftStatistics;
import johnwick771981.smart.swift.stats.SwiftStatsComputer;

import johnwick771981.sonar.transponder.AbstractResourceMBean;
import johnwick771981.sonar.transponder.Metric;
import johnwick771981.sonar.transponder.Resource;
import johnwick771981.sonar.transponder.ResourceMBean;
import johnwick771981.sonar.transponder.SonarMBeanAttributeInfo;
import johnwick771981.sonar.transponder.SonarMBeanInfo;
import johnwick771981.sonar.transponder.Transponder;
import johnwick771981.sonar.transponder.TransponderProperties;

import java.io.File;
import java.io.IOException;
import java.io.Serializable;

import java.net.InetAddress;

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
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Pattern;

import javax.management.NotCompliantMBeanException;
import javax.management.StandardMBean;

/**
 * Resolver services requests from a ResolverClient and keeps track of
 * namespace to ChannelId mappings and lists of currently connected publishers
 * and subscribers. It does the required processing for publish/subscribe
 * requests from the clients and sends required notifications and channel
 * information to peers.
 */
public class Resolver implements EventReceiver
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(Resolver.class);

    /**
     * Cache this array to avoid creating multiple copies.
     */
    private static final NamedChannelDatabase.TransportType[] ourTransportTypes =
        NamedChannelDatabase.TransportType.values();

    /**
     * Cache this array to avoid creating multiple copies.
     */
    private static final NamedChannelDatabase.ChannelDirection[] ourChannelDirections =
        NamedChannelDatabase.ChannelDirection.values();

    /**
     * The namespace prefix used for resolver specific publisher and
     * subscriber channels.
     */
    protected static final String RSV_PREFIX = "/rsv/";

    protected static final String SEPARATOR = "/";

    /**
     * ClientId of this DomainResolver.
     */
    private final ClientId myClientId;

    /**
     * The underlying network implementation used by this resolver's channels
     * to communicate with its clients.
     */
    protected final TCPNetworkLayer myNetworkLayer;

    /**
     * Registry which maintains the mapping from NetworkChannel to the
     * corresponding NamedChannel which is registered to receive messages
     * arrived on that NetworkChannel.
     */
    private final ReceivingChannelRegistry myReceivingChannelRegistry =
        new ReceivingChannelRegistry();

    /**
     * A mapping from (namespace, direction, transport) identifiers to sets
     * of publisher/subscriber clients; used in the generation of
     * NOTIFY_PUB/SUB/UNPUB/UNSUB messages.
     */
    private final NamedChannelDatabase<Set<ClientId>> myClientDatabase =
        new NamedChannelDatabase<>();

    /**
     * The domain this DomainResolver manages.
     */
    private final String myDomain;

    /**
     * If this DomainResolver is not a CentralResolver, it needs its own
     * ResolverClient in order to resolve the channels it uses to talk to
     * its clients.
     */
    private ResolverClient myParentResolver;

    /**
     * The worker used to dispatch SwiftMessage events to the appropriate
     * handlers.
     */
    protected final Worker myWorker = new SameThreadWorker("ResolverWorker");

    /**
     * The EventDispatcher from which this resolver receives incoming events.
     */
    private final EventDispatcher myDispatcher =
        new EventDispatcher();

    /**
     * The HeartbeatScheduler used to generate and monitor heartbeats on
     * the connection between the DomainResolver and its clients.
     */
    private final HeartbeatScheduler myHbScheduler =
        new HeartbeatScheduler(myDispatcher.getTimer());

    /**
     * The RegexSubscriberChannel to which this DomainResolver subscribes.
     * This resolver receives messages from clients over subchannels of this
     * regex channel.
     */
    protected final RegexSubscriberChannel myDomainChannel;

    /**
     * A table of HeartbeatSessions for each currently active client.
     *
     * <p>We should be able to eliminate this when we make resolver-client
     * communication durable and use in-channel heartbeats instead of
     * special resolver-client heartbeat implementation.
     */
    protected final Map<ClientId, HeartbeatSession> myClientIdToHbSessionMap =
        new HashMap<>();

    /**
     * Map from client to the corresponding channel we published to send
     * messages to that client.
     */
    private final Map<ClientId, PublisherChannel> myClientIdToPublishedChannelMap =
        new HashMap<>();

    /**
     * For each currently active client, we maintain a record of all
     * its peers. This information is used by the resolver to notify
     * appropriate peers when a client goes down.
     */
    private final Map<ClientId, HashSet<ClientId>> myClientToTcpPeersMap =
        new HashMap<>();

    /**
     * Map from namespace to the set of requestors who want to resolve
     * the publisher location to send requests to it without actually
     * subscribing to its namespace.
     *
     * <p>We use this map to avoid notifying publishers about these
     * requestors since they are only sending requests for this
     * namespace but are not actually subscribed.
     */
    private final Map<String, HashSet<ClientId>> myNamespaceToRequestorsMap =
        new HashMap<>();

    /**
     * Map from namespace string to the corresponding multicast address on
     * which the namespace is being published.
     */
    private final ConcurrentMap<String, InetAddress>
        myNamespaceToMcastAddressMap = new ConcurrentHashMap<>();

    /**
     * ChannelIdRegistry which is used to store our namespace to ChannelId
     * mappings. This also persists the registry to disk.
     */
    private ChannelIdRegistry myChannelIdRegistry;

    /**
     * SwiftStatistics instance to collect Swift related stats.
     */
    private final SwiftStatistics mySwiftStatistics;

    /**
     * Flag indicating whether we want to publish stats and namespace table
     * to a remote stats monitoring server in the next stats publishing
     * interval. This is used only when publishing stats is enabled.
     *
     * <p>Note that we currently set this flag whenever there is any resolver
     * activity that can change the resolver state. The namespace table
     * is published during startup and thereafter only when the state changes.
     * In future, we may want to improve this further to publish only
     * incremental updates instead of entire namespace table.</p>
     */
    private boolean myShouldPublishResolverStats = true;

    /**
     * StatsComputer instance in resolver context used to log Swift stats.
     */
    private final SwiftStatsComputer mySwiftStatsComputer;

    /**
     * SwiftResolverMessageStats instance to count all the messages
     * sent by this resolver.
     */
    protected final SwiftResolverMessageStats mySwiftMessagesSentStats;

    /**
     * SwiftResolverMessageStats instance to count all the messages
     * received by this resolver.
     */
    protected final SwiftResolverMessageStats mySwiftMessagesReceivedStats;

    /**
     * SwiftStatsPublisher instance to periodically publish SWIFT
     * related stats and namespace information to a remote stats server.
     */
    private SwiftStatsPublisher mySwiftStatsPublisher;

    /**
     * Used for refreshing and logging interval/cumulative SWIFT stats .
     */
    private class Stats extends StatsCollector
    {
        public Stats()
        {
            super(SwiftProperties.isThreadBreakdownLogEnabled(),
                  SwiftProperties.getUsedMemoryImagesToCache());
        }

        @Override
        public void logStats(long current)
        {
            long interval = current - lastTime();

            mySwiftStatsComputer.refreshAllStats();
            mySwiftStatsComputer.logAllStats(interval);
        }
    }

    /**
     * Handler for outgoing heartbeats.
     */
    private class OutgoingHeartbeatEventHandler
        implements Worker.Handler<HeartbeatSession.OutgoingHeartbeatEvent>
    {
        @Override
        public void handle(HeartbeatSession.OutgoingHeartbeatEvent event)
        {
            send(event.getSession().getClientId(),
                 new SwiftMessage.ServerHeartbeat(myClientId));
            mySwiftMessagesSentStats.incrementServerHeartbeatMsgCount();
        }
    }

    /**
     * Handler for incoming heartbeats.
     */
    private class ClientHeartbeatHandler
        implements Worker.Handler<SwiftMessage.ClientHeartbeat>
    {
        @Override
        public void handle(SwiftMessage.ClientHeartbeat msg)
        {
            HeartbeatSession hbSession =
                myClientIdToHbSessionMap.get(msg.getClientId());

            if (hbSession != null) {
                hbSession.giveHeartbeat();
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
            // Check if we should process this timeout event.
            if (!shouldProcessTimeout(event)) {
                return;
            }

            // Remove this client since its heartbeats have timed out.
            removeClient(event.getSession().getClientId(), true);
        }
    }

    /**
     * Handler for NotifyPublish from the parent resolver.
     * (i.e. a client connecting)
     */
    private class NotifyPublishHandler
        implements Worker.Handler<SwiftMessage.NotifyPublish>
    {
        @Override
        public void handle(SwiftMessage.NotifyPublish msg)
        {
            mySwiftMessagesReceivedStats.incrementNotifyPublishMsgCount();

            final ClientId clientId = msg.getClientId();

            if ((myParentResolver != null)
                && msg.getChannel().equals(
                    myParentResolver.getResolverSubscriberChannel()))
            {
                if (LOG.isLoggable(Level.FINE)) {
                    LOG.log(Level.FINE,
                            "Received NotifyPublish from parent resolver on "
                            + msg.getChannel().getNamespace()
                            + " for client " + clientId
                            + " publishing over " + msg.getNamespace());
                }

                if (!myClientId.equals(clientId)) {
                    recordAsPeers(myClientId, clientId);
                    addClient(clientId);
                }
            }
        }
    }

    /**
     * Handler for NotifyUnpublish from the parent resolver.
     * (i.e. a client disconnecting)
     */
    private class NotifyUnpublishHandler
        implements Worker.Handler<SwiftMessage.NotifyUnpublish>
    {
        @Override
        public void handle(SwiftMessage.NotifyUnpublish msg)
        {
            mySwiftMessagesReceivedStats.incrementNotifyUnpublishMsgCount();

            final ClientId clientId = msg.getClientId();

            if ((myParentResolver != null)
                && msg.getChannel().equals(
                    myParentResolver.getResolverSubscriberChannel()))
            {
                if (!myClientId.equals(clientId)) {
                    LOG.info("Received NotifyUnpublish from parent resolver"
                             + " about " + clientId
                             + " for the namespace " + msg.getNamespace());

                    // We remove this client since this notification is
                    // received from the parent resolver. Note that this is
                    // treated differently from the timeout case.
                    removeClient(clientId, false);
                }
            }
        }
    }

    /**
     * Handler for NotifySubscribe from the parent resolver.
     */
    private class NotifySubscribeHandler
        implements Worker.Handler<SwiftMessage.NotifySubscribe>
    {
        @Override
        public void handle(SwiftMessage.NotifySubscribe obj)
        {
            // CentralResolver may send a NotifySubscribe notification
            // whenever StatsServer or a client comes up. In this case,
            // we set the flag to publish stats when the stats publishing
            // task fires next.
            myShouldPublishResolverStats = true;
        }
    }

    /**
     * Handler for Disconnect message from a client. Disconnect message
     * is sent when a client is either shutting down or when it unpublishes
     * and unsubscribes to all namespaces registered with this resolver.
     */
    private class ClientDisconnectHandler
        implements Worker.Handler<SwiftMessage.Disconnect>
    {
        @Override
        public void handle(SwiftMessage.Disconnect msg)
        {
            LOG.info("Received " + msg);

            // Remove this client from resolver state. Note that the client
            // got disconnected gracefully and is different from timeout.
            removeClient(msg.getClientId(), false);
        }
    }

    /**
     * Handler for Publish request from a client.
     */
    private class PublishHandler
        implements Worker.Handler<SwiftMessage.Publish>
    {
        @Override
        public void handle(SwiftMessage.Publish msg)
        {
            mySwiftMessagesReceivedStats.incrementPublishMsgCount();

            final ClientId publisherId = msg.getClientId();
            final String namespace     = msg.getNamespace();
            final TransportType transport = msg.getTransport();
            final InetAddress mcastAddr = msg.getMulticastAddress();

            // Make sure the client is actually registered with us.
            if (!ensureRegistered(msg.getChannel(), publisherId)) {
                return;
            }

            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE, "Received Publish request on "
                        + msg.getChannel().getNamespace()
                        + " from publisher " + publisherId
                        + " for namespace " + namespace
                        + ", transport " + transport
                        + " and multicast address " + mcastAddr);
            }

            // If the transport is MULTICAST, we check whether this client is
            // really allowed to publish on the given namespace.
            if (transport == MULTICAST) {
                if (!checkMulticastPublisher(publisherId, namespace, mcastAddr)) {
                    return;
                }
            }

            // Handle the publish request.
            handlePublishRequest(msg.getChannel(), publisherId, namespace,
                                 transport, mcastAddr);

            final ChannelId channelId = assignNamespaceId(namespace);

            //
            // Publishers stop buffering when they receive ChannelId and
            // start sending messages over the corresponding channels. So,
            // we send the SourceChannelId to publisher only after we are done
            // with sending all required NOTIFY_* messages in attempt to
            // minimize head loss.
            //
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Sending SourceChannelId " + channelId
                        + " to publisher " + publisherId
                        + " for namespace " + namespace);
            }

            send(publisherId,
                 new SwiftMessage.SourceChannelId(namespace, channelId)
            );
            mySwiftMessagesSentStats.incrementSourceChannelIdMsgCount();
        }
    }
    /**
     * Handler for LocatePublisher request from a client.
     */
    private class LocatePublisherHandler
        implements Worker.Handler<SwiftMessage.LocatePublisher>
    {
        @Override
        public void handle(SwiftMessage.LocatePublisher msg)
        {
            mySwiftMessagesReceivedStats.incrementLocatePublisherMsgCount();

            final ClientId requestorId = msg.getClientId();
            final String namespace     = msg.getNamespace();

            // Make sure the client is actually registered with us.
            if (!ensureRegistered(msg.getChannel(), requestorId)) {
                return;
            }

            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE, "Received LocatePublisher on "
                        + msg.getChannel().getNamespace() + " channel "
                        + " from the requestor " + requestorId
                        + " for namespace " + namespace);
            }

            // Make a note of this requestor in our database.
            HashSet<ClientId> requestors =
                myNamespaceToRequestorsMap.get(namespace);

            if (requestors == null) {
                requestors = new HashSet<>();
                myNamespaceToRequestorsMap.put(namespace, requestors);
            }
            requestors.add(requestorId);

            // Assign the namespace a ChannelId, if necessary.
            final ChannelId channelId = assignNamespaceId(namespace);

            // Handle this request similar to Subscribe request except
            // that do not notify publishers about this peer since
            // requestor does not subscribe to this namespace.
            handleSubscribeRequest(requestorId, namespace, channelId, false);
        }
    }

    /**
     * Handler for SUBSCRIBE from a client.
     */
    private class SubscribeHandler
        implements Worker.Handler<SwiftMessage.Subscribe>
    {
        @Override
        public void handle(SwiftMessage.Subscribe msg)
        {
            mySwiftMessagesReceivedStats.incrementSubscribeMsgCount();

            final ClientId subscriberId = msg.getClientId();
            final String namespace      = msg.getNamespace();

            // Make sure the client is actually registered with us.
            if (!ensureRegistered(msg.getChannel(), subscriberId)) {
                return;
            }

            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE, "Received Subscribe request on "
                    + msg.getChannel().getNamespace()
                    + " from subscriber " + subscriberId
                    + " for namespace " + namespace);
            }

            // Put the client into our client db.
            addToClientDatabase(namespace, INPUT, TCP, subscriberId);
            addToClientDatabase(namespace, INPUT, MULTICAST, subscriberId);

            // If this client was already sending requests on the given
            // namespace and has now subscribed, we treat it like other
            // normal subscribers and not as any special requestor.
            Set<ClientId> requestors =
                myNamespaceToRequestorsMap.get(namespace);

            if (requestors != null) {
                requestors.remove(subscriberId);
            }

            // Assign the namespace a ChannelId, if necessary.
            final ChannelId channelId = assignNamespaceId(namespace);

            // Handle this subscribe request and notify publishers about
            // this subscriber.
            handleSubscribeRequest(subscriberId, namespace, channelId, true);
        }
    }

    /**
     * Handler for UNPUBLISH from a client.
     */
    private class UnpubHandler
        implements Worker.Handler<SwiftMessage.Unpublish>
    {
        @Override
        public void handle(SwiftMessage.Unpublish msg)
        {
            mySwiftMessagesReceivedStats.incrementUnpublishMsgCount();

            final ClientId publisherId = msg.getClientId();
            final String namespace     = msg.getNamespace();

            // Make sure the client is actually registered with us.
            if (!ensureRegistered(msg.getChannel(), publisherId)) {
                return;
            }

            NamedChannelDatabase.TransportType transportType =
                getDbTransportType(msg.getTransportType());

            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE, "Received Unpublish request"
                        + " on " + msg.getChannel().getNamespace()
                        + " from publisher " + publisherId
                        + " for namespace " + namespace);
            }

            handleUnpublishRequest(msg.getChannel(), publisherId,
                                   namespace, transportType);
        }
    }

    /**
     * Handler for UNSUBSCRIBE from a client.
     */
    private class UnsubHandler
        implements Worker.Handler<SwiftMessage.Unsubscribe>
    {
        @Override
        public void handle(SwiftMessage.Unsubscribe msg)
        {
            mySwiftMessagesReceivedStats.incrementUnsubscribeMsgCount();

            final ClientId subscriberId = msg.getClientId();
            final String namespace      = msg.getNamespace();

            // Make sure the client is actually registered with us.
            if (!ensureRegistered(msg.getChannel(), subscriberId)) {
                return;
            }

            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE, "Received Unsubscribe request"
                    + " on " + msg.getChannel().getNamespace()
                    + " from subscriber " + subscriberId
                    + " for namespace " + namespace);
            }

            // remove the client from our client db
            removeFromClientDatabase(namespace, INPUT, MULTICAST, subscriberId);
            removeFromClientDatabase(namespace, INPUT, TCP, subscriberId);

            // Send NOTIFY_UNSUBCRIBE to each publisher on this namespace.
            //
            // Note: If this client was only sending requests on the given
            // namespace without actually subscribing, then do not notify the
            // publisher about it.
            HashSet<ClientId> requestors =
                myNamespaceToRequestorsMap.get(namespace);

            if ((requestors == null) || !requestors.remove(subscriberId)) {

                Set<ClientId> publishers =
                    myClientDatabase.get(namespace, OUTPUT, TCP);

                if (publishers != null) {

                    for (ClientId publisherId : publishers) {

                        send(publisherId,
                             new SwiftMessage.NotifyUnsubscribe(
                                 subscriberId, namespace));

                        mySwiftMessagesSentStats.incrementNotifyUnsubscribeMsgCount();
                    }
                }
            }
        }
    }

    /**
     * Handler for SUBSCRIBE_REGEX from a client.
     */
    private class SubscribeRegexHandler
        implements Worker.Handler<SwiftMessage.SubscribeRegex>
    {
        @Override
        public void handle(SwiftMessage.SubscribeRegex msg)
        {
            mySwiftMessagesReceivedStats.incrementSubscribeRegexMsgCount();

            final ClientId subscriberId = msg.getClientId();
            final String regexNamespace = msg.getRegex();

            // Make sure the client is actually registered with us.
            if (!ensureRegistered(msg.getChannel(), subscriberId)) {
                return;
            }

            LOG.info("Received SubscribeRegex request on "
                     + msg.getChannel().getNamespace()
                     + " from " + subscriberId
                     + " for regex namespace "
                     + regexNamespace);

            // Put the client into our client db.
            addToClientDatabase(regexNamespace, REGEX_INPUT, TCP, subscriberId);
            addToClientDatabase(
                regexNamespace, REGEX_INPUT, MULTICAST, subscriberId);

            // Check if we have a publisher on any of the matching namespaces.
            Set<String> publishedNamespaces = new HashSet<>(
                myClientDatabase.nameSet(OUTPUT, TCP)
            );

            publishedNamespaces.addAll(
                myClientDatabase.nameSet(OUTPUT, MULTICAST)
            );

            // Assign the namespace a ChannelId, if necessary.
            ChannelId channelId = assignNamespaceId(regexNamespace);

            // For each published namespace that matches the given
            // regex, fake a 'subscribe' event from this client.
            Pattern pattern = Pattern.compile(regexNamespace);

            for (String namespace : publishedNamespaces) {

                if (pattern.matcher(namespace).matches()) {
                    send(subscriberId,
                         new SwiftMessage.RegexChannelId(regexNamespace,
                                                         channelId)
                    );

                    mySwiftMessagesSentStats.incrementRegexChannelIdMsgCount();

                    SwiftMessage.Subscribe subscribeMsg =
                        new SwiftMessage.Subscribe(subscriberId, namespace);

                    subscribeMsg.setChannel(myDomainChannel);
                    myWorker.put(subscribeMsg);
                }
            }
        }
    }

    /**
     * Handler for UNSUBSCRIBE_REGEX from a client.
     */
    private class UnsubscribeRegexHandler
        implements Worker.Handler<SwiftMessage.UnsubscribeRegex>
    {
        @Override
        public void handle(SwiftMessage.UnsubscribeRegex msg)
        {
            mySwiftMessagesReceivedStats.incrementUnsubscribeRegexMsgCount();

            final ClientId subscriberId = msg.getClientId();
            final String regex          = msg.getRegex();

            // Make sure the client is actually registered with us.
            if (!ensureRegistered(msg.getChannel(), subscriberId)) {
                return;
            }

            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE, "Received UnsubscribeRegex request"
                        + " on " + msg.getChannel().getNamespace()
                        + " from regex subscriber " + subscriberId
                        + " for regex namespace " + regex);
            }

            // remove the client from our client db
            removeFromClientDatabase(regex, REGEX_INPUT,
                                     MULTICAST, subscriberId);
            removeFromClientDatabase(regex, REGEX_INPUT,
                                     TCP, subscriberId);
        }
    }

    /**
     * Handler for the DuplicateDR message from Central resolver.
     */
    private class DuplicateDRHandler
        implements Worker.Handler<SwiftMessage.DuplicateDR>
    {
        @Override
        public void handle(SwiftMessage.DuplicateDR msg)
        {
            // If Domain Resolver receives DuplicateDR message, that means
            // there is already an existing Domain Resolver running somewhere
            // for this domain. Since there should be only one Domain Resolver
            // per domain, we simply terminate.
            LOG.info("Received DuplicateDR notification from Central resolver");

            throw new RuntimeException(
                "Another DomainResolver for the domain " + myDomain
                + " detected at " + msg.getExistingResolver() + ". Aborting...");
        }
    }

    /**
     * Handler for RegexChannelId message from parent resolver.
     *
     * <p>Note that this is processed only in Domain Resolver context and
     * not for Central Resolver as Central Resolver will not receive any
     * RegexChannelId from any parent resolver. Please see Prop#127869 for
     * more details.
     */
    private class ValidateChannelIdHandler
        implements Worker.Handler<SwiftMessage.RegexChannelId>
    {
        @Override
        public void handle(SwiftMessage.RegexChannelId msg)
        {
            // Process RegexChannelId message only if it is from our
            // parent resolver i.e. we check that the message is arriving
            // on channel we use to communicate with parent resolver.
            // This will ensure we don't end up doing top level ChannelId
            // validation for any RegexChannelId.
            if ((myParentResolver != null)
                && msg.getChannel().equals(
                    myParentResolver.getResolverSubscriberChannel()))
            {
                ChannelId recoveredTopLevelId =
                    myChannelIdRegistry.getRecoveredTopLevelChannelId();

                // This will happen if this resolver was started with clean
                // state.
                if (recoveredTopLevelId == null) {
                    return;
                }

                if (!recoveredTopLevelId.equals(msg.getChannelId())) {
                    throw new RuntimeException(
                        "Detected that " + myDomain + " Domain resolver's"
                        + " recovered top-level ChannelId: " + recoveredTopLevelId
                        + " does not match the ChannelId: " + msg.getChannelId()
                        + " assigned by the parent resolver. This means that the"
                        + " ChannelId registry was not cleared for this domain"
                        + " though it was cleared for parent resolver. Please"
                        + " restart this Domain Resolver with clean state or"
                        + " contact swift-tech-ops@hyd.johnwick771981.com for help."
                        + " Aborting to avoid conflicts in the ChannelIds.");
                }
            }
        }
    }

    // ----------------------------------------------------------------------

    /**
     * Constructor.
     */
    public Resolver(String domain, boolean isRootResolver)
    {
        if ((domain == null) || domain.isEmpty()) {
            throw new RuntimeException("Invalid domain name: " + domain);
        }

        myDispatcher.registerReceiver(this);

        myNetworkLayer = new TCPNetworkLayer(myDispatcher);

        // If Resolver is RootResolver (CR), start the network layer on
        // specified port.
        if (isRootResolver) {
            myNetworkLayer.start(SwiftProperties.getCentralResolverPort());
        }
        else {
            myNetworkLayer.start(0);
        }

        // Prefix the domain with '/rsv/' to be able to easily distinguish
        // SWIFT's internal namespaces from other user namespaces.
        myDomain = RSV_PREFIX + domain + SEPARATOR;

        myClientId = myNetworkLayer.getClientId();

        // Read in our ChannelId information from ChannelIDRegistry file.
        myChannelIdRegistry = new ChannelIdRegistry(
            SwiftProperties.getChannelIDRegistryFile(), true);

        mySwiftStatistics = SwiftStatistics.getInstance(myClientId);

        mySwiftStatsComputer = new SwiftStatsComputer(mySwiftStatistics, true);

        mySwiftMessagesSentStats =
            mySwiftStatistics.getTotalResolverMessagesSentStats();

        mySwiftMessagesReceivedStats =
            mySwiftStatistics.getTotalResolverMessagesReceivedStats();

        myDomainChannel = new RegexSubscriberChannel(
            myDomain + ".*", false, myDispatcher, myReceivingChannelRegistry,
            myClientId
        );
    }

    /**
     * Starts the heartbeat scheduler and starts connect() to the parent
     * resolver.
     */
    public void start()
    {
        myDispatcher.start();

        registerMBeans();

        // Start the sonar transponder.
        Transponder.start();

        // Log all the swift properties used.
        SwiftProperties.logProperties(LOG, Level.CONFIG);

        // Hook up the message handlers to our worker.
        initHandlers();
        myHbScheduler.start();

        StatsCollectorScheduler.getDefaultScheduler()
            .start(new Stats(),
                   SwiftProperties.getSwiftStatsCollectionPeriod());

        if (myParentResolver != null) {

            // Connect to the CentralResolver.
            myParentResolver.connect();
            connect();

            LOG.info("DomainResolver started for domain: "
                + myDomain + " with ClientId: " + myClientId
                + " and registry creation time: "
                + myChannelIdRegistry.getReadableRegistryCreationTime());

            // If we are configured to publish SWIFT stats to a remote stats
            // monitoring server, setup the SwiftStatsPublisher and schedule
            // a repeating task to do so.
            if (SwiftProperties.getSwiftStatsPublishingPeriodMs() > 0) {
                mySwiftStatsPublisher =
                    new SwiftStatsPublisher(myClientId,
                                            myParentResolver,
                                            mySwiftStatsComputer);

                LOG.info("Starting a SwiftStatsPublisher to publish stats.");

                mySwiftStatsPublisher.start();

                myDispatcher.scheduleRunnable(
                    () -> {
                        // Publish namespace table only if there was
                        // any resolver activity and the flag was set.
                        if (myShouldPublishResolverStats) {

                            Set<NamespaceInfo> namespaceInfoSet =
                                getNamespaceTable(true);
                            mySwiftStatsPublisher.sendResolverStats(
                                myDomain, namespaceInfoSet);
                            myShouldPublishResolverStats = false;
                         }
                    },
                    SwiftProperties.getSwiftStatsPublishingPeriodMs(),
                    true
                );
            }
        }
    }

    /**
     * If this DomainResolver has a parent resolver, connects to it.
     * Otherwise (if this is a CentralResolver), this doesn't really
     * do anything.
     */
    public void connect()
    {
        if (myParentResolver != null) {
            myDomainChannel.register(myParentResolver);
        }
    }

    /**
     * Stops this DomainResolver and if this DomainResolver has a
     * parent resolver, disconnects from it.
     */
    public void stop()
    {
        LOG.info("Resolver on " + myDomain + " with ClientId "
                 + myClientId + " is shutting down.");

        if (mySwiftStatsPublisher != null) {
            mySwiftStatsPublisher.stop();
        }

        // If the ChannelIdRegistry file doesn't exist when the resolver is
        // shutting down, we assume that the registry is cleared accidentally
        // and try to dump the in-memory registry to file now.
        String registryFileName = SwiftProperties.getChannelIDRegistryFile();
        File file = new File(registryFileName);

        if (!file.isAbsolute()) {
            file = file.getAbsoluteFile();
        }

        if (!file.exists()) {

            LOG.info(registryFileName + " is missing, dumping the in-memory"
                     + " state to this file now.");

            // Create the temp file preferably in the same directory where
            // the registry file is present.
            File parentDir =
                file.getParentFile().isDirectory() ? file.getParentFile() : null;

            try {
                File tempFile =
                    File.createTempFile("registry", ".tmp", parentDir);

                // Dump the registry state to a temp file. Note that we
                // retain the registry creation timestamp in this case.
                myChannelIdRegistry.dumpToFile(tempFile.getAbsolutePath());

                // Rename the temp file to the actual registry file name.
                if (!tempFile.renameTo(file)) {
                    LOG.warning("Could not rename " + tempFile.getAbsolutePath()
                                + " to " + registryFileName);
                }
            }
            catch (IOException e) {
                throw new RuntimeException(
                    "Failed to create a temp file to dump registry. ", e);
            }
        }

        // Stop receiving messages from EventDispatcher.
        myDispatcher.unregisterReceiver(this);

        // Disconnect from the parent resolver, if present.
        if (myParentResolver != null) {
            myDomainChannel.unregister(myParentResolver);
            myParentResolver.disconnect();
        }

        myChannelIdRegistry.close();
        myNetworkLayer.stop();
        myDispatcher.stop();

        // Stop the transponder.
        Transponder.stop();
    }

    /**
     * Hooks up the DomainResolver's event handlers to its worker.
     */
    private void initHandlers()
    {
        // Handlers for internally generated events.
        myWorker.addClassHandler(HeartbeatSession.OutgoingHeartbeatEvent.class,
                                 new OutgoingHeartbeatEventHandler());
        myWorker.addClassHandler(HeartbeatSession.TimeoutEvent.class,
                                 new TimeoutHandler());

        // Handlers for messages coming from clients.
        myWorker.addClassHandler(SwiftMessage.ClientHeartbeat.class,
                                 new ClientHeartbeatHandler());
        myWorker.addClassHandler(SwiftMessage.Disconnect.class,
                                 new ClientDisconnectHandler());
        myWorker.addClassHandler(SwiftMessage.Publish.class,
                                 new PublishHandler());
        myWorker.addClassHandler(SwiftMessage.Unpublish.class,
                                 new UnpubHandler());
        myWorker.addClassHandler(SwiftMessage.Subscribe.class,
                                 new SubscribeHandler());
        myWorker.addClassHandler(SwiftMessage.LocatePublisher.class,
                                 new LocatePublisherHandler());
        myWorker.addClassHandler(SwiftMessage.Unsubscribe.class,
                                 new UnsubHandler());
        myWorker.addClassHandler(SwiftMessage.SubscribeRegex.class,
                                 new SubscribeRegexHandler());
        myWorker.addClassHandler(SwiftMessage.UnsubscribeRegex.class,
                                 new UnsubscribeRegexHandler());

        // Handlers for messages coming from the CentralResolver.
        myWorker.addClassHandler(SwiftMessage.NotifyPublish.class,
                                 new NotifyPublishHandler());
        myWorker.addClassHandler(SwiftMessage.NotifyUnpublish.class,
                                 new NotifyUnpublishHandler());
        myWorker.addClassHandler(SwiftMessage.NotifySubscribe.class,
                                 new NotifySubscribeHandler());
        myWorker.addClassHandler(SwiftMessage.DuplicateDR.class,
                                 new DuplicateDRHandler());
        myWorker.addClassHandler(SwiftMessage.RegexChannelId.class,
                                 new ValidateChannelIdHandler());
    }

    /**
     * Creates a ResolverClient to talk to the CentralResolver.
     *
     * @param namespaceStatusCb The callback to process namespace status
     *                          notifications.
     */
    protected final void createParentResolverClient(
        SwiftNamespaceStatusCallback namespaceStatusCb)
    {
        myParentResolver =
            ResolverClient.createRootResolverClient(
                myDispatcher,
                myNetworkLayer,
                myHbScheduler,
                myClientId,
                myReceivingChannelRegistry,
                namespaceStatusCb,
                true);
    }

    /**
     * Checks if the specified client is allowed to publish over multicast
     * on the given namespace. In case the client is allowed to publish,
     * this method adds client to the resolver state.
     *
     * @param publisherId ClientId of the publisher.
     * @param namespace The namespace to be published.
     * @param mcastAddr The multicast address to be used for publishing on
     *                  the given namespace.
     * @return true if the given client is successfully added as a multicast
     *         publisher on the given namespace, false otherwise.
     */
    protected boolean checkMulticastPublisher(ClientId publisherId,
                                              String namespace,
                                              InetAddress mcastAddr)
    {
        final InetAddress existingMulticastAddress =
            myNamespaceToMcastAddressMap.get(namespace);

        //
        // We do not really expect the same namespace to be published
        // over two different multicast addresses. If we detect such
        // a case, we send a NotifyMulticastPublishRejected notification
        // to the new publisher so that it can detect this inconsistency
        // and abort.
        //
        if ((existingMulticastAddress != null)
            && !existingMulticastAddress.equals(mcastAddr))
        {
            LOG.warning(
                "Rejecting a publish request from " + publisherId
                + " which is trying to publish on the namespace "
                + namespace + " over multicast address "
                + mcastAddr + ", since this namespace is"
                + " already being published over address "
                + existingMulticastAddress
            );

            send(publisherId,
                 new SwiftMessage.NotifyMulticastPublishRejected(
                     namespace, existingMulticastAddress
                )
            );

            // Return false to indicate that the given client is not
            // a valid publisher.
            return false;
        }

        myNamespaceToMcastAddressMap.put(namespace, mcastAddr);
        addToClientDatabase(namespace, OUTPUT, MULTICAST, publisherId);

        // Return true to indicate that the given client has been
        // successfully added to the state as a publisher on given
        // namespace.
        return true;
    }

    /**
     * Maps from the byte representation of a transport type that's
     * sent over the network to the NamedChannelDatabase's transport
     * type representation, used to look things up in our client db.
     *
     * @param transportType The byte representation of a transport type.
     * @return The corresponding NamedChannelDatabase representation.
     */
    protected NamedChannelDatabase.TransportType getDbTransportType(
        byte transportType)
    {
        NamedChannelDatabase.TransportType tt =
            NamedChannelDatabase.TransportType.fromSerialForm(transportType);
        if (tt == null) {
            throw new IllegalArgumentException("Unrecognized transport type "
                + transportType);
        }
        return tt;
    }

    /**
     * Registers a new client and opens up an publisher channel to send messages
     * to that client, along with a new HeartbeatSession.
     *
     * @param clientId The ClientId of the new client to be added.
     */
    protected void addClient(ClientId clientId)
    {
        // Don't register the same client more than once.
        if (myClientIdToHbSessionMap.containsKey(clientId)) {
            return;
        }

        LOG.info("Registering Client: " + clientId);

        // We'll already have a subscribed channel from the client
        // because of wildcard subscription, but we'll also need to
        // register an outgoing channel here, unless one has
        // already been registered for this ClientId.
        PublisherChannel channel =
            myClientIdToPublishedChannelMap.get(clientId);

        if (channel == null) {
            // Note that clients publish on /rsv/<domain>/host:port:pid.
            // So, DomainResolver should create a PublisherChannel for the same
            // namespace string which doesn't include details like application
            // name in it.
            channel = new PublisherChannel(
                myDomain + clientId.toString(false),
                new TCPNetworkChannel(myNetworkLayer, false, myDispatcher, myReceivingChannelRegistry),
                myDispatcher,
                myReceivingChannelRegistry,
                myClientId
            );

            myClientIdToPublishedChannelMap.put(clientId, channel);
        }

        if (myParentResolver != null) {
            channel.register(myParentResolver);
        }

        // Send a ClientRegistered acknowledgement to the client so that
        // it knows that it has been registered and can start sending its
        // publish/subscribe requests.
        send(channel,
             new SwiftMessage.ClientRegistered(myClientId,
                                               getRegistryCreationTime()));
        mySwiftMessagesSentStats.incrementClientRegisteredMsgCount();

        // Register a new heartbeat session for this client.
        HeartbeatSession newHbSession = new HeartbeatSession(clientId,
                                                             myDispatcher);

        myClientIdToHbSessionMap.put(clientId, newHbSession);
        myHbScheduler.register(newHbSession);
        myShouldPublishResolverStats = true;
    }

    /**
     * Removes a currently registered client, and unregisters all the channels
     * used for communication with that client along with its corresponding
     * HeartbeatSession.
     *
     * @param clientId The ClientId of the client to be removed.
     * @param hasClientTimedout True if this client is being removed due to
     *                          a timeout. False, if the client disconnected
     *                          gracefully or our parent resolver has notified
     *                          that the client is disconnecting.
     */
    protected void removeClient(ClientId clientId, boolean hasClientTimedout)
    {
        // Don't unregister the same client more than once.
        if (!myClientIdToHbSessionMap.containsKey(clientId)) {
            return;
        }

        LOG.info("Unregistering the client: " + clientId);

        // Notify the peers about the disconnected client before we actually
        // remove it from the state.
        if (hasClientTimedout) {
            notifyOfClientTimeout(clientId);
        }
        else {
            notifyOfDisconnectedClient(clientId);
        }

        // Remove the heartbeat session.
        myHbScheduler.unregister(myClientIdToHbSessionMap.remove(clientId));

        myClientToTcpPeersMap.remove(clientId);
        for (HashSet<ClientId> peers : myClientToTcpPeersMap.values()) {
            peers.remove(clientId);
        }

        //
        // We should clear the multicast address mapping for namespaces
        // that are only published by this client. This is important since
        // the same namespace could be later republished on different address.
        //
        for (String namespace : myClientDatabase.nameSet(OUTPUT, MULTICAST)) {

            Set<ClientId> publishers =
                myClientDatabase.get(namespace, OUTPUT, MULTICAST);

            if (publishers.size() == 1 && publishers.contains(clientId)) {
                myNamespaceToMcastAddressMap.remove(namespace);
            }
        }

        // remove this client from everywhere it appears in our client
        // database (all channel directions on all transport types)
        for (NamedChannelDatabase.TransportType t :
             ourTransportTypes)
        {
            for (NamedChannelDatabase.ChannelDirection d :
                 ourChannelDirections)
            {
                for (String name : myClientDatabase.nameSet(d, t)) {
                    myClientDatabase.get(name, d, t).remove(clientId);
                }
            }
        }

        PublisherChannel pubChannel =
            myClientIdToPublishedChannelMap.remove(clientId);

        // Note that we need to unregister the PublisherChannel
        // in case of DomainResolver. We don't need this in Central
        // Resolver context.
        if (myParentResolver != null) {

            if (pubChannel != null) {
                pubChannel.unregister(myParentResolver);
            }

            // We also unregister ourselves from the input channel from
            // the client, which was automatically registered for us
            // by our parent resolver.
            SubscriberChannel subChannel =
                myParentResolver.getSubscriberChannel(
                    myDomain + clientId.toString(false));

            // This input channel might have been already cleared from
            // the ResolverClient's channel database if it had already
            // received CentralResolver's notification.
            if (subChannel != null) {
                subChannel.unregister(myParentResolver);
                myDomainChannel.removeSubChannel(subChannel);
            }
        }

        for (Set<ClientId> requestors : myNamespaceToRequestorsMap.values()) {
            requestors.remove(clientId);
        }
        myShouldPublishResolverStats = true;
    }

    /**
     * Records the given clients as peers of each other.
     */
    private void recordAsPeers(ClientId clientA, ClientId clientB)
    {
        if (clientA.equals(clientB)) {
            return;
        }

        HashSet<ClientId> peersOfA = myClientToTcpPeersMap.get(clientA);

        if (peersOfA == null) {
            peersOfA = new HashSet<>();
            myClientToTcpPeersMap.put(clientA, peersOfA);
        }

        if (peersOfA.add(clientB)) {
            LOG.info("Recording " + clientA + " and " + clientB
                     + " as peers of each other.");
        }

        HashSet<ClientId> peersOfB = myClientToTcpPeersMap.get(clientB);

        if (peersOfB == null) {
            peersOfB = new HashSet<>();
            myClientToTcpPeersMap.put(clientB, peersOfB);
        }

        peersOfB.add(clientA);
    }

    /**
     * Handles the Publish request from a client.
     *
     * @param ch NamedChannel over which the request is received.
     * @param publisherId The {@link ClientId} of the publisher.
     * @param namespace The namespace being published.
     * @param transport The {@link TransportType} type used by this publisher.
     * @param mcastAddr The multicast address over which the namespace is
     *                  published. This can be null if the transport is TCP.
     */
    protected void handlePublishRequest(NamedChannel ch,
                                        ClientId publisherId,
                                        String namespace,
                                        TransportType transport,
                                        InetAddress mcastAddr)
    {
        //
        // Note that multicast publishers use TCP channels to send
        // larger packets (> 64K). So, even if the transport type is
        // multicast, we still need to do processing related to the
        // publisher's TCP channel as well.
        //
        addToClientDatabase(namespace, OUTPUT, TCP, publisherId);

        final ChannelId channelId = assignNamespaceId(namespace);

        // Get all the peers to this publisher which need to be notified
        // of this publish.
        Set<ClientId> subscribers =
            getPeersForPublisher(namespace, transport);

        Set<ClientId> requestors = myNamespaceToRequestorsMap.get(namespace);

        for (ClientId subscriberId : subscribers) {

            // We need to record the requestor and publisher also as
            // connected peers so that the requestor is notified when
            // publisher goes down.
            recordAsPeers(publisherId, subscriberId);

            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Sending ReceiverChannelId " + channelId
                        + " to subscriber " + subscriberId
                        + " for namespace " + namespace
                        + ", transport " + transport
                        + " and multicast address "
                        + mcastAddr);
            }

            // Send ReceiverChannelId to the subscriber.
            send(subscriberId,
                 new SwiftMessage.ReceiverChannelId(
                     namespace, channelId, transport, mcastAddr
                )
            );
            mySwiftMessagesSentStats.incrementReceiverChannelIdMsgCount();

            // Send NOTIFY_PUBLISH to each subscriber/requestor.
            send(subscriberId,
                 new SwiftMessage.NotifyPublish(publisherId, namespace));

            mySwiftMessagesSentStats.incrementNotifyPublishMsgCount();

            // Send a NOTIFY_SUBSCRIBE to the publisher about each
            // subscriber. We avoid notifying the publisher about
            // requestors that are not subscribers. Otherwise, publisher
            // would add the requestor to its remote peers and start
            // sending TCP traffic to requestors unnecessarily.
            if ((requestors == null) || !requestors.contains(subscriberId)) {

                send(publisherId,
                     new SwiftMessage.NotifySubscribe(subscriberId,
                                                      namespace)
                );
                mySwiftMessagesSentStats.incrementNotifySubscribeMsgCount();
            }
        }

        // Check for the regex subscriptions which match this published
        // namespace and handle them accordingly.
        checkForMatchingRegexSubscriptions(namespace, transport);
    }

    /**
     * Handles Unpublish request from a client.
     *
     * @param ch NamedChannel over which the request is received.
     * @param publisherId The {@link ClientId} of the publisher.
     * @param namespace The namespace being unpublished.
     * @param transportType The {@link TransportType} type used by this
     *                       publisher.
     */
    protected void handleUnpublishRequest(NamedChannel ch,
                                          ClientId publisherId,
                                          String namespace,
                                          TransportType transportType)
    {
        // Remove the client from our client db.
        removeFromClientDatabase(namespace, OUTPUT, transportType,
                                 publisherId);

        if (transportType.equals(MULTICAST)) {

            Set<ClientId> mcastPublishers = myClientDatabase.get(
                namespace, OUTPUT, MULTICAST);

            if ((mcastPublishers == null) || mcastPublishers.isEmpty()) {
                myNamespaceToMcastAddressMap.remove(namespace);
            }

            // This publisher would have been added to the TCP database
            // as well when it published over multicast.
            removeFromClientDatabase(namespace, OUTPUT, TCP, publisherId);
        }

        // Get the subscribers for this namespace and notify them of
        // this unpublish.
        Set<ClientId> subscribers =
            getPeersForPublisher(namespace, transportType);

        for (ClientId subscriberId : subscribers) {

            send(subscriberId,
                 new SwiftMessage.NotifyUnpublish(publisherId, namespace));

            mySwiftMessagesSentStats.incrementNotifyUnpublishMsgCount();
        }
    }

    /**
     * Handles the Subscribe request from a client.
     *
     * @param subscriberId The {@link ClientId} of the subscriber.
     * @param namespace The namespace being subscribed to.
     * @param channelId The {@link ChannelId} assigned to this namespace.
     * @param shouldNotifyPublishers Flag to indicate if publishers should be
     *                               informed of this new subscription.
     */
    private void handleSubscribeRequest(ClientId subscriberId,
                                        String namespace,
                                        ChannelId channelId,
                                        boolean shouldNotifyPublishers)
    {
        // Get the set of TCP and MULTICAST publishers on this namespace.
        Set<ClientId> tcpPublishers =
            myClientDatabase.get(namespace, OUTPUT, TCP);
        Set<ClientId> multicastPublishers =
            myClientDatabase.get(namespace, OUTPUT, MULTICAST);

        if (((multicastPublishers == null) || multicastPublishers.isEmpty())
            && ((tcpPublishers == null) || tcpPublishers.isEmpty()))
        {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                    "No publisher on the namespace " + namespace
                    + ", hence not sending ChannelId to subscriber "
                    + subscriberId);
            }

            return;
        }

        TransportType transport;
        InetAddress mcastAddr = null;

        if ((multicastPublishers != null) && !multicastPublishers.isEmpty()) {

            mcastAddr = myNamespaceToMcastAddressMap.get(namespace);
            assert mcastAddr != null;
            transport = MULTICAST;
        }
        else {
            transport = TCP;
        }

        if (LOG.isLoggable(Level.FINE)) {
            LOG.log(Level.FINE,
                    "Sending ReceiverChannelId " + channelId
                    + " to subscriber " + subscriberId
                    + " for namespace " + namespace
                    + ", transport " + transport
                    + " and multicast address "
                    + mcastAddr);
        }

        send(subscriberId,
             new SwiftMessage.ReceiverChannelId(
                 namespace, channelId, transport, mcastAddr
            )
        );
        mySwiftMessagesSentStats.incrementReceiverChannelIdMsgCount();

        //
        // Note that the subscribers need to make tcp connections to
        // multicast publishers also to receive the larger packets sent
        // over TCP. However, since a multicast publisher is also
        // registered as a TCP publisher, we can use the list of tcp
        // publishers to send appropriate publish/subscribe notifications
        // to the corresponding clients so that they can make necessary
        // connections required to communicate properly over TCP.
        //
        if ((tcpPublishers != null) && !tcpPublishers.isEmpty()) {
            for (ClientId publisherId : tcpPublishers) {

                recordAsPeers(subscriberId, publisherId);

                // Send NOTIFY_SUBSCRIBE to each publisher and send
                // NOTIFY_PUBLISH to the subscriber about each publisher.

                if (shouldNotifyPublishers) {
                    send(publisherId,
                        new SwiftMessage.NotifySubscribe(subscriberId, namespace));
                    mySwiftMessagesSentStats.incrementNotifySubscribeMsgCount();
                }

                send(subscriberId,
                     new SwiftMessage.NotifyPublish(publisherId, namespace));
                mySwiftMessagesSentStats.incrementNotifyPublishMsgCount();
            }
        }
    }

    /**
     * Sends a notification to the interested clients that the given client
     * is gracefully disconnected from this resolver.
     *
     * @param clientId The client which has disconnected from this resolver.
     */
    private void notifyOfDisconnectedClient(ClientId clientId)
    {
        Set<ClientId> peers = myClientToTcpPeersMap.remove(clientId);

        if (peers == null || peers.isEmpty()) {
            return;
        }

        for (ClientId peerId : peers) {

            if (!peerId.equals(myClientId)) {
                LOG.info("Sending notification about disconnected client "
                         + clientId + " to its peer " + peerId);

                send(peerId,
                     new SwiftMessage.NotifyPeerDisconnectedFromResolver(clientId));
                mySwiftMessagesSentStats.incrementNotifyPeerDiscFromResolverMsgCount();
            }
        }
    }

    /**
     * Sends a notification to the interested clients that the resolver
     * has seen timeout with the given client.
     *
     * @param clientId The client with which resolver has seen timeout.
     */
    private void notifyOfClientTimeout(ClientId clientId)
    {
        Set<ClientId> peers = myClientToTcpPeersMap.remove(clientId);

        if (peers == null || peers.isEmpty()) {
            return;
        }

        for (ClientId peerId : peers) {

            if (!peerId.equals(myClientId)) {
                LOG.info("Sending notification about timeout of "
                         + clientId + " to its peer " + peerId);

                send(peerId,
                     new SwiftMessage.NotifyPeerTimeoutWithResolver(clientId));
                mySwiftMessagesSentStats
                    .incrementNotifyPeerTimeoutWithResolverMsgCount();
            }
        }
    }

    /**
     * Tests if a client that sent us a message on the given channel
     * is actually registered with us. If not, we unregister the channel,
     * because we don't want to hear messages from that client unless they
     * officially register with us.
     *
     * @param channel The channel on which we received a message.
     * @param clientId The client that sent the message
     * @return True if the client is supposed to be sending us messages.
     */
    protected boolean ensureRegistered(NamedChannel channel, ClientId clientId)
    {
        if (myClientIdToHbSessionMap.get(clientId) == null) {

            LOG.info("Received a message on " + (channel != null ? channel.getNamespace() : "unknown channel")
                     + " from an unregistered client " + clientId);

            // Only attempt to unregister the channel if it's safe to do so.
            // We should not unregister shared infrastructure channels that are
            // used by multiple clients or for legitimate resolver operations.
            if (myParentResolver != null && channel != null && shouldUnregisterChannel(channel, clientId)) {
                try {
                    channel.unregister(myParentResolver);
                } catch (IllegalStateException e) {
                    // Log the issue but don't let it break the flow
                    LOG.info("Could not unregister channel " + channel.getNamespace()
                           + " for unregistered client " + clientId + ": " + e.getMessage());
                }
            }

            return false;
        }
        else {
            return true;
        }
    }

    /**
     * Determines whether a channel should be unregistered when a message
     * is received from an unregistered client.
     *
     * @param channel The channel on which the message was received.
     * @param clientId The unregistered client that sent the message.
     * @return True if the channel should be unregistered, false otherwise.
     */
    protected boolean shouldUnregisterChannel(NamedChannel channel, ClientId clientId)
    {
        // For now, we're being conservative and not unregistering any channels
        // to avoid breaking shared infrastructure channels. In the future,
        // this method could be enhanced to check if the channel is specifically
        // owned by the unregistered client.
        return false;
    }

    /**
     * Registers a client as either a publisher or a subscriber
     * for a given namespace on a given transport.
     */
    protected void addToClientDatabase(String namespace,
        NamedChannelDatabase.ChannelDirection channelDirection,
        NamedChannelDatabase.TransportType transportType, ClientId clientId)
    {
        Set<ClientId> clients = myClientDatabase.get(namespace,
                channelDirection, transportType);

        if (clients == null) {
            //
            // Note that we would need a thread safe set here, since the
            // EventDispatcher thread and the MBean's thread may access it
            // concurrently.
            //
            clients = ConcurrentHashMap.newKeySet();

            myClientDatabase.put(namespace, channelDirection, transportType,
                clients);
        }

        clients.add(clientId);
        myShouldPublishResolverStats = true;
    }

    /**
     * Returns the set of peers that are to be notified of the publisher
     * on the given namespace and transport.
     *
     * @param publishedNamespace The published namespace for which we need
     *                           to get the peers.
     * @param transport The transport type used by the publisher.
     */
    private Set<ClientId> getPeersForPublisher(String publishedNamespace,
                                               TransportType transport)
    {
        Set<ClientId> subscriberIds = new HashSet<>();

        Set<ClientId> subscribers =
            myClientDatabase.get(publishedNamespace, INPUT, transport);
        if (subscribers != null) {
            subscriberIds.addAll(subscribers);
        }

        Set<ClientId> requestors =
            myNamespaceToRequestorsMap.get(publishedNamespace);

        if (requestors != null) {
            subscriberIds.addAll(requestors);
        }

        return subscriberIds;
    }

    /**
     * Unregisters a client as either a publisher or a subscriber
     * for a given namespace on a given transport.
     */
    private void removeFromClientDatabase(String namespace,
        NamedChannelDatabase.ChannelDirection channelDirection,
        NamedChannelDatabase.TransportType transportType, ClientId clientId)
    {
        Set<ClientId> clients =
            myClientDatabase.get(namespace, channelDirection, transportType);

        if (clients != null) {
            clients.remove(clientId);
        }
        myShouldPublishResolverStats = true;
    }

    /**
     * Assigns a unique ChannelId to the given namespace and returns the same.
     * If a ChannelId has already been assigned to this namespace, the same
     * ChannelId is returned.
     *
     * @param namespace The namespace to assign a ChannelId to.
     * @return The ChannelId for the given namespace.
     */
    protected ChannelId assignNamespaceId(String namespace)
    {
        ChannelId channelId = myChannelIdRegistry.get(namespace);

        if (channelId == null) {

            if (myParentResolver == null) {
                // If we're the root resolver, the ChannelId will just
                // be a single integer.
                channelId = ChannelId.get(myChannelIdRegistry.getFreeId());
            }
            else {
                // If we have a parent resolver, though, the ChannelId is a new
                // integer appended to the ChannelId assigned to our domain
                // channel by our parent resolver.
                channelId = myDomainChannel.getChannelId().append(
                    myChannelIdRegistry.getFreeId());
            }

            // We need to write this out to the disk before sending it to
            // the client.
            myChannelIdRegistry.put(channelId, namespace);

            LOG.info("Assigned ChannelId: " + channelId
                     + " to " + namespace);
        }

        return channelId;
    }

    /**
     * Checks if there are any regex subscriptions which match the specified
     * newly published namespace and handles this accordingly.
     *
     * @param publishedNamespace The published namespace.
     */
    private void checkForMatchingRegexSubscriptions(
        String publishedNamespace,
        NamedChannelDatabase.TransportType transportType)
    {
        assert ((transportType == TCP) || (transportType == MULTICAST));

        // Check if there are any existing regex subscriptions that
        // match this published namespace.
        for (String regex :
            myClientDatabase.nameSet(REGEX_INPUT, transportType))
        {
            Pattern pattern = Pattern.compile(regex);

            if (pattern.matcher(publishedNamespace).matches()) {
                Set<ClientId> regexSubscribers =
                    myClientDatabase.get(regex, REGEX_INPUT, transportType);

                if (regexSubscribers != null) {

                    final ChannelId regexChannelId =
                        myChannelIdRegistry.get(regex);

                    for (ClientId peerId : regexSubscribers) {

                        send(peerId,
                             new SwiftMessage.RegexChannelId(regex,
                                                             regexChannelId)
                        );
                        mySwiftMessagesSentStats
                            .incrementRegexChannelIdMsgCount();

                        //
                        // For each matching regex subscriber, we fake
                        // a "subscribe" request from that client so
                        // that ChannelId and NOTIFY_* messages are sent
                        // to them.
                        //
                        SwiftMessage.Subscribe subscribeMsg =
                            new SwiftMessage.Subscribe(
                                peerId,
                                publishedNamespace);

                        subscribeMsg.setChannel(myDomainChannel);
                        myWorker.put(subscribeMsg);
                    }
                }
            }
        }
    }

    /**
     * Sends the specified message on the given channel.
     *
     * @param channel The channel to send the message on.
     * @param msg The message to send.
     */
    protected void send(PublisherChannel channel, SwiftMessage msg)
    {
        channel.send(msg);
    }

    /**
     * Sends the specified message to the given client.
     *
     * @param client Client to which message is to be sent.
     * @param msg The message to send.
     */
    protected void send(ClientId client, SwiftMessage msg)
    {
        PublisherChannel ch = myClientIdToPublishedChannelMap.get(client);

        if (ch != null) {
            ch.send(msg);
        }
    }

    /**
     * Sends the specified message to the parent resolver.
     *
     * @param msg The message to send.
     */
    protected void sendToParentResolver(SwiftMessage msg)
    {
        if (myParentResolver != null) {
            myParentResolver.getResolverPublisherChannel().send(msg);
        }
        else {
            LOG.warning(
                "Cannot send a message to CentralResolver "
                + "since there is no associated channel. "
                + "Dropping the message " + msg
            );
        }
    }

    /**
     * Returns true if this TimeoutEvent should be processed by the resolver.
     * False, otherwise.
     *
     * <p>This timeout event should not be processed if
     * <ol>
     * <li>The heartbeat session with the client is up now.
     * <li>If this TimeoutEvent was generated before the
     *     {@link SwiftProperties#getTimeoutPollPeriodMs()}
     *     from now and is too old to process.
     * </ol>
     */
    protected boolean shouldProcessTimeout(HeartbeatSession.TimeoutEvent event)
    {
        ClientId clientId = event.getSession().getClientId();

        //
        // Note that it's possible that there were client heartbeats sitting
        // in the queue waiting to be processed when this timeout was
        // triggered and enqueued. We need to process this TimeoutEvent
        // only if the heartbeat status with this client is still not up.
        //
        if (isHeartbeatUp(clientId)) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Dropping the TimeoutEvent for client: "
                        + clientId + " since heartbeat session is up now.");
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
        if ((System.nanoTime() - event.getEventCreationTimeNs()) >
            timeoutPollPeriodNs)
        {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Dropping stale TimeoutEvent for the client: "
                        + clientId);
            }
            return false;
        }

        return true;
    }

    /**
     * Give the CentralResolver access to the EventDispatcher we share.
     */
    public EventDispatcher getDispatcher()
    {
        return myDispatcher;
    }

    /**
     * Return the ReceivingChannelRegistry which is used to maintain a mapping
     * from the NetworkChannel to NamedChannel.
    */
    protected ReceivingChannelRegistry getReceivingChannelRegistry()
    {
        return myReceivingChannelRegistry;
    }

    /**
     * Returns {@link #myWorker}.
     *
     * <p>Currently, we use this only in unit tests.
     */
    protected Worker getWorker()
    {
        return myWorker;
    }

    /**
     * Returns {@link #myClientIdToHbSessionMap}.
     *
     * <p>Currently, we use this only in unit tests.
     */
    protected Map<ClientId, HeartbeatSession> getClientToHeartbeatSession()
    {
        return myClientIdToHbSessionMap;
    }

    /**
     * Returns the {@link #myHbScheduler}.
     *
     * <p>Currently, we use this only in unit tests.
     */
    protected HeartbeatScheduler getHeartbeatScheduler()
    {
        return myHbScheduler;
    }

    /**
     * Returns {@link #myClientDatabase}.
     *
     * <p>Currently, we use this only in unit tests.
     */
    protected NamedChannelDatabase<Set<ClientId>> getClientDatabase()
    {
        return myClientDatabase;
    }

    /**
     * Returns the ClientId of this resolver.
     */
    public ClientId getClientId()
    {
        return myClientId;
    }

    /**
     * Returns the ResolverClient instance which is used to talk to
     * our parent resolver.
     */
    public ResolverClient getParentResolverClient()
    {
        return myParentResolver;
    }

    /**
     * Returns the resolver registry creation time in milliseconds since
     * the epoch.
     */
    private long getRegistryCreationTime()
    {
        return myChannelIdRegistry.getRegistryCreationTimeMs();
    }

    /**
     * Checks if the heartbeat status with the client is still marked up.
     * We should remove this when we make resolver-client communication
     * durable and use in-channel heartbeats instead of special
     * resolver-client heartbeat implementation.
     *
     * @param client ClientId of the client for which we want to evaluate
     *               heartbeat status.
     * @return true if the heartbeat status with the client is currently
     *         marked up.
     */
    protected boolean isHeartbeatUp(ClientId client)
    {
        HeartbeatSession hbSession = myClientIdToHbSessionMap.get(client);

        if (hbSession != null) {
            return !hbSession.hasTimedOut(System.nanoTime());
        }
        return false;
    }

    /**
     * Receives events from the EventDispatcher and puts them onto the
     * DomainResolver's own private worker, if they apply to this
     * DomainResolver.
     */
    @Override
    public void handle(Object obj)
    {
        if (obj instanceof HeartbeatSession.HeartbeatEvent) {
            HeartbeatSession.HeartbeatEvent hbEvent =
                (HeartbeatSession.HeartbeatEvent) obj;

            // If the event is a hb event on one of our clients'
            // hb sessions, we need to process it.
            if (myClientIdToHbSessionMap.containsValue(hbEvent.getSession())) {
                myWorker.put(obj);

                return;
            }
        }
        else if (obj instanceof SwiftMessage) {
            SwiftMessage msg = (SwiftMessage) obj;

            // If the message is from one of our clients, it would be received
            // over one of the subchannels of our domain channel.
            if (myDomainChannel.hasSubChannel(
                (SubscriberChannel) msg.getChannel()))
            {
                myWorker.put(obj);

                return;
            }

            // Also, if the message is from our parent resolver we may need
            // to process it in order to register and unregister clients when
            // they connect/disconnect.
            if ((myParentResolver != null)
                && myParentResolver.getResolverSubscriberChannel().equals(
                    msg.getChannel()))
            {
                myWorker.put(obj);

                return;
            }
        }
    }

    /**
     * Registers the required MBeans with the MBeanServer.
     */
    private void registerMBeans()
    {
        try {
            DPlatformMBeanServer.registerMBean(new DMBeanImpl());
            DPlatformMBeanServer.registerMBean(new ResolverStats());

            LOG.info("Resolver JMX Service URL : "
                     + DPlatformMBeanServer.getJMXServiceURL());
        }
        catch (NotCompliantMBeanException e) {
            throw new RuntimeException("MBean is not JMX compliant.", e);
        }
    }

    /**
     * MBean interface to expose resolver related statistics to SONAR.
     */
    public interface ResolverStatsMBean extends ResourceMBean
    {
        /**
         * Gets the number of clients currently connected to the resolver.
         */
        public int getNumClients();
    }

    /**
     * Implementation for ResolverStatsMBean.
     */
    @SonarMBeanInfo(isPush = false)
    public class ResolverStats extends AbstractResourceMBean
        implements ResolverStatsMBean
    {
        /**
         * Name of the MBean.
         */
        private static final String MBEAN_NAME = "ResolverStats";

        /**
         * Attribute name to expose the number of clients connected to
         * the resolver.
         */
        private static final String NUM_CLIENTS_ATTR_STRING =
            "Number of Clients";

        /**
         * SONAR message when the number of clients connected to the
         * resolver is below the threshold value.
         */
        private static final String MSG_OK = "OK";

        /**
         * SONAR message format to display a warning message when
         * the number of clients connected to the resolver exceeds
         * the threshold value.
         */
        private static final String MSG_CLIENTS_COUNT_FORMAT =
            "Current number of clients: %d exceeds threshold.";

        /**
         * Threshold for the number of clients connected to the resolver.
         * A SONAR warning is triggered if the number of clients exceeds
         * this threshold.
         */
        private final int NUM_OF_CLIENTS_THRESHOLD =
            SwiftProperties.getNumClientsThresholdForResolverMBean();

        /**
         * Constructor.
         */
        public ResolverStats()
        {
            super(
                TransponderProperties.getAppName()
                + Metric.SEPARATOR + MBEAN_NAME,
                Resource.Type.COMMON
            );
        }

        /**
         * {@inheritDoc}
         */
        @Override
        @SonarMBeanAttributeInfo(attributeName = NUM_CLIENTS_ATTR_STRING)
        public int getNumClients()
        {
            return myClientIdToHbSessionMap.size();
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public String getResourceMessage()
        {
            final int numClients = getNumClients();

            if (numClients > NUM_OF_CLIENTS_THRESHOLD) {
                return String.format(MSG_CLIENTS_COUNT_FORMAT, numClients);
            }
            else {
                return MSG_OK;
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public Resource.State getResourceState()
        {
            if (getNumClients() > NUM_OF_CLIENTS_THRESHOLD) {
                return Resource.State.WARNING;
            }
            else {
                return Resource.State.OK;
            }
        }
    }

    /**
     * Helper class to hold all information related to a namespace. This
     * class helps to flatten namespace information into a table.
     */
    public static class NamespaceInfo implements Serializable
    {
        private static final long serialVersionUID = 1L;

        /**
         * Constants used to write boolean flags as a byte in SwiftMessages.
         */
        private static final byte TRUE  = (byte) 1;
        private static final byte FALSE = (byte) 0;

        /**
         * The namespace.
         */
        private final String myNamespace;

        /**
         * ChannelId assigned to a given namespace.
         */
        private final String myChannelId;

        /**
         * Flag indicating whether a given namespace is being
         * published over TCP transport.
         */
        private final boolean myIsUsingTcp;

        /**
         * Flag indicating whether a given namespace is being
         * published over multicast transport.
         */
        private final boolean myIsUsingMulticast;

        /**
         * Multicast Address being used for a given namespace.
         */
        private final String myMulticastAddress;

        /**
         * Set of publishers on this namespace.
         */
        private final Set<ClientId> myPublishers;

        /**
         * Set of subscribers on this namespace.
         */
        private final Set<ClientId> mySubscribers;

        /**
         * Constructor.
         *
         * @param namespace The given namespace.
         * @param channelId ChannelId assigned to the given namespace.
         * @param isUsingTcp Flag indicating whether the given namespace
         *                   is being published over TCP transport.
         * @param isUsingMulticast Flag indicating whether the given namespace
         *                         is being published over multicast transport.
         * @param mcastAddress The multicast address being used for the given
         *                     namespace.
         */
        public NamespaceInfo(String namespace,
                             String channelId,
                             boolean isUsingTcp,
                             boolean isUsingMulticast,
                             String mcastAddress)
        {
            this(namespace, channelId, isUsingTcp, isUsingMulticast,
                 mcastAddress, null, null);
        }

        /**
         * Constructor.
         *
         * @param namespace The given namespace.
         * @param channelId ChannelId assigned to the given namespace.
         * @param isUsingTcp Flag indicating whether the given namespace
         *                   is being published over TCP transport.
         * @param isUsingMulticast Flag indicating whether the given namespace
         *                         is being published over multicast transport.
         * @param mcastAddress The multicast address being used for the given
         *                     namespace.
         * @param publishers The publishers on the given namespace.
         * @param subscribers The subscribers on the given namespace.
         */
        public NamespaceInfo(String namespace,
                             String channelId,
                             boolean isUsingTcp,
                             boolean isUsingMulticast,
                             String mcastAddress,
                             Set<ClientId> publishers,
                             Set<ClientId> subscribers)
        {
            myNamespace = namespace;
            myChannelId = channelId;
            myIsUsingTcp = isUsingTcp;
            myIsUsingMulticast = isUsingMulticast;
            myMulticastAddress = mcastAddress;
            myPublishers = publishers;
            mySubscribers = subscribers;
        }

        /**
         * Returns true if this NamespaceInfo has given Client as one of the
         * publishers on its namespace.
         */
        public boolean isPublisher(ClientId client)
        {
            return myPublishers.contains(client);
        }

        /**
         * Returns true if this NamespaceInfo has given Client as one of the
         * subscribers on its namespace.
         */
        public boolean isSubscriber(ClientId client)
        {
            return mySubscribers.contains(client);
        }

        /**
         * Returns the namespace to be exposed.
         */
        public String getNamespace()
        {
            return myNamespace;
        }

        /**
         * Returns the ChannelId assigned to a given namespace.
         */
        public String getChannelId()
        {
            return myChannelId;
        }

        /**
         * Returns true if a given namespace is being published
         * over TCP transport.
         */
        public boolean isTcp()
        {
            return myIsUsingTcp;
        }

        /**
         * Returns true if a given namespace is being published over
         * multicast transport.
         */
        public boolean isMulticast()
        {
            return myIsUsingMulticast;
        }

        /**
         * Returns the multicast address over which a given namespace
         * is being published.
         */
        public String getMulticastAddress()
        {
            return myMulticastAddress;
        }

        /**
         * Returns the set of publishers on this namespace.
         */
        public Set<ClientId> getPublishers()
        {
            return myPublishers;
        }

        /**
         * Returns the set of subscribers on this namespace.
         */
        public Set<ClientId> getSubscribers()
        {
            return mySubscribers;
        }

        /**
         * Writes the namespace related information into the given
         * ByteBuffer.
         *
         * @param buf The given ByteBuffer.
         */
        public void write(ByteBuffer buf)
        {
            SwiftMessage.stringToBuffer(myNamespace, buf);
            SwiftMessage.stringToBuffer(myChannelId, buf);

            buf.put(myIsUsingTcp ? TRUE : FALSE);
            buf.put(myIsUsingMulticast ? TRUE : FALSE);

            SwiftMessage.nullableStringToBuffer(myMulticastAddress, buf);

            buf.putInt(myPublishers.size());
            for (ClientId clientid : myPublishers) {
                clientid.write(buf, true);
            }

            buf.putInt(mySubscribers.size());
            for (ClientId clientid : mySubscribers) {
                clientid.write(buf, true);
            }
        }

        /**
         * Reads the NamespaceInfo object from the ByteBuffer.
         *
         * @param buf The byte buffer from which we want to read a
         *            NamespaceInfo object.
         * @return The NamespaceInfo Object read from the buffer.
         */
        public static NamespaceInfo read(ByteBuffer buf)
        {
            String namespace = SwiftMessage.bufferToString(buf);
            String channelId = SwiftMessage.bufferToString(buf);

            boolean isUsingTcp = (buf.get() == TRUE ? true : false);
            boolean isUsingMulticast = (buf.get() == TRUE ? true : false);

            String multicastAddress = SwiftMessage.bufferToNullableString(buf);

            int pubSetSize = buf.getInt();
            Set<ClientId> publishers = new HashSet<>();
            for (int i = 0; i < pubSetSize; i++) {
                publishers.add(ClientId.read(buf));
            }

            int subSetSize = buf.getInt();
            Set<ClientId> subscribers = new HashSet<>();
            for (int i = 0; i < subSetSize; i++) {
                subscribers.add(ClientId.read(buf));
            }

            return new NamespaceInfo(namespace,
                                     channelId,
                                     isUsingTcp,
                                     isUsingMulticast,
                                     multicastAddress,
                                     publishers,
                                     subscribers);
        }

        /**
         * Returns the complete serialized length of this object.
         */
        public int getSerializedLength()
        {
            int size = SwiftMessage.serializedStringLength(myNamespace)
                + SwiftMessage.serializedStringLength(myChannelId)
                + 1  // isUsingTCP
                + 1  // isUsingMulticast
                + SwiftMessage.serializedNullableStringLength(myMulticastAddress)
                + 4  // Size of publishers set
                + 4; // Size of subscribers set

            for (ClientId clientid : myPublishers) {
                size += clientid.getSerializedLength();
            }

            for (ClientId clientid : mySubscribers) {
                size += clientid.getSerializedLength();
            }
            return size;
        }

        /**
         * The hash of a NamespaceInfo is the hash of its namespace.
         */
        @Override
        public int hashCode()
        {
            return (myNamespace == null) ? 0 : myNamespace.hashCode();
        }

        /**
         * Two NamespaceInfos are equal if their namespace values are equal.
         */
        @Override
        public boolean equals(Object obj)
        {
            if (this == obj) {
                return true;
            }

            if (obj instanceof NamespaceInfo) {
                return myNamespace.equals(((NamespaceInfo) obj).myNamespace);
            }

            return false;
        }
    }

    /**
     * DMBean interface to expose namespace related state like
     * ChannelId, transport type, multicast address and list of
     * publishers and subscribers for a given namespace.
     */
    public interface DMBean
    {
        /**
         * Gets the table which has information about all the
         * namespaces being managed by this DomainResolver.
         */
        Set<NamespaceInfo> getNamespaceTable();

        /**
         * Gets the column names to be displayed in the table.
         */
        List<String> getNamespaceTableColumnNames();

        /**
         * Gets the publishers on a given namespace.
         *
         * @param namespace The given namespace.
         */
        String getPublishers(String namespace);

        /**
         * Gets the subscribers for a given namespace.
         *
         * @param namespace The given namespace.
         */
        String getSubscribers(String namespace);
    }

    /**
     * DMBean implementation to expose namespace related state.
     */
    public class DMBeanImpl extends StandardMBean implements DMBean
    {
        /**
         * List of column names to be displayed in the table.
         */
        private final List<String> NAMESPACE_TABLE_COLUMNS =
            Collections.unmodifiableList(
                Arrays.asList("Namespace", "ChannelId", "Tcp",
                              "Multicast", "MulticastAddress"));

        /**
         * Constructor.
         *
         * @throws NotCompliantMBeanException if the MBean is not JMX compliant.
         */
        public DMBeanImpl() throws NotCompliantMBeanException
        {
            super(DMBean.class);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public Set<NamespaceInfo> getNamespaceTable()
        {
            // When obtaining the namespace table for Mbeans, we don't need
            // the publisher/subscriber information in the result. We lookup
            // publisher/subscriber information only if required based on
            // user action.
            return Resolver.this.getNamespaceTable(false);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public List<String> getNamespaceTableColumnNames()
        {
            return NAMESPACE_TABLE_COLUMNS;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public String getPublishers(String namespace)
        {
            Set<ClientId> publishers = lookUpPublishers(namespace);
            return !publishers.isEmpty() ? publishers.toString() : "None";
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public String getSubscribers(String namespace)
        {
            Set<ClientId> subscribers = lookUpSubscribers(namespace);

            return !subscribers.isEmpty() ? subscribers.toString() : "None";
        }
    }

    /**
     * Returns a set of NamespaceInfo objects containing all
     * namespace related information from this Resolver's state.
     *
     * @param includePublishersSubscribers Flag indicating whether the
     *                                     information related to publishers
     *                                     and subscribers for a namespace
     *                                     should be included in the result.
     */
    private Set<NamespaceInfo> getNamespaceTable(boolean includePublishersSubscribers)
    {
        Set<NamespaceInfo> table = new HashSet<>();

        for (Map.Entry<String, ChannelId> entry :
             myChannelIdRegistry.getNamespaceToIdMap().entrySet())
        {
            final String namespace = entry.getKey();
            final String channelId = entry.getValue().toString();

            final boolean isUsingTcp = isNamespaceUsingTcp(namespace);
            final boolean isUsingMulticast =
                isNamespaceUsingMulticast(namespace);

            final InetAddress multicastAddress =
                myNamespaceToMcastAddressMap.get(namespace);

            String mcastAddressStr = null;
            if (multicastAddress != null) {
                mcastAddressStr = multicastAddress.toString();
            }

            if (includePublishersSubscribers) {
                Set<ClientId> publishers = lookUpPublishers(namespace);
                Set<ClientId> subscribers = lookUpSubscribers(namespace);

                table.add(new NamespaceInfo(namespace,
                                            channelId,
                                            isUsingTcp,
                                            isUsingMulticast,
                                            mcastAddressStr,
                                            publishers,
                                            subscribers));
            }
            else {
                table.add(new NamespaceInfo(namespace,
                                            channelId,
                                            isUsingTcp,
                                            isUsingMulticast,
                                            mcastAddressStr));
            }
        }
        return table;
    }

    /**
     * Checks if the given namespace is being published over TCP
     * transport.
     *
     * @param namespace The given namespace.
     * @return true if the given namespace is being published over
     *         TCP transport, false otherwise.
     */
    private boolean isNamespaceUsingTcp(String namespace)
    {
        Set<ClientId> tcpPublishers =
            myClientDatabase.get(namespace, OUTPUT, TCP);

        if ((tcpPublishers != null) && !tcpPublishers.isEmpty()) {
            return true;
        }
        return false;
    }

    /**
     * Checks if the given namespace is being published over multicast
     * transport.
     *
     * @param namespace The given namespace.
     * @return true if the given namespace is being published over
     *         multicast transport, false otherwise.
     */
    private boolean isNamespaceUsingMulticast(String namespace)
    {
        Set<ClientId> mcastPublishers =
            myClientDatabase.get(namespace, OUTPUT, MULTICAST);

        if ((mcastPublishers != null) && !mcastPublishers.isEmpty()) {
            return true;
        }
        return false;
    }

    /**
     * Returns the set of publishers on a particular namespace.
     *
     * @param namespace The namespace for which we need to lookup the
     *                  publishers.
     * @return The set of publishers.
     */
    private Set<ClientId> lookUpPublishers(String namespace)
    {
        Set<ClientId> publishers = new HashSet<>();

        Set<ClientId> mcastPublishers =
            myClientDatabase.get(namespace, OUTPUT, MULTICAST);

        if ((mcastPublishers != null) && !mcastPublishers.isEmpty()) {
            publishers.addAll(mcastPublishers);
        }

        Set<ClientId> tcpPublishers =
            myClientDatabase.get(namespace, OUTPUT, TCP);

        if ((tcpPublishers != null) && !tcpPublishers.isEmpty()) {
            publishers.addAll(tcpPublishers);
        }
        return publishers;
    }

    /**
     * Returns the set of subscribers on a particular namespace.
     *
     * @param namespace The namespace for which we need to lookup
     *                  subscribers.
     * @return The set of subscribers.
     */
    private Set<ClientId> lookUpSubscribers(String namespace)
    {
        Set<ClientId> result = new HashSet<>();

        //
        // Note that we do not need to check separately for the
        // subscribers using TCP transport. Since the subscription
        // protocol is transport independent, the list of subscribers
        // using multicast transport would be same as that using TCP
        // transport.
        //
        Set<ClientId> subscribers =
            myClientDatabase.get(namespace, INPUT, MULTICAST);

        if (subscribers != null) {
            result.addAll(subscribers);
        }
        return result;
    }

    /**
     * Main method to launch this Resolver.
     */
    public static void main(String [] args)
    {
        // Set the header to be used for the log file(s).
        LogFactory.setHead(ProcessInfo.stringVmInfo(args));

        TerminatingThreadGroup.runInTerminatingThreadGroup(
            () -> {
                final Resolver resolver =
                    new Resolver(SwiftProperties.getDomainName(), false);
                resolver.start();

                // Add shutdown task to stop the Resolver gracefully.
                ShutdownTasks.addShutdownHook(
                    resolver::stop,
                    "ShutdownHook-Resolver"
                );
            }
        );
    }
}
