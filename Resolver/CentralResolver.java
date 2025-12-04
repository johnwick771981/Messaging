package johnwick771981.smart.swift;

import static johnwick771981.smart.swift.NamedChannelDatabase.ChannelDirection.REGEX_INPUT;
import static johnwick771981.smart.swift.NamedChannelDatabase.TransportType.TCP;

import johnwick771981.common.svcdirector.Executive;
import johnwick771981.common.svcdirector.Executive.ServiceOption;
import johnwick771981.common.svcdirector.Executive.ServiceOptionType;
import johnwick771981.common.svcdirector.ServiceDirectorException;
import johnwick771981.common.util.ChainedHandler;
import johnwick771981.common.util.LogFactory;
import johnwick771981.common.util.ProcessInfo;
import johnwick771981.common.util.ShutdownTasks;
import johnwick771981.common.util.TerminatingThreadGroup;
import johnwick771981.common.util.Worker;
import johnwick771981.common.util.concurrent.ThreadUtil;

import johnwick771981.smart.swift.ClientId.InvalidClientIdException;

import java.net.InetSocketAddress;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimerTask;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * A special Resolver that doesn't need its own parent ResolverClient
 * because all applications have the ability to communicate with it hardcoded.
 *
 * <p>Unlike a normal DomainResolver, the CentralResolver receives all incoming
 * messages on the special namespace "/", and bypasses the NamedChannel system
 * altogether when replying to its clients, instead using a dedicated
 * TCPNetworkChannel.
 *
 * <p>The other difference is that because the CentralResolver has no parent
 * resolver to send NOTIFY_PUBLISH messages when a client connects to it,
 * the clients themselves need to send a special CRConnect message in order
 * to register themselves with the CentralResolver.
 *
 * @author lokshai
 * @author djeup
 */
public class CentralResolver extends Resolver
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(CentralResolver.class);

    /**
     * The root namespace over which this resolver receives client requests.
     */
    public static final String ROOT_NAMESPACE = "/";

    /**
     * The reserved ID for the root namespace used to
     * communicate with the CentralResolver.
     */
    public static final int ROOT_NAMESPACE_ID = 0;

    /**
     * This "domain" is analogous to the domain of a DomainResolver;
     * we just give it to our base class so that it has a domain
     * to use. When we receive messages on "/" we re-post them onto
     * the corresponding /rsv/root/<clientid> namespaces expected
     * by the base class.
     */
    private static final String ROOT_DOMAIN = "root";

    /**
     * The prefix used for the root channel on which CentralResolver
     * receives messages from the clients.
     */
    private static final String ROOT_CHANNEL_PREFIX =
        RSV_PREFIX + ROOT_DOMAIN + SEPARATOR;

    /**
     * The application id of the CentralResolver.
     */
    private static final String CENTRAL_RESOLVER_APP_ID = "CentralResolver";

    /**
     * The interval time in milliseconds at which this CentralResolver
     * should publish CRPresence messages after its startup.
     */
    private static final long CR_PRESENCE_PUBLISHING_INTERVAL_MS = 5 * 1000;

    /**
     * The maximum time for which this CentralResolver publishes the
     * CRPresence messages.
     *
     * <p>Note that CRPresence messages would be published for some time
     * in the startup and later again when CentralResolver hears a presence
     * notification from any other remote CentralResolvers.
     */
    private static final long MAX_CR_PRESENCE_PUBLISH_TIME_MS = 2 * 60 * 1000;

    /**
     * Maximum time a CentralResolver tries to lookout for a master
     * CentralResolver without processing client's requests.
     *
     * <p>If this CentralResolver hears the presence of a master CR within
     * this time, it aborts. Otherwise, it starts processing client's requests
     * assuming that there is no other CR running in this resolver network.
     */
    private static final long MAX_MASTER_CR_LOOKOUT_TIME_MS = 30 * 1000;

    /**
     * Initial time delay in milliseconds for Central Resolver service name
     * registration retries in case of any failures.
     */
    private static final long INITIAL_SVC_REGISTRATION_RETRY_INTERVAL_MS =
        2 * 1000;

    /**
     * Maximum time delay in milliseconds for Central Resolver service name
     * registration retries in case of any failures.
     */
    private static final long MAX_SVC_REGISTRATION_RETRY_INTERVAL_MS =
        30 * 1000;

    /**
     * Maximum number of service registration tries with Service Director
     * before Central Resolver exits.
     */
    private static final long MAX_SERVICE_REGISTRATION_ATTEMPTS =
        SwiftProperties.getMaxCentralResolverServiceRegistrationAttempts();

    /**
     * Flag indicating whether this CentralResolver is configured to run
     * as a master CentralResolver and should take over the responsibility
     * for 'root' domain even if another instance is already running.
     */
    private static final boolean IS_MASTER_CENTRAL_RESOLVER =
        SwiftProperties.isForceDomainTakeOver();

    /**
     * Service Director service name which will be used to register
     * Central Resolver.
     */
    private static final String CENTRAL_RESOLVER_SERVICE_NAME =
        SwiftProperties.getCentralResolverServiceName();

    /**
     * The channel on "/" that the CentralResolver uses to receive
     * messages from its clients.
     */
    private final SubscriberChannel myRootChannel;

    /**
     * The NetworkChannel used to reply to the CentralResolver's clients.
     */
    private final TCPNetworkChannel myClientReplyChannel;

    /**
     * The TCPNetworkChannel used to initiate connections to the remote
     * CentralResolvers if there are any instances already running.
     *
     * <p>Though this channel is used to initiate connection attempts to
     * remote CentralResolvers (if there are any), we still use
     * {@link #myClientReplyChannel} to actually send messages to the remote
     * CentralResolvers since it would avoid reserving another ChannelId
     * for CR communication.
     */
    private final TCPNetworkChannel myCRConnectingChannel;

    /**
     * Map from domain name to the address of the corresponding
     * DomainResolver's snapshot location server.
     */
    private final HashMap<String, InetSocketAddress>
        mySnapshotLocationServerAddressMap = new HashMap<>();

    /**
     * Set of ClientIds of our configured remote CentralResolvers in this
     * resolver network.
     */
    private Set<ClientId> myConfiguredRemoteCRs;

    /**
     * The TimerTask which sends our presence messages periodically.
     */
    private TimerTask myPresencePublishingTask = null;

    /**
     * The TimerTask to stop publishing our presence messages after
     * {@link #CR_PRESENCE_PUBLISHING_INTERVAL_MS}.
     */
    private TimerTask myStopPublishingPresenceMessagesTask = null;

    /**
     * Flag indicating if this CentralResolver is currently looking out for
     * any possibly existing master CentralResolver.
     *
     * <p>Note that CentralResolver waits for sometime during startup to
     * check if there is any senior/master resolver before it actually
     * processes client's requests. This is to ensure that there is only one
     * CentralResolver running in a resolver network. This is required
     * especially in case of DR event.
     *
     * <p>We should allow only the master CR to serve the client's requests
     * and other CRs should abort on hearing notifications from master CR.
     */
    private boolean myIsLookingOutForMasterCR;

    /**
     * In order for the normal DomainResolver event processing to
     * work correctly, we need to cheat a little and take all messages
     * sent to "/" and put them onto our domain channel, which is where
     * the DomainResolver typically expects to get its messages.
     */
    private class CRPreprocessor
        implements Worker.Handler<Object>
    {
        @Override
        public void handle(Object obj)
        {
            if (obj instanceof SwiftMessage) {
                SwiftMessage msg = (SwiftMessage) obj;

                if (myRootChannel.equals(msg.getChannel())) {
                    msg.setChannel(myDomainChannel);
                }
            }
        }
    }

    /**
     * Handle the CRConnect message, setting up a heartbeat session
     * with the client that's trying to connect.
     */
    private class CRConnectHandler
        implements Worker.Handler<SwiftMessage.CRConnect>
    {
        @Override
        public void handle(SwiftMessage.CRConnect msg)
        {
            if (myDomainChannel.equals(msg.getChannel())) {

                final byte version = msg.getClientVersion();
                final ClientId clientId = msg.getClientId();

                if (version != SwiftProperties.SWIFT_VERSION) {
                    //
                    // If the SWIFT version used by the client doesn't match
                    // our version, send a CLIENT_VERSION_MISMATCH message
                    // to the client so that it can detect this and abort.
                    //
                    LOG.info(
                        "Sending a version mismatch notification to client "
                        + clientId
                        + " using SWIFT version " + version
                        + " since this is incompatible with our version "
                        + SwiftProperties.SWIFT_VERSION
                    );

                    send(clientId,
                         new SwiftMessage.ClientVersionMismatch(
                            SwiftProperties.SWIFT_VERSION)
                    );
                    return;
                }

                LOG.info("Received a CRConnect message from " + clientId
                         + " over channel " + msg.getChannel().getNamespace());

                registerClient(clientId);

                //
                // Send the available snapshot location server
                // information to this new client.
                //
                if (!mySnapshotLocationServerAddressMap.isEmpty()) {

                    send(clientId,
                         new SwiftMessage.NotifySnapshotLocationServerInfo(
                            mySnapshotLocationServerAddressMap)
                    );
                }
            }
        }
    }

    /**
     * Handler for the timeout in incoming heartbeats from clients.
     */
    private class TimeoutHandler
        extends ChainedHandler<HeartbeatSession.TimeoutEvent>
    {
        public TimeoutHandler(Worker.Handler<HeartbeatSession.TimeoutEvent> h)
        {
            super(h);
        }

        @Override
        public void pleaseHandle(HeartbeatSession.TimeoutEvent event)
        {
            // Check if we should process this timeout event.
            if (!shouldProcessTimeout(event)) {
                return;
            }

            final ClientId clientId = event.getSession().getClientId();

            LOG.info("Connection with the client " + clientId
                     + " has timed out.");

            // Remove this client from myClientReplyChannel so that
            // we close our TCP connection with it.
            myClientReplyChannel.removeRemotePeer(clientId);
        }
    }

    /**
     * Handler for the Disconnect message from clients.
     */
    private class ClientDisconnectHandler
        extends ChainedHandler<SwiftMessage.Disconnect>
    {
        public ClientDisconnectHandler(Worker.Handler<SwiftMessage.Disconnect> h)
        {
            super(h);
        }

        @Override
        public void pleaseHandle(SwiftMessage.Disconnect msg)
        {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE, "Received " + msg);
            }

            // Remove this client from myClientReplyChannel so that
            // we disconnect from this peer.
            myClientReplyChannel.removeRemotePeer(msg.getClientId());
        }
    }

    /**
     * Handler for the RegisterDomainResolver message from a DomainResolver.
     */
    private class RegisterDomainResolverHandler
        implements Worker.Handler<SwiftMessage.RegisterDomainResolver>
    {
        @Override
        public void handle(SwiftMessage.RegisterDomainResolver msg)
        {
            ClientId resolverId = msg.getClientId();
            String regex        = msg.getRegex();

            LOG.info("Received registration request from " + resolverId
                     + " for the domain " + regex + " with force take over: "
                     + msg.shouldForceDomainTakeOver());

            // Do not process the request further if this is a duplicate
            // DomainResolver for this domain.
            if (isDomainResolverDuplicate(resolverId, regex,
                                          msg.shouldForceDomainTakeOver()))
            {
                return;
            }

            // Fake a SubscribeRegex message from this DomainResolver so that
            // we register it as a regex subscriber to the domain channel.
            // This is required so that super class can provide client-resolver
            // discovery related notifications.
            SwiftMessage.SubscribeRegex subRegex =
                new SwiftMessage.SubscribeRegex(resolverId, regex);
            subRegex.setChannel(myDomainChannel);

            myWorker.put(subRegex);

            // Assign and reply back with a RegexChannelId so that the
            // DomainResolver starts its regex channel.
            ChannelId channelId = assignNamespaceId(regex);

            LOG.info("Sending RegexChannelId " + channelId
                     + " to DomainResolver " + resolverId
                     + " for the domain " + regex);

            send(resolverId, new SwiftMessage.RegexChannelId(regex, channelId));
            mySwiftMessagesSentStats.incrementRegexChannelIdMsgCount();
        }
    }

    /**
     * Handler for the SnapshotLocationServerInfo message from DomainResolvers.
     */
    private class SnapshotLocationServerInfoHandler
        implements Worker.Handler<SwiftMessage.SnapshotLocationServerInfo>
    {
        @Override
        public void handle(SwiftMessage.SnapshotLocationServerInfo msg)
        {
            if (myDomainChannel.equals(msg.getChannel())) {
                final String domain = msg.getDomain();
                final InetSocketAddress snapshotLocationServer =
                    msg.getSnapshotLocationServerAddress();

                final InetSocketAddress oldSnapshotLocationServer =
                    mySnapshotLocationServerAddressMap.get(domain);

                // Check if the snapshot location server information has
                // changed and accordingly update all the clients.
                if (!snapshotLocationServer.equals(oldSnapshotLocationServer)) {

                    mySnapshotLocationServerAddressMap.put(
                        domain, snapshotLocationServer);

                    LOG.info("Sending notification about the snapshot"
                             + " location server address "
                             + snapshotLocationServer
                             + " for domain " + domain);

                    final SwiftMessage.SnapshotLocationServerInfo
                        snapshotLocationServerInfo =
                            new SwiftMessage.SnapshotLocationServerInfo(
                                domain, snapshotLocationServer);

                    //
                    // Currently, we send this information to all our clients
                    // over TCP. We may change this to use multicast if this
                    // turns out to be performance bottleneck.
                    //
                    for (ClientId client : myClientIdToHbSessionMap.keySet()) {
                        send(client, snapshotLocationServerInfo);
                    }
                }
            }
        }
    }

    /**
     * Handler for the CRPresence message that is sent by the other
     * CentralResolvers.
     */
    private class CRPresenceHandler
        implements Worker.Handler<SwiftMessage.CRPresence>
    {
        @Override
        public void handle(SwiftMessage.CRPresence msg)
        {
            // Drop the message if this message is not received from one
            // of the CentralResolvers from our configured list.
            List<InetSocketAddress> crAddresses =
                SwiftProperties.getCentralResolverAddresses();

            //
            // Note we should always compare the InetSocketAddresses here
            // since the two ClientIds would be different here as one would
            // have null pid and other will have a valid pid.
            //
            if (!crAddresses.contains(msg.getClientId().getAddr())) {
                return;
            }

            LOG.info("Received notification about another CentralResolver"
                     + " presence: " + msg);

            // If the remote CentralResolver is a master CentralResolver,
            // we simply abort respecting the master CentralResolver.
            if (msg.isMasterCentralResolver()) {
                throw new RuntimeException(
                    "Master CentralResolver discovered at "
                    + msg.getClientId() + ". Aborting..");
            }

            if (IS_MASTER_CENTRAL_RESOLVER) {
                // Start publishing the CRPresence notifications so that
                // all other CRs would abort after hearing this notification.
                startPublishingCRPresence();
            }
            else {
                // This means that both the remote CentralResolver and this
                // CentralResolver are not configured to take over the root
                // domain. So, we respect the older CR in this case.
                long upTime = ProcessInfo.getUptime();

                if (upTime != -1 && upTime < msg.getUpTime()) {
                    throw new RuntimeException(
                        "Discovered a senior CentralResolver running at "
                        + msg.getClientId() + ". Exiting..");
                }

                // We simply log a warning and continue since we are older
                // than the remote CentralResolver.
                LOG.warning("Detected a younger CentralResolver running at "
                            + msg.getClientId());
                startPublishingCRPresence();
            }
        }
    }

    /**
     * Returns the set of ClientIds of the remote CentralResolvers which are
     * configured to run for our resolver network.
     */
    private Set<ClientId> getRemoteCentralResolverClientIds()
    {
        Set<ClientId> crs = new HashSet<>();

        List<InetSocketAddress> crAddresses =
            SwiftProperties.getCentralResolverAddresses();

        // If no CentralResolver address is configured or if the configured
        // CentralResolver address does not contain our address, we do not
        // need to populate any entries. This would avoid the confusion where
        // accidentally this CentralResolver is configured with other list
        // of CentralResolver hosts.
        if (crAddresses.isEmpty() ||
            !crAddresses.contains(getClientId().getAddr()))
        {
            return crs;
        }

        for (InetSocketAddress addr :
            SwiftProperties.getCentralResolverAddresses())
        {
            // We don't want to add our own address here.
            if (!addr.equals(getClientId().getAddr())) {
                crs.add(ClientId.obtain(addr, 0, CENTRAL_RESOLVER_APP_ID));
            }
        }

        return crs;
    }

    /**
     * Constructor.
     */
    public CentralResolver()
    {
        super(ROOT_DOMAIN, true);

        // Make this CentralResolver to try connecting to the remote
        // CentralResolvers if any.
        myCRConnectingChannel =
            new TCPNetworkChannel(myNetworkLayer,
                                  true,
                                  getDispatcher(),
                                  getReceivingChannelRegistry());

        //
        // If we are using Service Director, we don't need to look out for
        // any remote Central Resolver as Service Director will ensure that
        // only one Central Resolver instance has the service registration
        // at any time.
        //
        if (CENTRAL_RESOLVER_SERVICE_NAME == null) {

            //
            // If we are not using Service Director, then check if we are
            // configured to be the master Central Resolver. If this Central
            // Resolver is started normally without the master configuration,
            // it should wait for sometime to lookout for a possible master
            // Central Resolver running already before proceeding to process
            // client's requests. If it doesn't find any master Central
            // Resolver, it assumes that this is the only Central Resolver
            // running in this resolver network and processes client's requests.
            //
            myIsLookingOutForMasterCR = !IS_MASTER_CENTRAL_RESOLVER;

            // Get the set of our configured remote Central Resolvers.
            myConfiguredRemoteCRs = getRemoteCentralResolverClientIds();
        }

        TCPNetworkChannel rootNetworkChannel =
            new TCPNetworkChannel(myNetworkLayer,
                                  false,
                                  getDispatcher(),
                                  getReceivingChannelRegistry());

        myRootChannel = new SubscriberChannel(ROOT_NAMESPACE,
                                              rootNetworkChannel,
                                              getDispatcher(),
                                              getReceivingChannelRegistry(),
                                              getClientId());

        myClientReplyChannel = new TCPNetworkChannel(myNetworkLayer,
                                                     false,
                                                     getDispatcher(),
                                                     getReceivingChannelRegistry());
    }

    /**
     * Start method which initializes the handlers and starts
     * the client reply channels for sending.
     */
    @Override
    public void start()
    {
        super.start();

        myRootChannel.start(ChannelId.get(ROOT_NAMESPACE_ID));

        myClientReplyChannel.setId(ChannelId.get(ROOT_NAMESPACE_ID));

        myClientReplyChannel.startSending();

        registerHandlers();

        LOG.info("Started a CentralResolver listening on "
                 + getClientId().getAddr());

        if (CENTRAL_RESOLVER_SERVICE_NAME != null) {
            // Register the Central Resolver service name with Service Director
            // so that clients can discover this process.
            registerCentralResolverServiceName();
        }
        else {
            //
            // This means we are running on named hosts with configured
            // locations. In this case, we start publishing the Central
            // Resolver presence events in the startup. This will ensure
            // that only one Central Resolver is running at any point on time.
            //
            startPublishingCRPresence();
        }
    }

    /**
     * Stops this resolver and performs necessary cleanup tasks.
     */
    @Override
    public void stop()
    {
        // Unregister Central Resolver service name before other cleanup tasks.
        if (CENTRAL_RESOLVER_SERVICE_NAME != null) {
            try {
                Executive.unSubscribeService(CENTRAL_RESOLVER_SERVICE_NAME);
                LOG.info("Successfully unregistered service '"
                         + CENTRAL_RESOLVER_SERVICE_NAME + "'.");
            }
            catch (ServiceDirectorException e) {
                LOG.warning("Service unregistration attempt for service '"
                            + CENTRAL_RESOLVER_SERVICE_NAME + "' failed due to "
                            + "Service Director exception: " + e);
            }
        }

        // Do the remaining resolver related cleanup tasks now.
        super.stop();
    }

    /**
     * Register the Central Resolver service name with Service Director.
     */
    private void registerCentralResolverServiceName()
    {
        int numAttempts = 0;
        long sleepTimeMs = 0;

        while (numAttempts++ < MAX_SERVICE_REGISTRATION_ATTEMPTS) {
            try {
                if (IS_MASTER_CENTRAL_RESOLVER) {

                    // If this Central Resolver is configured to forcefully
                    // take over as master, we subscribe service with the
                    // special preempt option. This will cause Service Director
                    // to forcefully take away registration of any other
                    // Central Resolver that may be running and make our
                    // registration successful.
                    Executive.subscribeService(
                        CENTRAL_RESOLVER_SERVICE_NAME,
                        getClientId().getAddr().getPort(),
                        new ServiceOption(ServiceOptionType.PREEMPT));

                    LOG.info("Successfully registered service '"
                             + CENTRAL_RESOLVER_SERVICE_NAME + "' with preempt "
                             + "option after " + numAttempts + " attempt(s).");
                }
                else {
                    Executive.subscribeService(
                        CENTRAL_RESOLVER_SERVICE_NAME,
                        getClientId().getAddr().getPort());

                    LOG.info("Successfully registered service '"
                             + CENTRAL_RESOLVER_SERVICE_NAME + "' after "
                             + numAttempts + " attempt(s).");
                }

                break;
            }
            catch (ServiceDirectorException e) {
                LOG.warning("Service registration attempt failed due to Service "
                            + "Director exception: " + e);
            }

            sleepTimeMs += INITIAL_SVC_REGISTRATION_RETRY_INTERVAL_MS;

            if (sleepTimeMs > MAX_SVC_REGISTRATION_RETRY_INTERVAL_MS) {
                sleepTimeMs = MAX_SVC_REGISTRATION_RETRY_INTERVAL_MS;
            }

            LOG.info("Retrying registration for service '"
                     + CENTRAL_RESOLVER_SERVICE_NAME + "' after " + sleepTimeMs
                     + " ms (attempt: " + numAttempts + "/"
                     + MAX_SERVICE_REGISTRATION_ATTEMPTS + ")");

            ThreadUtil.sleep(sleepTimeMs);
        }

        if (numAttempts >= MAX_SERVICE_REGISTRATION_ATTEMPTS) {
            throw new RuntimeException(
                "Couldn't register service '" + CENTRAL_RESOLVER_SERVICE_NAME
                + "' with Service Director in "
                + MAX_SERVICE_REGISTRATION_ATTEMPTS + " attempts. Aborting...");
        }
    }

    /**
     * Register the message handlers with the worker.
     */
    private void registerHandlers()
    {
        // Set a pre-handler for all the messages.
        myWorker.setPreHandler(new CRPreprocessor());

        // Handlers for internally generated events.
        Worker.Handler<HeartbeatSession.TimeoutEvent> timeoutHandler =
            myWorker.getClassHandler(HeartbeatSession.TimeoutEvent.class);

        myWorker.addClassHandler(HeartbeatSession.TimeoutEvent.class,
                                 new TimeoutHandler(timeoutHandler));

        // Handlers for messages coming from clients.
        myWorker.addClassHandler(SwiftMessage.CRConnect.class,
                                 new CRConnectHandler());

        Worker.Handler<SwiftMessage.Disconnect> disconnectHandler =
            myWorker.getClassHandler(SwiftMessage.Disconnect.class);

        myWorker.addClassHandler(SwiftMessage.Disconnect.class,
                                 new ClientDisconnectHandler(disconnectHandler));

        // Handlers for messages coming from DomainResolvers.
        myWorker.addClassHandler(SwiftMessage.RegisterDomainResolver.class,
                                 new RegisterDomainResolverHandler());
        myWorker.addClassHandler(SwiftMessage.SnapshotLocationServerInfo.class,
                                 new SnapshotLocationServerInfoHandler());

        // Handlers for messages coming from other CentralResolvers.
        myWorker.addClassHandler(SwiftMessage.CRPresence.class,
                                 new CRPresenceHandler());
    }

    /**
     * Registers the given client and creates a heartbeat session for it if
     * the client is not registered already.
     *
     * @param clientId The ClientId of the client to be registered.
     */
    private void registerClient(ClientId clientId)
    {
        if (myClientIdToHbSessionMap.get(clientId) == null) {
            myClientReplyChannel.addRemotePeer(clientId);
            addClient(clientId);
        }
    }

    /**
     * Starts publishing the CRPresence messages periodically. Also schedules
     * a task to stop publishing the CRPresence messages after a while since
     * we do not need to publish that information forever.
     */
    private void startPublishingCRPresence()
    {
        // Return if there is no remote CentralResolver configured.
        if (myConfiguredRemoteCRs == null || myConfiguredRemoteCRs.isEmpty()) {

            // Also, we do not need to lookout for any master CentralResolver.
            myIsLookingOutForMasterCR = false;
            return;
        }

        LOG.info("Sending our presence messages to the remote"
                 + " CentralResolvers: " + myConfiguredRemoteCRs);

        // Add the remote CentralResolver addresses to the CentralResolver
        // communication channel so that we start connecting to them.
        for (ClientId clientId : myConfiguredRemoteCRs) {
            myCRConnectingChannel.addRemotePeer(clientId);
        }

        // Cancel if there is an existing task to send the presence
        // notifications.
        if (myPresencePublishingTask != null) {
            myPresencePublishingTask.cancel();
            myStopPublishingPresenceMessagesTask.cancel();
        }

        // Schedule a task to send the CRPresence messages periodically.
        // Note that we hold a reference to the TimerTask so that we can
        // later cancel it.
        myPresencePublishingTask =
            getDispatcher().scheduleRunnable(
        	() -> {
                    for (ClientId crId : myConfiguredRemoteCRs) {
                        send(crId,
                             new SwiftMessage.CRPresence(getClientId(),
                                                         IS_MASTER_CENTRAL_RESOLVER,
                                                         ProcessInfo.getUptime()));
                    }
                },
                CR_PRESENCE_PUBLISHING_INTERVAL_MS,
                true
            );

        // Schedule a task to stop connecting to the remote CentralResolvers
        // and to stop sending the CRPresence messages.
        myStopPublishingPresenceMessagesTask =
            getDispatcher().scheduleRunnable(
        	() -> {
                    LOG.info("Stopping to publish the presence messages.");

                    // Cancel the task which sends the CRPresence messages.
                    myPresencePublishingTask.cancel();

                    // Remove all the remote CRs from myCRConnectingChannel.
                    for (ClientId clientId : myConfiguredRemoteCRs) {
                        myCRConnectingChannel.removeRemotePeer(clientId);
                    }
                },
                MAX_CR_PRESENCE_PUBLISH_TIME_MS,
                false
            );

        //
        // If this CentralResolver is looking out for a master CR,
        // schedule a task to configure it to start processing client's
        // requests after the timeout.
        //
        if (myIsLookingOutForMasterCR) {

            getDispatcher().scheduleRunnable(
        	() -> {
                    LOG.info("CentralResolver starting to register the "
                             + " clients since it did not hear from any other"
                             + " CentralResolver.");
                    myIsLookingOutForMasterCR = false;
                },
                MAX_MASTER_CR_LOOKOUT_TIME_MS,
                false
            );
        }
    }

    /**
     * Overrides the send() method in Resolver. A resolver tries to send
     * messages to its client on its /rsv/<domain>/<id> output channel, but
     * the CentralResovler has no such channels. Instead, we use a dedicated
     * TCPNetworkChannel to send messages back to the desired client.
     */
    @Override
    protected void send(PublisherChannel channel,
                        SwiftMessage msg)
    {
        if (channel.getNamespace().startsWith(ROOT_CHANNEL_PREFIX)) {

            // Extract the client this message was intended for, by
            // parsing it out of the channel's namespace name.
            String destIdStr =
                channel.getNamespace().substring(ROOT_CHANNEL_PREFIX.length());

            try {
                ClientId destId = ClientId.fromString(destIdStr);
                send(destId, msg);
            }
            catch (InvalidClientIdException e) {
                LOG.warning("Unable to parse the ClientId from namespace "
                            + channel.getNamespace()
                            + ". Dropping the message " + msg);
            }
        }
        else {
            super.send(channel, msg); // Normal send.
        }
    }

    /**
     * Checks if there is already a DomainResolver running for the given
     * domain and notifies the duplicate DomainResolver to go down.
     *
     * @param resolver       the DomainResolver attempting to register a domain.
     * @param regexNamespace the regex namespace over which the existence of
     *                       a resolver is being checked.
     * @param forceTakeOver  Flag indicating if this DomainResolver is
     *                       configured to take over this domain even if
     *                       another resolver is running already.
     * @return true if the given DomainResolver is a duplicate one for the
     *         given domain, false otherwise.
     */
    protected boolean isDomainResolverDuplicate(
        ClientId resolver, String regexNamespace, boolean forceTakeOver)
    {
        // Check if there are any resolvers already running for this domain.
        Set<ClientId> existingResolvers =
            getClientDatabase().get(regexNamespace, REGEX_INPUT, TCP);

        if (existingResolvers != null && !existingResolvers.isEmpty()) {

            // This means we have detected a DomainResolver for this domain.
            for (ClientId existingResolver : existingResolvers) {

                if (resolver.equals(existingResolver)) {
                    continue;
                }

                // If the new DomainResolver is configured to force take over
                // this domain, notify the existing resolver to abort.
                if (forceTakeOver) {
                    LOG.info("Domain Resolver at " + resolver
                             + " is taking over the domain " + regexNamespace
                             + ". Notifying the duplicate resolver at "
                             + existingResolver + " to abort.");

                    send(existingResolver,
                         new SwiftMessage.DuplicateDR(resolver));
                }
                else if (myNetworkLayer.isConnected(existingResolver)) {

                    // If the new domain is not configured to take over
                    // the domain and if we are still connected to the
                    // old resolver, notify the new resolver to abort.
                    LOG.info("Detected a duplicate DomainResolver at "
                             + resolver + " for domain " + regexNamespace);

                    send(resolver,
                         new SwiftMessage.DuplicateDR(existingResolver));

                    return true;
                }
                else {
                    LOG.info("Detected a duplicate DomainResolver at "
                             + existingResolver + " for domain "
                             + regexNamespace);
                    send(existingResolver,
                         new SwiftMessage.DuplicateDR(resolver));
                }
            }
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

            // If the event is a heartbeat event on one of our clients'
            // heartbeat sessions, we need to process it.
            if (myClientIdToHbSessionMap.containsValue(hbEvent.getSession())) {
                myWorker.put(obj);

                return;
            }
        }
        else if (obj instanceof SwiftMessage) {
            SwiftMessage msgEvent = (SwiftMessage) obj;

            // We always process a CRPresence message.
            if (obj instanceof SwiftMessage.CRPresence) {
                myWorker.put(obj);

                return;
            }

            // If we are configured to wait till we receive a notification
            // from the master CentralResolver, do not process any messages.
            if (myIsLookingOutForMasterCR) {
                return;
            }

            // If the message is from one of our clients, we need to
            // process it.
            if (myRootChannel.equals(msgEvent.getChannel())) {
                myWorker.put(obj);

                return;
            }
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    protected void send(ClientId clientId, SwiftMessage msg)
    {
        myClientReplyChannel.send(clientId, msg);
    }

    /**
     * Returns the channel "/" that the CentralResolver uses to receive
     * messages from its clients. Currently, we use this only in unit tests.
     */
    protected SubscriberChannel getRootChannel()
    {
        return myRootChannel;
    }

    /**
     * Returns the map from domain name to the address of the corresponding
     * DomainResolver's snapshot location server. Currently we use this only
     * in unit tests.
     */
    protected Map<String, InetSocketAddress> getDomainToSnapshotServerAddressMap()
    {
        return mySnapshotLocationServerAddressMap;
    }

    /**
     * Main method which launches the CentralResolver.
     */
    public static void main(String [] args)
    {
        // Set the header to be used for the log file(s).
        LogFactory.setHead(ProcessInfo.stringVmInfo(args));

        TerminatingThreadGroup.runInTerminatingThreadGroup(
            () -> {
                final CentralResolver centralResolver =
                    new CentralResolver();
                centralResolver.start();

                // Add shutdown task to stop the CentralResolver gracefully.
                ShutdownTasks.addShutdownHook(
                    centralResolver::stop,
                    "ShutdownHook-CentralResolver"
                );
            }
        );
    }
}
