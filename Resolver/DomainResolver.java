
package johnwick771981.smart.swift;

import com.johnwick771981.pjrmi.Transport;

import johnwick771981.common.concurrent.ConcurrentMappedCounter;
import johnwick771981.common.jmx.DPlatformMBeanServer;
import johnwick771981.common.net.HostName;
import johnwick771981.common.net.PJRmi;
import johnwick771981.common.svcdirector.ServiceDirectorException;
import johnwick771981.common.svcdirector.Executive.ServiceOption;
import johnwick771981.common.svcdirector.Executive.ServiceOptionType;
import johnwick771981.common.util.ApplicationDeath;
import johnwick771981.common.util.ChainedHandler;
import johnwick771981.common.util.LogFactory;
import johnwick771981.common.util.ProcessInfo;
import johnwick771981.common.util.ShutdownTasks;
import johnwick771981.common.util.StatsCollector;
import johnwick771981.common.util.StatsCollectorScheduler;
import johnwick771981.common.util.StringUtil;
import johnwick771981.common.util.TerminatingThreadGroup;
import johnwick771981.common.util.Timestamp;
import johnwick771981.common.util.Worker;
import johnwick771981.sharp.annotation.remote.ReflectionException;
import johnwick771981.sharp.annotation.remote.service.RemoteSharpServerInitializer;
import johnwick771981.smart.registry.NamespaceRegistrationStatus;
import johnwick771981.smart.registry.RegisteredNamespace;
import johnwick771981.smart.registry.Registry;
import johnwick771981.smart.registry.RegistryDB;
import johnwick771981.smart.registry.RegistrySharpProperties;
import johnwick771981.smart.swift.NamedChannelDatabase.TransportType;
import johnwick771981.smart.swift.event.NamespaceRegistrationAction;

import java.io.IOException;
import java.net.BindException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

import javax.management.NotCompliantMBeanException;
import javax.management.StandardMBean;

import static johnwick771981.smart.swift.NamedChannelDatabase.TransportType.MULTICAST;

/**
 * DomainResolver services requests from a ResolverClient and keeps
 * track of namespace-ID mappings and lists of currently connected publishers
 * and subscribers.
 *
 * <p>Note that this class mainly handles durable requests from the clients
 * currently and relies on super class for all other non-durable request
 * processing. This is likely to get improved.
 *
 * @author kumard
 */
public class DomainResolver extends Resolver
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(DomainResolver.class);

    /**
     * Stats logger.
     */
    private static final Logger STATS_LOG = LogFactory.getLogger(
        DomainResolver.class.getName() + "." + LogFactory.FileKind.STATS,
        LogFactory.FileKind.STATS
    );

    private static final long STALE_REGISTRATION_TIMEOUT_MS = 20 * 1000;
    private static final long ACTIVE_REGISTRATION_TIMEOUT_MS = 20 * 1000;

    /**
     * The Registry.
     */
    private Registry myRegistry;

    /**
     * The name of the domain managed by this DomainResolver.
     */
    private final String myDomainName;

    /**
     * The remote SHARP server initializer.
     */
    private RemoteSharpServerInitializer myRemoteSharpServerInitializer;

    /**
     * The address of the snapshot location server.
     */
    private InetSocketAddress mySnapshotLocationServerAddress;

    /**
     * The set of ClientIds of durable publishers.
     */
    private final Set<ClientId> myDurablePublishers = new HashSet<>();

    /**
     * The Stats instance we use to log our registration related stats.
     */
    private Stats myStats;

    /**
     * Domain resolver specific pjrmi.
     */
    private final DomainResolverRmi myPjRmi;

    /**
     * A flag is used to indicate that the object is ready for use.
     */
    private final AtomicBoolean myIsCreated = new AtomicBoolean(false);

    /**
     * A flag is used for marking the object as unusable.
     */
    private final AtomicBoolean myIsDestroyed = new AtomicBoolean(false);

    /**
     * Implementation of {@link SwiftNamespaceStatusCallback} to handle
     * namespace or domain status changes.
     *
     * <p>We currently handle only domain status changes here. DomainResolver
     * receives domain status changes related to CentralResolver since it is
     * parent resolver here.
     *
     * <p>Note that we will likely handle the other namespace status changes
     * in this callback when the resolver-client communication is durable.
     */
    private class NamespaceStatusHandler implements SwiftNamespaceStatusCallback
    {
        /**
         * {@inheritDoc}
         */
        @Override
        public void domainUp(String domain)
        {
            //
            // Everytime we receive callback indicating that our connection
            // with CentralResolver is UP, we want to replay the snapshot
            // location server information to the CentralResolver so that
            // it can rebuild its state and notify the clients.
            //
            // Note: When we make the Resolver-Client communication durable,
            // we could probably include this information in the durable
            // publish registration request we send to the CentralResolver.
            // When we do that, ResolverClient will automatically replay the
            // required information to the CentralResolver and we would not
            // need to replay it here explicitly.
            //
            if (domain.equals(ResolverClient.ROOT_DOMAIN)) {
                sendToParentResolver(
                    new SwiftMessage.SnapshotLocationServerInfo(
                        myDomainName, mySnapshotLocationServerAddress
                    )
                );
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void domainDown(String domain)
        {}

        /**
         * {@inheritDoc}
         */
        @Override
        public void namespaceUp(String namespace, int messageNum)
        {}

        /**
         * {@inheritDoc}
         */
        @Override
        public void namespaceDown(String namespace, int messageNum)
        {}

        /**
         * {@inheritDoc}
         */
        @Override
        public void gapDetected(String namespace, int startMsgNum, int endMsgNum)
        {}

        /**
         * {@inheritDoc}
         */
        @Override
        public void gapRecovered(String namespace, int messageNum)
        {}

        /**
         * {@inheritDoc}
         */
        @Override
        public void unrecoverableGap(String namespace,
                                     int startMsgNum,
                                     int endMsgNum)
        {}

        /**
         * {@inheritDoc}
         */
        @Override
        public void messageNumUpdated(String namespace, int messageNum)
        {}
    }

    /**
     * The PJRmi instance.
     */
    private class DomainResolverRmi
        extends PJRmi
    {
        /**
         * CTOR.
         */
        public DomainResolverRmi()
            throws IOException,ServiceDirectorException
        {
            super("DomainResolver",
                  getPJRmiProvider(), true);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        protected Object getObjectInstance(CharSequence name)
        {
            if (StringUtil.equals(name, "Registry")) {
                return myRegistry;
            }
            else {
                return null;
            }
        }
    }

    /**
     * Get the transport provider for the PJRmi instance.
     */
    private static Transport.Provider getPJRmiProvider()
        throws IOException, ServiceDirectorException
    {
        final String serviceName = RegistrySharpProperties.getServiceName();

        if (serviceName != null) {
            ServiceOption[] options;
            if (SwiftProperties.isForceDomainTakeOver()) {
                options =
                    new ServiceOption[] {
                        new ServiceOption(ServiceOptionType.PREEMPT) };
            }
            else {
                options = new ServiceOption[0];
            }
            return new PJRmi.ServiceDirectorProvider(serviceName, 0, options);
        }
        else {
            throw new ApplicationDeath("No PJRmi transport configured");
        }
    }

    /**
     * Constructor.
     */
    public DomainResolver(String domain, boolean isRootResolver)
        throws IOException
    {
        super(domain, isRootResolver);
        myDomainName = domain;

        SwiftNamespaceStatusCallback namespaceStatusCallback = null;

        // If durable SWIFT services are not enabled, we don't need
        // to initialize the Registry.
        if (isDurableServicesEnabled()) {

            namespaceStatusCallback = new NamespaceStatusHandler();

            //
            // Currently we use SHARP for serving snapshot location lookup.
            // In the long run, we may change this to use SWIFT for synchronous
            // queries as well.
            //
            myRemoteSharpServerInitializer = new RemoteSharpServerInitializer();
            myRegistry = new Registry(
                RegistrySharpProperties.getNamespaceRegistrySharpId());

            final int sharpPortNum = startSharpRemoteEndPoint();

            mySnapshotLocationServerAddress = new InetSocketAddress(
                HostName.getCanonicalHostName(ProcessInfo.getLocalHost()),
                sharpPortNum
            );

            myStats = new Stats();
        }

        myPjRmi = createDomainResolverRmi();

        createParentResolverClient(namespaceStatusCallback);
    }

    /**
     * Starts the resolver services.
     *
     * @throws Raises the IllegalStateException if invoked more than once.
     */
    @Override
    public void start()
        throws IllegalStateException
    {
        if (!myIsCreated.compareAndSet(false, true)) {
            throw new IllegalStateException(
                "Resolver can be created only once.");
        }

        super.start();

        // If durable SWIFT services are not enabled, we don't
        // register any handlers here for now.
        if (isDurableServicesEnabled()) {
            initHandlers();

            StatsCollectorScheduler.getDefaultScheduler()
                .start(myStats,
                       SwiftProperties.getSwiftStatsCollectionPeriod());

            // Expire any registrations currently listed as stale if the
            // registered client doesn't come up within the appropriate
            // timeout period.
            Set<RegisteredNamespace> regNamespaces =
                myRegistry.allRegistrations();

            for (RegisteredNamespace ns : regNamespaces) {

                if (ns.getRegStatus() == NamespaceRegistrationStatus.STALE) {
                    scheduleStaleRegistrationExpiration(
                        ns.getNamespace(),
                        ClientId.getClientId(ns.getProcessId(), ns.getAppName()));
                }
            }

            //
            // If there were any active registrations when the DomainResolver
            // went down last time, we should check if they are still ACTIVE or
            // we can expire them. If the client holding the ACTIVE
            // registrations is still up, it will anyways connect back and
            // send heartbeats which we will use to keep registrations
            // ACTIVE.
            //
            for (RegisteredNamespace ns : regNamespaces) {

                if (ns.getRegStatus() == NamespaceRegistrationStatus.ACTIVE) {
                    final ClientId clientId =
                        ClientId.getClientId(ns.getProcessId(),
                                             ns.getAppName());

                    // Mark this as a durable publisher since we have some
                    // registrations from this client. We will anyways remove
                    // it if all its registrations expire after the timeout.
                    // Don't schedule this more than once for a client.
                    if (myDurablePublishers.add(clientId)) {
                        scheduleActiveRegistrationExpiration(clientId);
                    }
                }
            }

            registerMBean();
        }
        if (myPjRmi != null) {
            myPjRmi.start();
        }
    }

    /**
     * Stops this DomainResolver.
     *
     * @throws Raises the IllegalStateException if invoked more than once.
     */
    @Override
    public void stop()
        throws IllegalStateException
    {
        if (!myIsDestroyed.compareAndSet(false, true)) {
            throw new IllegalStateException(
                "Resolver can be destroyed only once.");
        }

        super.stop();

        if (myRegistry != null) {
            myRegistry.close();
            stopSharpRemoteEndPoint();
        }
        if (myPjRmi != null) {
            try {
                myPjRmi.close();
            }
            catch (IOException e) {
                LOG.log(
                        Level.WARNING,
                        "Error occurred when releasing the PjRmi resources.",
                        e);
            }
        }
    }

    /**
     * Creates the pjrmi for domain resolver if pjrmi service name is
     * specified.
     */
    private DomainResolverRmi createDomainResolverRmi() throws IOException
    {
        if (RegistrySharpProperties.getServiceName() != null) {
            try
            {
                return new DomainResolverRmi();
            }
            catch (ServiceDirectorException e) {
                throw new IOException(e);
            }
        }
        return null;
    }

    /**
     * Returns true if this DomainResolver is configured to provide durable
     * registration related services and snapshot lookup services, false
     * otherwise.
     */
    private boolean isDurableServicesEnabled()
    {
        return SwiftProperties.isRunResolverInDurableMode();
    }

    /**
     * Registers the required MBeans with the MBeanServer.
     */
    private void registerMBean()
    {
        try {
            DPlatformMBeanServer.registerMBean(new RegistrationsDMBeanImpl());
        }
        catch (NotCompliantMBeanException e) {
            throw new RuntimeException("MBean is not JMX compliant.", e);
        }
    }

    /**
     * Starts the remote endpoint for the SHARP.
     *
     * @return the port number of the SHARP system.
     */
    private int startSharpRemoteEndPoint()
    {
        // SHARP remoting may be disabled.
        if (myRemoteSharpServerInitializer == null) {
            return 0;
        }

        int sharpPortNum;
        try {
            myRemoteSharpServerInitializer.registerRemoteInterface(
                RegistryDB.class);

            sharpPortNum = myRemoteSharpServerInitializer.start(
                RegistrySharpProperties.getRegistrySharpPortNo());

            return sharpPortNum;
        }
        catch (IOException e) {

            if (e instanceof BindException) {
                LOG.info("Couldn't bind to default port " +
                         RegistrySharpProperties.getRegistrySharpPortNo() +
                         " with reason "  + e + "; Trying range " +
                         RegistrySharpProperties.getRegistrySharpPortLow() +
                         "-" +
                         RegistrySharpProperties.getRegistrySharpPortHigh());

                try {
                    sharpPortNum = myRemoteSharpServerInitializer.start(
                        RegistrySharpProperties.getRegistrySharpPortLow(),
                        RegistrySharpProperties.getRegistrySharpPortHigh());

                    return sharpPortNum;
                }
                catch (IOException e1) {
                    throw new RuntimeException(e1);
                }
            }
            else {
                throw new RuntimeException(e);
            }
        }
        catch (ReflectionException e) {
            throw new RuntimeException(e);
        }
        catch (ClassNotFoundException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Stops the remote endpoint for SHARP.
     */
    private void stopSharpRemoteEndPoint()
    {
        // SHARP remoting may be disabled.
        if (myRemoteSharpServerInitializer == null) {
            return;
        }

        try {
            myRemoteSharpServerInitializer.stop();
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Hooks up the required event handlers to our worker.
     */
    private void initHandlers()
    {
        // Handlers for internally generated events.
        myWorker.addClassHandler(HeartbeatSession.TimeoutEvent.class,
                                 new TimeoutHandler());

        // Handlers for messages coming from clients.
        myWorker.addClassHandler(SwiftMessage.DurablePublishRequest.class,
                                 new DurablePublishRequestHandler());
        myWorker.addClassHandler(SwiftMessage.DurableUnpublishRequest.class,
                                 new DurableUnpublishRequestHandler());

        Worker.Handler<SwiftMessage.Disconnect> discHandler =
            myWorker.getClassHandler(SwiftMessage.Disconnect.class);
        myWorker.addClassHandler(SwiftMessage.Disconnect.class,
                                 new ClientDisconnectHandler(discHandler));

        Worker.Handler<SwiftMessage.ClientHeartbeat> heartbeatHandler =
            myWorker.getClassHandler(SwiftMessage.ClientHeartbeat.class);
        myWorker.addClassHandler(SwiftMessage.ClientHeartbeat.class,
                                 new ClientHeartbeatHandler(heartbeatHandler));

        // Handlers for messages coming from CentralResolver.
        Worker.Handler<SwiftMessage.NotifyUnpublish> notifyUnpubHandler =
            myWorker.getClassHandler(SwiftMessage.NotifyUnpublish.class);

        myWorker.addClassHandler(SwiftMessage.NotifyUnpublish.class,
                                 new NotifyUnpublishHandler(notifyUnpubHandler));
    }

    /** ***************************************************** */

    /**
     * Handler for incoming heartbeats.
     */
    private class ClientHeartbeatHandler
        extends ChainedHandler<SwiftMessage.ClientHeartbeat>
    {
        public ClientHeartbeatHandler(Worker.Handler<SwiftMessage.ClientHeartbeat> h)
        {
            super(h);
        }

        @Override
        public void pleaseHandle(SwiftMessage.ClientHeartbeat msg)
        {
            ClientId client = msg.getClientId();

            // Check if this client is registered as a durable publisher.
            if (myDurablePublishers.contains(client) && !isHeartbeatUp(client)) {
                handleHeartbeatStatusChange(client, true);
            }
        }
    }

    /**
     * Handler for NotifyUnpublish messages from the CentralResolver.
     *
     * <p>We handle this message here so that we can release registrations
     * associated with the publisher which is disconnecting from resolvers.
     */
    private class NotifyUnpublishHandler
        extends ChainedHandler<SwiftMessage.NotifyUnpublish>
    {
        public NotifyUnpublishHandler(Worker.Handler<SwiftMessage.NotifyUnpublish> h)
        {
            super(h);
        }

        @Override
        public void pleaseHandle(SwiftMessage.NotifyUnpublish msg)
        {
            //
            // Note that we should only process NotifyUnpublish messages
            // received from parent resolver. Currently, its possible that
            // DomainResolver receives its own NotifyUnpublish messages since
            // it publishes and subscribes to same /rsv/<domain>/ClientId
            // namespace. This should not happen after resolver and clients
            // are made to publish on different namespaces.
            //
            if (!msg.getChannel().equals(
                    getParentResolverClient().getResolverSubscriberChannel()))
            {
                return;
            }

            final ClientId clientId = msg.getClientId();

            if (myDurablePublishers.contains(clientId)
                && !getClientId().equals(clientId))
            {
                LOG.info("Received NotifyUnpublish from parent resolver"
                         + " over the namespace "
                         + msg.getChannel().getNamespace()
                         + " about the client: " + clientId);

                // Release all the durable registrations held by this client.
                releaseAllRegistrations(clientId);
            }
        }
    }

    /**
     * Handler for Disconnect message from clients.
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
            final ClientId clientId = msg.getClientId();

            // Remove the client from our durable publishers and release
            // all its registrations.
            if (myDurablePublishers.remove(clientId)) {
                releaseAllRegistrations(clientId);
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

            ClientId clientId = event.getSession().getClientId();

            LOG.info("Connection with the client " + clientId
                     + " has timed out.");

            if (myDurablePublishers.contains(clientId)) {
                handleHeartbeatStatusChange(clientId, false);
            }
            else {
                // Remove the client from our state since there are no durable
                // registrations from this client and heartbeats have timed out.
                removeClient(clientId, true);
            }
        }
    }

    /**
     * Handle a namespace status change.
     */
    protected void handleHeartbeatStatusChange(ClientId clientId,
                                               boolean statusUp)
    {
        // If the heartbeats are changed to UP, mark all STALE and EXPIRED
        // registrations ACTIVE.  If they are going down, mark all ACTIVE
        // registrations STALE.
        NamespaceRegistrationStatus newRegStatus;
        EnumSet<NamespaceRegistrationStatus> fromRegStatus =
            EnumSet.noneOf(NamespaceRegistrationStatus.class);

        if (statusUp) {
            newRegStatus = NamespaceRegistrationStatus.ACTIVE;
            fromRegStatus.add(NamespaceRegistrationStatus.STALE);
            fromRegStatus.add(NamespaceRegistrationStatus.INACTIVE);
        }
        else {
            newRegStatus = NamespaceRegistrationStatus.STALE;
            fromRegStatus.add(NamespaceRegistrationStatus.ACTIVE);
        }

        // Perform the update.
        Set<RegisteredNamespace> updated =
            updateRegStatusForProcess(clientId, fromRegStatus, newRegStatus);

        LOG.info("Updated " + updated.size() + " registrations for " +
                 clientId + " to " + newRegStatus);

        // Publish the update. We only need to send one event for
        // the entire set since the client knows that this message
        // applies to all of the process's registrations.
        SwiftMessage.PublisherRegistrationStatus status =
            new SwiftMessage.PublisherRegistrationStatus(clientId,
                                                         newRegStatus);

        send(clientId, status);
        mySwiftMessagesSentStats.incrementPublisherRegistrationMsgCount();

        // If we marked these registrations STALE, schedule a callback
        // to expire them if the client doesn't re-register or come
        // back up within the appropriate period.
        if (newRegStatus == NamespaceRegistrationStatus.STALE) {
            scheduleStaleRegistrationExpiration(clientId);
        }
    }

    /**
     * Handler for DurablePublish request from a client.
     */
    private class DurablePublishRequestHandler
        implements Worker.Handler<SwiftMessage.DurablePublishRequest>
    {
        @Override
        public void handle(SwiftMessage.DurablePublishRequest request)
        {
            mySwiftMessagesReceivedStats.incrementDurablePublishReqMsgCount();

            // Make sure the client has a heartbeat session
            // registered with this resolver.
            if (!ensureRegistered(request.getChannel(), request.getClientId())) {
                return;
            }

            // Count the number of publish requests we have received.
            myStats.receiveRequest(request.getAction());

            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Request for namespace registration info: " + request);
            }

            final String namespace        = request.getNamespace();
            final ClientId publisherId    = request.getClientId();
            final TransportType transport = request.getTransport();
            final InetAddress mcastAddr   = request.getMulticastAddress();

            //
            // If we are adding this client as a durable publisher for the
            // first time, we indicate heartbeat status UP for this durable
            // publisher. We need this here because we would not have handled
            // heartbeats status change for this client earlier since it was
            // not a durable publisher.
            //
            if (myDurablePublishers.add(publisherId) && isHeartbeatUp(publisherId)) {
                handleHeartbeatStatusChange(publisherId, true);
            }

            if (transport == MULTICAST) {

                // Check if the client is allowed to be multicast publisher
                // on the given namespace.
                if (!checkMulticastPublisher(publisherId, namespace, mcastAddr)) {
                    return;
                }
            }

            // Depending on what type of action was requested, we may
            // want to perform some action before sending back the
            // registration information.
            boolean wasRegistered = false;

            if (request.getAction() != null) {
                switch (request.getAction()) {
                case UPDATE:
                    wasRegistered = update(namespace, request);
                    break;

                case IF_OPEN:
                    wasRegistered = registerIfOpen(namespace, request);
                    break;

                case FORCE:
                    wasRegistered = forceNewSession(namespace, request);
                    break;
                }
            }

            // Publish the registration information for this namespace.
            RegisteredNamespace registration = myRegistry.lookup(namespace);

            // We should do further publish processing only in the
            // registration was successful.
            if (wasRegistered) {
                handlePublishRequest(request.getChannel(),
                                     publisherId,
                                     namespace,
                                     transport,
                                     mcastAddr);
            }
            // We should not call process publish since we shouldn't
            // notify. but we do send the publishRegistration
            // client will handle process id mismatch
            publishRegistration(namespace,
                                registration,
                                publisherId);
        }
    }

    /**
     * Handler for DurableUnpublish request from a client.
     */
    private class DurableUnpublishRequestHandler
        implements Worker.Handler<SwiftMessage.DurableUnpublishRequest>
    {
        @Override
        public void handle(SwiftMessage.DurableUnpublishRequest request)
        {
            mySwiftMessagesReceivedStats.incrementDurableUnpublishReqMsgCount();

            // Make sure the client has a heartbeat session
            // registered with this resolver.
            if (!ensureRegistered(request.getChannel(), request.getClientId())) {
                return;
            }

            // Count the number of unpublish requests we have received.
            myStats.receiveRequest(NamespaceRegistrationAction.DEACTIVATE);

            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Request for namespace registration info: " + request);
            }

            final String namespace = request.getNamespace();
            final ClientId publisherId = request.getClientId();
            final TransportType transport = request.getTransport();

            boolean wasDeactivated = deactivate(namespace, request);

            if (namespace == null || namespace.isEmpty()) {
                return;
            }

            // Publish the registration information for this namespace.
            RegisteredNamespace registration = myRegistry.lookup(namespace);

            // We should do further publish processing only in the
            // registration was successful.
            if (wasDeactivated) {
                handleUnpublishRequest(request.getChannel(),
                                       publisherId,
                                       namespace,
                                       transport);
            }

            publishRegistration(namespace, registration, publisherId);
        }
    }

    /* *******************  Expiration Scheduling  ********************* */

    /**
     * Schedule a callback to expire any STALE registrations held by
     * the given process after waiting the appropriate period.
     */
    private void scheduleStaleRegistrationExpiration(final ClientId client)
    {
        long timeoutMs = getStaleRegistrationTimeoutMs();

        if (LOG.isLoggable(Level.FINER)) {
            LOG.log(Level.FINER,
                    "Scheduling expiry of STALE registrations for "
                    + client + " in " + timeoutMs + "ms.");
        }

        // Schedule so that this is run on ED thread.
        getDispatcher().scheduleRunnable(
            () -> expireStaleRegistrations(client),
            timeoutMs,
            false /* not repeating */
        );
    }

    /**
     * Handle a callback indicating we should expire any STALE
     * registrations for the given process (mark them INACTIVE).
     */
    private void expireStaleRegistrations(ClientId client)
    {
        // Update all STALE registrations to INACTIVE.
        EnumSet<NamespaceRegistrationStatus> fromStatus =
            EnumSet.of(NamespaceRegistrationStatus.STALE);

        Set<RegisteredNamespace> updated =
            updateRegStatusForProcess(client,
                                      fromStatus,
                                      NamespaceRegistrationStatus.INACTIVE);

        LOG.info("Expired " + updated.size() + " STALE registrations for " +
                 client);

        if (!isHeartbeatUp(client)) {

            // Remove this client from our state since the heartbeats from
            // this client have timed out.
            myDurablePublishers.remove(client);
            removeClient(client, true);
        }

        // When STALE registrations expire, we don't actually need
        // to update the namespace because no one really cares about
        // this -- they will have seen the STALE messages already.
    }

    /**
     * Schedule a callback to expire an ACTIVE registration (mark it
     * STALE) if it is still registered to the given process and that
     * process's heartbeat namespace is still not UP after waiting
     * the appropriate period.
     */
    private void scheduleActiveRegistrationExpiration(final String namespace,
                                                      final ClientId client)
    {
        long timeoutMs = getActiveRegistrationTimeoutMs();

        if (LOG.isLoggable(Level.FINER)) {
            LOG.log(Level.FINER,
                    "Scheduling expiry of ACTIVE registration for "
                    + namespace + " registered to " + client + " in "
                    + timeoutMs + "ms.");
        }

        getDispatcher().scheduleRunnable(
            () -> expireActiveRegistration(namespace, client),
            timeoutMs,
            false /* not repeating */
        );
    }

    /**
     * Schedule a callback to expire ACTIVE registrations (mark them
     * STALE) if they are still registered to the given process and that
     * process's heartbeat namespace is still not UP after waiting for
     * the appropriate period.
     */
    private void scheduleActiveRegistrationExpiration(final ClientId client)
    {
        long timeoutMs = getActiveRegistrationTimeoutMs();

        if (LOG.isLoggable(Level.FINER)) {
            LOG.log(Level.FINER,
                    "Scheduling expiry of ACTIVE registration for the process"
                    + " with ClientId " + client
                    + " in " + timeoutMs + "ms.");
        }

        getDispatcher().scheduleRunnable(
            () -> expireActiveRegistration(client),
            timeoutMs,
            false /* not repeating */
        );
    }

    /**
     * Schedule a callback to expire a STALE registration (mark it
     * INACTIVE) if it is still registered to the given process and
     * still marked STALE after waiting the appropriate period.
     */
    private void scheduleStaleRegistrationExpiration(final String namespace,
                                                     final ClientId client)
    {
        // We use the same period as our other stale registration
        // timeout since this is effectively the same operation,
        // but on a single namespace instead of a set of them.
        long timeoutMs = getStaleRegistrationTimeoutMs();

        if (LOG.isLoggable(Level.FINER)) {
            LOG.log(Level.FINER, "Scheduling expiry of STALE registration for " +
                    namespace + " registered to " +
                    client + " in " +
                    timeoutMs + "ms.");
        }

        getDispatcher().scheduleRunnable(
            () -> expireStaleRegistration(namespace, client),
            timeoutMs,
            false /* not repeating */
        );
    }

    /**
     * Handle a callback indicating we should expire an ACTIVE
     * registration (mark it STALE) for the given namespace if it is
     * still held by the given process and that process's heartbeat
     * namespace is still DOWN.
     */
    private void expireActiveRegistration(String namespace,
                                          ClientId client)
    {
        // If the process is no longer DOWN, we don't need to do anything.
        if (isHeartbeatUp(client)) {
            LOG.info("The client " + client + " is no longer DOWN"
                     + "; will not expire " + namespace);
            return;
        }

        // Get the current registration info.
        RegisteredNamespace oldReg = myRegistry.lookup(namespace);

        // If we don't have a registration for this namespace, do nothing.
        if (oldReg == null) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "No registration for " + namespace +
                        "; nothing to expire.");
            }
            return;
        }

        // If the registration now belongs to a different process,
        // then we don't need to do anything.
        if (oldReg.getProcessId() != client.get()) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Namespace " + namespace + " is no longer" +
                        " registered to " + client +
                        "; nothing to expire.");
            }
            return;
        }

        LOG.info("Expiring ACTIVE registration for DOWN process: " + oldReg);
        RegisteredNamespace newReg =
            updateRegStatus(oldReg, NamespaceRegistrationStatus.STALE);

        // Now publish any updated registration information.
        publishRegistration(namespace, newReg, client);

        // Finally, schedule a callback to expire this registration
        // (mark it EXPIRED) if the process doesn't renew it.
        scheduleStaleRegistrationExpiration(namespace, client);
    }

    /**
     * Handle a callback indicating we should expire all ACTIVE registrations
     * (mark them STALE) for the given process if the process is still DOWN.
     */
    private void expireActiveRegistration(ClientId clientId)
    {
        assert clientId != null;

        // If the process is no longer DOWN, we don't need to do anything.
        if (isHeartbeatUp(clientId)) {
            LOG.info("The client " + clientId + " is no longer DOWN"
                     + "; will not expire registrations of this client.");
            return;
        }

        EnumSet<NamespaceRegistrationStatus> fromStatus =
            EnumSet.of(NamespaceRegistrationStatus.ACTIVE);

        Set<RegisteredNamespace> updated =
            updateRegStatusForProcess(clientId,
                                      fromStatus,
                                      NamespaceRegistrationStatus.STALE);

        LOG.info("Expiring " + updated.size()
                 + " ACTIVE registrations for process with "
                 + " clientId " + clientId);

        // Publish all our updated registration changes to the client.
        for (RegisteredNamespace reg : updated) {
            publishRegistration(reg.getNamespace(), reg, clientId);
        }

        // Finally, schedule a callback to expire the registrations
        // from this process.
        scheduleStaleRegistrationExpiration(clientId);
    }

    /**
     * Releases all the ACTIVE, STALE and INACTIVE registrations held by the
     * given client.
     *
     * @param clientId The client whose registrations have to be released.
     */
    private void releaseAllRegistrations(ClientId clientId)
    {
        LOG.info("Releasing all registrations for the client: " + clientId);

        EnumSet<NamespaceRegistrationStatus> fromStatus =
            EnumSet.of(NamespaceRegistrationStatus.ACTIVE,
                       NamespaceRegistrationStatus.STALE,
                       NamespaceRegistrationStatus.INACTIVE);

        Set<RegisteredNamespace> updated =
            updateRegStatusForProcess(clientId,
                                      fromStatus,
                                      NamespaceRegistrationStatus.RELEASED);

        for (RegisteredNamespace reg : updated) {
            publishRegistration(reg.getNamespace(), reg, clientId);
        }
    }

    /**
     * Handle a callback indicating we should expire (mark it INACTIVE)
     * the registration for the given namespace if it still STALE and
     * still owned by the given process.
     */
    private void expireStaleRegistration(String namespace,
                                         ClientId client)
    {
        // Get the current registration info.
        RegisteredNamespace oldReg = myRegistry.lookup(namespace);

        // If we don't have a registration for this namespace, do nothing.
        if (oldReg == null) {
            LOG.info("No registration for " + namespace +
                     "; nothing to expire.");
            return;
        }

        // If the registration now belongs to a different process,
        // then we don't need to do anything.
        if (oldReg.getProcessId() != client.get()) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Namespace " + namespace + " is no longer" +
                        " registered to " + client +
                        "; nothing to expire.");
            }
            return;
        }

        // If the registration is no longer STALE, we don't need to do anything.
        if (oldReg.getRegStatus() != NamespaceRegistrationStatus.STALE) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Registration for " + namespace + " is no longer" +
                        " marked STALE: " + oldReg + "; nothing to expire.");
            }
            return;
        }

        LOG.info("Expiring STALE registration: " + oldReg);
        RegisteredNamespace newReg =
            updateRegStatus(oldReg, NamespaceRegistrationStatus.INACTIVE);

        // Now publish any updated registration information.
        publishRegistration(namespace, newReg, client);
    }

    /* ********************* Registration Actions ********************* */

    /**
     * Publish the given registration information for the given namespace.
     * If the registration is null, the namespace registration is OPEN.
     */
    private void publishRegistration(String namespace,
                                     RegisteredNamespace registration,
                                     ClientId client)
    {
        // If no namespace is provided, then we do not publish anything.
        if (namespace == null || namespace.length() == 0) {
            return;
        }

        ChannelId channelid = assignNamespaceId(namespace);
        SwiftMessage.DurablePublishResponse response = null;

        // If we don't have a registration, then the registration is OPEN.
        if (registration == null) {
            response = new SwiftMessage.DurablePublishResponse(
                namespace,
                channelid,
                NamespaceRegistrationStatus.OPEN,
                SessionKey.NULL,
                ClientId.getClientId(0, null) // no process
            );
        }
        else {
            response = new SwiftMessage.DurablePublishResponse(
                namespace,
                channelid,
                NamespaceRegistrationStatus.valueOf(registration.getStatus()),
                registration.getSessionKey(),
                ClientId.getClientId(registration.getProcessId(),
                                     registration.getAppName())
            );
        }

        // Publish the registration status.
        if (LOG.isLoggable(Level.FINE)) {
            LOG.log(Level.FINE, "Sending: " + response + " to " + client);
        }

        send(client, response);
        mySwiftMessagesSentStats.incrementDurablePublishRespMsgCount();
    }

    /**
     * Update the registration for the given namespace based
     * on the given request.
     *
     * <p>We only update the registration if the registered
     * session key matches the session key in the request, and
     * either the registered process id matches the process id
     * in the request or the registration is listed as INACTIVE/RELEASED.
     *
     * @param  namespace  The namespace to update.
     * @param  request    The request to update from.
     */
    private boolean update(String namespace,
                           SwiftMessage.DurablePublishRequest request)
    {
        // If the namespace is not specified, do nothing.
        if (namespace == null || namespace.isEmpty()) {
            LOG.info("Invalid namespace " + namespace +
                     "; ignoring UPDATE: " + request);

            return false;
        }

        RegisteredNamespace oldReg = myRegistry.lookup(namespace);

        // If we don't have a registration for this namespace, do nothing.
        if (oldReg == null) {
            LOG.info("No registration for " + namespace +
                     "; ignoring UPDATE: " + request);

            return false;
        }

        // Check the session key.
        if (oldReg.getSessionKey() != request.getSessionKey()) {
            LOG.info("Session keys do not match; ignoring UPDATE" +
                     ": " + oldReg + ", " + request);

            return false;
        }

        // Check the process id/status.  A process is always allowed to
        // update its own registration.  A new process can only update
        // a registration if the registration is not ACTIVE or STALE.
        if (oldReg.getProcessId() != request.getClientId().get() &&
            (oldReg.getRegStatus() == NamespaceRegistrationStatus.ACTIVE ||
             oldReg.getRegStatus() == NamespaceRegistrationStatus.STALE))
        {
            LOG.info("Process Id/Status do not match; ignoring UPDATE" +
                     ": " + oldReg + ", " + request);

            return false;
        }

        // Update the registration -- it should now be ACTIVE.
        RegisteredNamespace newReg = new RegisteredNamespace(
            namespace,
            NamespaceRegistrationStatus.ACTIVE,
            request.getAppName(),
            request.getClientId().get(),
            oldReg.getClientRequestKey(),
            oldReg.getSessionKey(),
            Timestamp.getInstance(),  // now
            request.getSnapshotLocation()
        );

        updateRegistration(newReg, request.getClientId());
        return true;
    }

    /**
     * Register the given namespace if no registration presently exists.
     *
     * @param  namespace  The namespace to update.
     * @param  request    The request to register from.
     */
    private boolean registerIfOpen(String namespace,
                                   SwiftMessage.DurablePublishRequest request)
    {
        // If the namespace is not specified, do nothing.
        if (namespace == null || namespace.isEmpty()) {
            LOG.info("Invalid namespace " + namespace +
                     "; ignoring IF_OPEN: " + request);

            return false;
        }

        RegisteredNamespace reg = myRegistry.lookup(namespace);

        // If we have a registration for this namespace already, do nothing.
        if (reg != null) {

            // If we have an INACTIVE/RELEASED registration, and the
            // client key for the registration is the same as the
            // client key included in the request, then the client
            // that originally registered must have died before recieving
            // our response.  In this case, we should re-register the
            // namespace to this client.
            long regClientKey = reg.getClientRequestKey();
            NamespaceRegistrationStatus regStatus = reg.getRegStatus();
            if ((regClientKey == request.getClientRequestKey()) &&
                (regStatus == NamespaceRegistrationStatus.INACTIVE ||
                 regStatus == NamespaceRegistrationStatus.RELEASED))
            {
                // Update the registration -- it should now be ACTIVE.
                RegisteredNamespace newReg = new RegisteredNamespace(
                    namespace,
                    NamespaceRegistrationStatus.ACTIVE,
                    request.getAppName(),
                    request.getClientId().get(),
                    reg.getClientRequestKey(),
                    reg.getSessionKey(),
                    Timestamp.getInstance(),  // now
                    request.getSnapshotLocation()
                );

                if (LOG.isLoggable(Level.FINER)) {
                    LOG.log(Level.FINER, "Updating the registration for "
                            + namespace + " with " + newReg);
                }

                updateRegistration(newReg, request.getClientId());
                return true;
            }

            LOG.info("Existing registration for " + namespace +
                     ": " + reg + "; ignoring IF_OPEN: " + request);
            return false;
        }

        // Add the new registration.
        reg = new RegisteredNamespace(
            namespace,
            NamespaceRegistrationStatus.ACTIVE,
            request.getAppName(),
            request.getClientId().get(),
            request.getClientRequestKey(),
            1,                       // first session key
            Timestamp.getInstance(),  // now
            request.getSnapshotLocation()
        );

        addRegistration(reg);
        return true;
    }

    /**
     * Force a new session onto any existing registration (or simply
     * register if the namespace is still open).
     *
     * @param  namespace  The namespace to update.
     * @param  request    The request to update from.
     */
    private boolean forceNewSession(
        String namespace,
        SwiftMessage.DurablePublishRequest request)
    {
        // If the namespace is not specified, do nothing.
        if (namespace == null || namespace.isEmpty()) {
            LOG.info("Invalid namespace " + namespace +
                     "; ignoring FORCE: " + request);

            return false;
        }

        RegisteredNamespace oldReg = myRegistry.lookup(namespace);

        // If the old registration is already owned by the same process,
        // and hasn't been RELEASED, then we don't need to update it.
        if (oldReg != null &&
            oldReg.getProcessId() == request.getClientId().get() &&
            oldReg.getRegStatus() != NamespaceRegistrationStatus.RELEASED)
        {
            LOG.info(namespace + " is already registered to " +
                     request.getClientId() + ": " + oldReg +
                     "; ignoring FORCE: " + request);

            return false;
        }

        // We don't allow a new process to force a new session if the old
        // one is still active, since the old process has seniority.  We
        // don't want applications that automatically force a new session
        // when the startup to step on legitimate older instances, so we
        // wait until we haven't heard from that older instance in a while
        // or the client explicitly releases the registration.
        // NOTE: since we're changing sessions, we don't bother giving the
        // older process warning (ie. holding on to the registration while
        // it is STALE), so we only apply this rule to ACTIVE registrations.
        if (oldReg != null &&
            oldReg.getProcessId() != request.getClientId().get() &&
            oldReg.getRegStatus() == NamespaceRegistrationStatus.ACTIVE)
        {
            LOG.info("Will not force new session over ACTIVE session" +
                     ": " + oldReg + ", " + request);
            return false;
        }

        // The new registration needs to increment the session key.
        int sessionKey = 1;
        if (oldReg != null) {
            // If the old registration belonged to this process, we're
            // updating simply because we want to activate the session,
            // so we don't want to increment the session key.  However,
            // if the process released the old session and is forcing
            // a new one again, then we do want to increment because
            // the publisher may have dropped all the old session data.
            if (oldReg.getProcessId() == request.getClientId().get() &&
                oldReg.getRegStatus() != NamespaceRegistrationStatus.RELEASED)
            {
                sessionKey = oldReg.getSessionKey();
            }
            else {
                sessionKey = oldReg.getSessionKey();

                //
                // By default, we increment the session key by 1. However,
                // under some special production issues, we might want to
                // increment the session key for a namespace by a higher
                // offset value. Please note that this should only be done
                // by SWIFT experts. See Prop#52696 for more details.
                //
                int offset = SwiftProperties.getSessionKeyIncrementOffset();

                for (int i = 0; i < offset; i++) {
                    sessionKey = SessionKey.next(sessionKey);
                }
            }
        }

        RegisteredNamespace newReg = new RegisteredNamespace(
            namespace,
            NamespaceRegistrationStatus.ACTIVE,
            request.getAppName(),
            request.getClientId().get(),
            request.getClientRequestKey(),
            sessionKey,
            Timestamp.getInstance(),  // now
            request.getSnapshotLocation()
        );

        updateRegistration(newReg, request.getClientId());
        return true;
    }

    /**
     * Deactivate the registration for the given namespace, if
     * the registered process id matches the one in the request.
     *
     * @param  namespace  The namespace to update.
     * @param  request    The request to update from.
     */
    private boolean deactivate(
        String namespace,
        SwiftMessage.DurableUnpublishRequest request)
    {
        // If the namespace is null, then we deactivate all the
        // registrations associated with the given ProcessId.
        if (namespace == null || namespace.isEmpty()) {

            // Release all the registrations held by this client.
            releaseAllRegistrations(request.getClientId());

            myDurablePublishers.remove(request.getClientId());

            // Note that we do not call removeClient here since there
            // could be non-durable namespaces that we want to serve.
            return true;
        }

        RegisteredNamespace oldReg = myRegistry.lookup(namespace);

        // If we don't have a registration for this namespace, do nothing.
        if (oldReg == null) {
            LOG.info("No registration for " + namespace +
                     "; ignoring DEACTIVATE: " + request);

            return false;
        }

        // Check the ClientId.
        if (oldReg.getProcessId() != request.getClientId().get()) {
            LOG.info("ClientId does not match; ignoring DEACTIVATE" +
                     ": " + oldReg + ", " + request);

            return false;
        }

        // Update the registration -- it should now be RELEASED.
        RegisteredNamespace newReg = new RegisteredNamespace(
            namespace,
            NamespaceRegistrationStatus.RELEASED,
            request.getAppName(),
            request.getClientId().get(),
            oldReg.getClientRequestKey(),
            oldReg.getSessionKey(),
            Timestamp.getInstance(),  // now
            oldReg.getSnapshotLocation()
        );

        updateRegistration(newReg, request.getClientId());
        return true;
    }

    /* ***********************  Helper Methods  ************************** */

    /**
     * Update the all registrations associated with the given process id
     * that have one of the given set of statuses to the given status.
     *
     * @param  clientId      The process id.
     * @param  includeStatus  Set of current statuses to include in update.
     * @param  newStatus      The new status of this process's registrations.
     * @return The list of updated RegisteredNamespace objects.
     */
    private Set<RegisteredNamespace>
        updateRegStatusForProcess(ClientId clientId,
                                  Set<NamespaceRegistrationStatus> includeStatus,
                                  NamespaceRegistrationStatus newStatus)
    {
        // We make a set of all the new registrations that we create,
        // since these are the updated the registrations that we need
        // to tell our clients about.
        Set<RegisteredNamespace> updated = new HashSet<>();

        try {
            myRegistry.updateRegistrationsForProcess(clientId.get(),
                                                     includeStatus,
                                                     newStatus,
                                                     updated);
        }
        catch (IOException e) {
            LOG.log(Level.SEVERE,
                    "Failed to update registrations for " + clientId, e);
        }

        return updated;
    }

    /**
     * Update the given registration to the given new registration status.
     */
    private RegisteredNamespace updateRegStatus(
        RegisteredNamespace oldReg,
        NamespaceRegistrationStatus newStatus)
    {
        RegisteredNamespace newReg = new RegisteredNamespace(
            oldReg.getNamespace(),
            newStatus,
            oldReg.getAppName(),
            oldReg.getProcessId(),
            oldReg.getClientRequestKey(),
            oldReg.getSessionKey(),
            Timestamp.getInstance(),   // now
            oldReg.getSnapshotLocation()
        );

        try {
            myRegistry.update(newReg);
        }
        catch (IOException e) {
            LOG.log(Level.SEVERE,
                    "Failed to change status: " + oldReg, e);
            return oldReg;
        }

        return newReg;
    }

    /* ********************* Managing the Registry ********************** */

    /**
     * Add the given registration to our registry.
     *
     * <p>When we add a registration, we need to subscribe to the
     * process heartbeat namespace of the new process, if we aren't
     * already subscribed.
     */
    private void addRegistration(RegisteredNamespace reg)
    {
        try {
            myRegistry.register(reg);
        }
        catch (RegistryDB.AlreadyRegisteredException e) {
            LOG.log(Level.SEVERE, "Failed to add to registry: " + reg, e);
        }
        catch (IOException e) {
            LOG.log(Level.SEVERE, "Failed to add to registry: " + reg, e);
            return;
        }
    }

    /**
     * Update the given registration with the given new registration
     * in our registry.
     *
     * <p>When we change a registration, we may be able to unsubscribe
     * from the old registered process's heartbeat namespace, as long as
     * it doesn't have any other registrations.  We may also need to
     * subscribe to the new process's heartbeat namespace, if we are
     * not already subscribed.
     */
    private void updateRegistration(RegisteredNamespace newReg, ClientId client)
    {
        try {
            myRegistry.update(newReg);
        }
        catch (IOException e) {
            LOG.log(Level.SEVERE, "Failed to update registry: " + newReg, e);
            return;
        }

        // If we are activating a registration for a process whose
        // heartbeat is presently listed as DOWN, then we need to timeout
        // the registration ourselves since we won't necessarily get any
        // further status notifications.  Note that this only applies if
        // the namespace is DOWN -- not if it is null -- since in that case
        // we may have just subscribed to it!

        if (!isHeartbeatUp(client)) {
            scheduleActiveRegistrationExpiration(newReg.getNamespace(),
                                                 client);
        }
    }

    /**
     * Get the amount of time to wait before marking STALE registrations
     * INACTIVE.
     *
     * <p>We want to give the client enough time that it will either:
     * <ol>
     * <li>Receive our registration update message marking the
     *     registration stale, or
     * <li>Fail to receive heartbeats from us and therefore mark
     *     its own registrations stale.
     * </ol>
     */
    private long getStaleRegistrationTimeoutMs()
    {
        // For now we use a constant value. Change this to use
        // per namespace configurations.
        return STALE_REGISTRATION_TIMEOUT_MS;
    }

    /**
     * Get the amount of time to wait before marking ACTIVE registrations
     * STALE if they are renewed by the given process while the process's
     * heartbeat namespace is DOWN.
     */
    private long getActiveRegistrationTimeoutMs()
    {
        // For now we use a constant value. Change this to use
        // per namespace configurations.
        return ACTIVE_REGISTRATION_TIMEOUT_MS;
    }

    /* **************************  Accessors  ***************************** */

    /**
     * Returns the address of the snapshot location server.
     */
    public InetSocketAddress getSnapshotLocationServerAddress()
    {
        return mySnapshotLocationServerAddress;
    }

    /**
     * Returns the set of durable publishers registered with this resolver.
     */
    protected Set<ClientId> getDurablePublishers()
    {
        return myDurablePublishers;
    }

    /**
     * Returns the underlying registry. This method is intended only as
     * an accessor for subclasses.
     */
    protected final Registry getRegistry()
    {
        return myRegistry;
    }

    /* ***************** Diagnostics and Instrumentation ***************** */

    /**
     * A StatsCollector implementation that provides some aggregate
     * information about current and recent registrations.
     */
    protected class Stats extends StatsCollector
    {
        /**
         * Number of total requests handled, by action.
         */
        private final ConcurrentMappedCounter<NamespaceRegistrationAction>
            myTotalReqs = new ConcurrentMappedCounter<>();

        /**
         * Number of requests handled in the last stats period, by action.
         */
        private final ConcurrentMappedCounter<NamespaceRegistrationAction>
            myRecentReqs = new ConcurrentMappedCounter<>();

        /**
         * Constructor.
         */
        public Stats()
        {
            // Do not log thread breakdown and process info from this
            // stats collector since SwiftStatsCollector logs that info.
            super(false);
        }

        /**
         * Whenever we receive a request, this method updates our
         * counters.
         */
        public void receiveRequest(NamespaceRegistrationAction action)
        {
            myTotalReqs.incrementAndGet(action);
            myRecentReqs.incrementAndGet(action);
        }

        /**
         * Log stats about our current registrations and activity.
         */
        @Override
        protected void logStats(long current)
        {
            // This maps holds the number of registrations we currently
            // have in our Registry, by registration status.
            ConcurrentMappedCounter<NamespaceRegistrationStatus> statuses =
                new ConcurrentMappedCounter<>();

            // This holds the ProcessIds of all clients that have
            // non-RELEASED registrations.
            Set<Long> clients = new HashSet<>();

            // Populate our status and unique ProcessId map. Note that it
            // is safe to call the allRegistrations() method from a
            // separate thread.
            for (RegisteredNamespace reg : myRegistry.allRegistrations()) {
                NamespaceRegistrationStatus status = reg.getRegStatus();
                statuses.incrementAndGet(status);

                if (status != NamespaceRegistrationStatus.RELEASED) {
                    clients.add(reg.getProcessId());
                }
            }

            // The total number of processes with non-RELEASED registrations.
            long totalClients = clients.size();

            // The number of UP processes with non-RELEASE registrations.
            long upClients = 0;

            for (ClientId clientId : myDurablePublishers) {
                if (isHeartbeatUp(clientId)) {
                    upClients++;
                }
            }

            String totalReqs  = myTotalReqs.toString();
            String recentReqs = myRecentReqs.toString();
            myRecentReqs.clear();

            // Number of ms since our last printout.
            long sinceMs = current - lastTime();

            // Now log our stats:
            STATS_LOG.info(
                "Current Registrations: " + statuses + " | "
                + "Current Clients (up/total): "
                + upClients + "/" + totalClients + " | "
                + "Total Requests: " + totalReqs + " | "
                + "Requests last " + sinceMs + "ms: " + recentReqs);
        }
    }

    /**
     * The interface implemented by DomainResolver to expose the
     * registrations for durable namespaces.
     */
    public interface RegistrationsDMBean
    {
        /**
         * Returns a set of RegisteredNamespaces. Set&lt;&gt; is chosen over List&lt;&gt;,
         * or anything else, simply because it is the return type of
         * Registry.allRegistrations().
         */
        public Set<RegisteredNamespace> getNamespaceTable();

        /**
         * Get the names of the columns supported by the NamespaceTable.
         */
        public List<String> getNamespaceTableColumnNames();
    }

    /**
     * Implementation of {@link RegistrationsDMBean}.
     */
    public class RegistrationsDMBeanImpl extends StandardMBean
        implements RegistrationsDMBean
    {
        /**
         * A list that specifies the columns in namespace table. The first
         * column (namespace) is the table row key.
         */
        private final List<String> NAMESPACE_TABLE_COLUMN_NAMES =
            Arrays.asList(new String[] {
                "Namespace", "AppName", "ProcessIdStr",
                "SessionKey", "RegStatus", "RegistrationTime",
                "SnapshotLocation"
            }
        );

        /**
         * Private constructor.
         */
        private RegistrationsDMBeanImpl() throws NotCompliantMBeanException
        {
            super(RegistrationsDMBean.class);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public Set<RegisteredNamespace> getNamespaceTable()
        {
            return myRegistry.allRegistrations();
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public List<String> getNamespaceTableColumnNames()
        {
            return NAMESPACE_TABLE_COLUMN_NAMES;
        }
    }

    /**
     * Main method to launch DomainResolver.
     */
    public static void main(String [] args)
    {
        // Set the header to be used for the log file(s).
        LogFactory.setHead(ProcessInfo.stringVmInfo(args));

        TerminatingThreadGroup.runInTerminatingThreadGroup(
            () -> {
                try {
                    final DomainResolver domainResolver =
                        new DomainResolver(SwiftProperties.getDomainName(),
                                           false);
                    domainResolver.start();

                    // Add shutdown task to stop the DomainResolver gracefully.
                    ShutdownTasks.addShutdownHook(
                	domainResolver::stop,
                        "ShutdownHook-DomainResolver"
                    );
                }
                catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
        );
    }
}
