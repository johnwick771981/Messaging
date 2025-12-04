
package johnwick771981.smart.swift;

import johnwick771981.common.util.LogFactory;

import johnwick771981.smart.swift.NamedChannelDatabase.ChannelDirection;
import johnwick771981.smart.swift.NamedChannelDatabase.TransportType;
import johnwick771981.smart.swift.stats.SwiftStatistics;
import johnwick771981.smart.swift.stats.SwiftSubscriberStats;

import java.nio.ByteBuffer;

import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * A NamedChannel that receives messages on its namespace.
 
 * All SubscriberChannels register themselves with the
 * ReceivingChannelRegistry so that any message received by the
 * corresponding NetworkChannel is dispatched to this channel.</p>
 */
public class SubscriberChannel extends AbstractNamedChannel
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(SubscriberChannel.class);

    /**
     * SwiftReceiveCallback that processes data messages received on
     * this channel.
     */
    private final SwiftReceiveCallback mySwiftReceiveCallback;

    /**
     * SwiftStatistics instance to collect Swift related stats.
     */
    private final SwiftStatistics mySwiftStatistics;

    /**
     * SwiftSubscriberStats instance to count all the SWIFT subscriber stats.
     */
    private final SwiftSubscriberStats mySwiftSubscriberStats;

    /**
     * Flag to indicate if this channel is enabled to send requests
     * to the publisher. Note that we can send only request messages
     * over SubscriberChannels.
     *
     * <p>By default, this is false since we don't need to send requests
     * on resolver channels. This should be enabled explicitly
     * wherever required.
     */
    private boolean myIsEnabledToSendRequests = false;

    /**
     * Flag to indicate if this channel should actually subscribe to its
     * namespace to receive updates. By default this is enabled and
     * should be turned off if this channel is not subscribed but
     * only used to send requests to the publisher.
     */
    private boolean myIsSubscribed = true;

    /**
     * Creates a SubscriberChannel for the special namespace "/", which is
     * automatically configured to receive messages from the Central Resolver.
     * It is not necessary to register this channel with a ResolverClient,
     * as the connection is hard-coded.
     *
     * @param networkLayer the underlying network layer.
     * @param crClientId the ClientId of the CentralResolver.
     * @param eventDispatcher EventDispatcher instance used by this channel.
     * @param receivingChannelRegistry The ReceivingChannelRegistry which is
     *                                 used to maintain a mapping from the
     *                                 NetworkChannel to NamedChannel.
     * @param clientId The ClientId of the SwiftClient using this channel.
     * @return A SubscriberChannel that's ready to receive messages from the
     *         Central Resolver.
     */
    public static SubscriberChannel createRootChannel(
        TCPNetworkLayer networkLayer,
        ClientId crClientId,
        EventDispatcher eventDispatcher,
        ReceivingChannelRegistry receivingChannelRegistry,
        ClientId clientId)
    {
        TCPNetworkChannel tcpChannel =
            new TCPNetworkChannel(networkLayer,
                                  eventDispatcher,
                                  receivingChannelRegistry);

        SubscriberChannel root = new SubscriberChannel(
            CentralResolver.ROOT_NAMESPACE,
            tcpChannel,
            eventDispatcher,
            receivingChannelRegistry,
            clientId
        );

        // Set up the channel to receive messages from the CentralResolver.
        root.start(ChannelId.get(CentralResolver.ROOT_NAMESPACE_ID));

        // Start connecting to the CentralResolver.
        tcpChannel.addRemotePeer(crClientId);

        return root;
    }

    /**
     * Constructor.
     *
     * <p>This is currently being used to instantiate resolver channels.</p>
     *
     * @param namespace The namespace corresponding to this channel.
     * @param tcpNetworkChannel Underlying NetworkChannel used to receive
     *                          messages over TCP.
     * @param eventDispatcher The EventDispatcher to which messages received
     *                        from Resolver are dispatched.
     * @param receivingChannelRegistry The ReceivingChannelRegistry which is
     *                                 used to maintain a mapping from the
     *                                 NetworkChannel to NamedChannel.
     * @param clientId The ClientId of the SwiftClient using this Channel.
     */
    public SubscriberChannel(String namespace,
                             TCPNetworkChannel tcpNetworkChannel,
                             EventDispatcher eventDispatcher,
                             ReceivingChannelRegistry receivingChannelRegistry,
                             ClientId clientId)
    {
        this(namespace, TransportType.TCP, tcpNetworkChannel, null,
             eventDispatcher, null, receivingChannelRegistry, clientId);
    }

    /**
     * Constructor.
     *
     * @param namespace The namespace corresponding to this channel.
     * @param transportType The transport type being used for this channel.
     * @param tcpNetworkChannel Underlying NetworkChannel used to receive
     *                          messages over TCP.
     * @param mcastNetworkChannel Underlying NetworkChannel used to receive
     *                            messages over multicast.
     * @param eventDispatcher The EventDispatcher to which messages received
     *                        from Resolver are dispatched.
     * @param receiveCb The SwiftReceiveCallback that processes data, request
     *                  and response messages received on this channel.
     * @param receivingChannelRegistry The ReceivingChannelRegistry which is
     *                                 used to maintain a mapping from the
     *                                 NetworkChannel to NamedChannel.
     * @param clientId The ClientId of the SwiftClient using this Channel.
     */
    public SubscriberChannel(String namespace,
                             TransportType transportType,
                             TCPNetworkChannel tcpNetworkChannel,
                             MulticastNetworkChannel mcastNetworkChannel,
                             EventDispatcher eventDispatcher,
                             SwiftReceiveCallback receiveCb,
                             ReceivingChannelRegistry receivingChannelRegistry,
                             ClientId clientId)
    {
        super(namespace, tcpNetworkChannel, mcastNetworkChannel, eventDispatcher,
              receivingChannelRegistry, clientId);

        mySwiftReceiveCallback = receiveCb;

        mySwiftStatistics = SwiftStatistics.getInstance(clientId);

        mySwiftSubscriberStats =
            mySwiftStatistics.getTotalSwiftSubscriberStats();

        setTransportType(transportType);
    }

    /**
     * Subscribes this channel to its namespace.
     *
     * @param client The ResolverClient that will do the subscribing.
     */
    @Override
    public void register(ResolverClient client)
    {
        client.subscribe(this);
    }

    /**
     * Unsubscribes this channel from its namespace.
     *
     * @param client The ResolverClient that will do the unsubscribing.
     *               Must be the same ResolverClient as was passed into
     *               register().
     */
    @Override
    public void unregister(ResolverClient client)
    {
        client.unsubscribe(this);
    }

    /**
     * Starts the channel and sets up underlying NetworkChannels to receive
     * messages with the specified ID and makes note of this in the registry.
     *
     * @param channelId The ID assigned to this channel by our Resolver.
     */
    @Override
    public void start(ChannelId channelId)
    {
        super.start(channelId);

        if (myIsSubscribed) {
            startSubscription();
        }

        final TCPNetworkChannel tcpChannel = getTcpNetworkChannel();

        // If this channel is enabled to send requests, start
        // the underlying TCPNetworkChannel for sending.
        if (myIsEnabledToSendRequests && tcpChannel != null) {
            tcpChannel.startSending();
        }

        setStarted(true);
        flushChannel();
    }

    /**
     * Enable sending requests over this NameInputChannel.
     */
    public void enableSendingRequests()
    {
        myIsEnabledToSendRequests = true;
    }

    /**
     * Enables subscription for this channel.
     *
     * <p>Note that this method is invoked when we want to enable
     * subscription of an already existing channel which is only
     * being used to send requests to publisher.
     */
    public void enableSubscription()
    {
        if (!myIsSubscribed) {
            myIsSubscribed = true;

            if (isStarted()) {
                startSubscription();
            }
        }
    }

    /**
     * Disables subscription for this channel and leaves the underlying
     * multicast group.
     *
     * <p>Note that we still maintain the TCP connection with publishers
     * on this namespace so that this channel can be used to send requests
     * to the publisher.</p>
     */
    public void disableSubscription()
    {
        if (myIsSubscribed) {
            myIsSubscribed = false;

            if (isStarted()) {
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "Disabling subscription for SubscriberChannel"
                            + " on namespace " + getNamespace());
                }

                final TCPNetworkChannel tcpChannel = getTcpNetworkChannel();

                if (tcpChannel != null) {
                    getReceivingChannelRegistry().unregister(tcpChannel);

                    // Stop the TCPNetworkChannel but do not close
                    // connections with publishers on this channel.
                    tcpChannel.stopReceiving(false);
                }

                final MulticastNetworkChannel mcastChannel =
                    getMulticastNetworkChannel();

                if (mcastChannel != null) {
                    getReceivingChannelRegistry().unregister(mcastChannel);
                    mcastChannel.stopReceiving();
                }
            }
        }
    }

    /**
     * Picks up the change in multicast address that is used by this
     * channel and reinitializes the lower layers with the changed address.
     *
     * <p>This method looks up the SwiftConfig for the latest multicast
     * address that is assigned for this namespace.
     *
     * @param mcastNetworkLayer MulticastNetworLayer to be used for multicast
     *                          communication.
     */
    public void pickMulticastAddressChange(
        MulticastNetworkLayer mcastNetworkLayer)
    {
        //
        // If there is a MulticastNetworkChannel, we need to stop it and
        // then set up a new one with the changed address. Note that Domain
        // Resolver makes sure that a given namespace is only published
        // on a single multicast address at a time. So, we can safely close
        // the existing channel and create a new channel for changed address.
        //
        MulticastNetworkChannel mcastChannel = getMulticastNetworkChannel();

        if (mcastChannel != null) {
            getReceivingChannelRegistry().unregister(mcastChannel);
            mcastChannel.stopReceiving();

            mcastChannel = new MulticastNetworkChannel(
                mcastNetworkLayer,
                SwiftConfig.getConfig(getNamespace()).getMulticastSocketAddress(),
                getDispatcher(),
                getReceivingChannelRegistry());

            setMulticastNetworkChannel(mcastChannel);

            // If this SubscriberChannel is already started, we should enable
            // receiving for the newly created MulticastNetworkChannel as well.
            if (isStarted()) {

                mcastChannel.setId(getChannelId());
                getReceivingChannelRegistry().register(mcastChannel, this);
                mcastChannel.startReceiving(mySwiftReceiveCallback);
            }
        }
    }

    /**
     * Register this channel with the ReceivingChannelRegistry for receiving
     * and start underlying network channels.
     */
    private void startSubscription()
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Enabling subscription for the SubscriberChannel on"
                    + " namespace " + getNamespace());
        }

        final TCPNetworkChannel tcpChannel = getTcpNetworkChannel();

        if (tcpChannel != null) {
            getReceivingChannelRegistry().register(tcpChannel, this);
            tcpChannel.startReceiving(mySwiftReceiveCallback);
        }

        final MulticastNetworkChannel mcastChannel =
            getMulticastNetworkChannel();

        if (mcastChannel != null) {
            getReceivingChannelRegistry().register(mcastChannel, this);
            mcastChannel.startReceiving(mySwiftReceiveCallback);
        }
    }

    /**
     * Returns true if this channel is enabled to receive messages. Returns
     * false, in case this channel is just used to send requests to the
     * publisher but not subscribed to this namespace.
     */
    public boolean isSubscribed()
    {
        return myIsSubscribed;
    }

    /**
     * Returns true if this channel is durable, false otherwise.
     */
    @Override
    public boolean isDurable()
    {
        return false;
    }

    /**
     * Stops receiving messages on this channel and unregisters from
     * the registry.
     */
    @Override
    public void stop()
    {
        if (isStarted()) {
            setStarted(false);

            final TCPNetworkChannel tcpChannel = getTcpNetworkChannel();

            if (myIsEnabledToSendRequests && tcpChannel != null) {
                tcpChannel.stopSending();
            }

            if (myIsSubscribed) {

                if (tcpChannel != null) {
                    tcpChannel.stopReceiving();
                    getReceivingChannelRegistry().unregister(tcpChannel);
                }

                final MulticastNetworkChannel mcastChannel =
                    getMulticastNetworkChannel();

                if (mcastChannel != null) {
                    mcastChannel.stopReceiving();
                    getReceivingChannelRegistry().unregister(mcastChannel);
            	}
            }

            // Clear the channel state now.
            super.stop();
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public ChannelDirection direction()
    {
        return ChannelDirection.INPUT;
    }

    /**
     * Sends a request to the publisher on this channel.
     *
     * @param request The request message to be sent.
     */
    protected final void sendRequest(SwiftMessage request)
    {
        if (isBuffering()) {
            bufferMessage(request);
        }
        else {
            sendToNetworkChannel(request);
        }
    }

    /**
     * Sends the given request message to the publisher.
     *
     * @param buf The ByteBuffer containing the request message
     *            payload to be sent.
     * @param token The request token associated with this request.
     */
    protected void sendRequestMessage(ByteBuffer buf, RequestToken token)
    {
        final SwiftMessage.Request requestMsg =
            SwiftMessage.Request.getInstance(buf, token);

        sendRequest(requestMsg);
        mySwiftSubscriberStats.incrementRequestMsgsSent();
    }

    /**
     * Sends a Write request message to the publisher.
     *
     * @param buf The ByteBuffer containing the write message
     *            payload to be sent.
     */
    protected void sendWriteMessage(ByteBuffer buf)
    {
        final SwiftMessage.Write writeMsg =
            SwiftMessage.Write.getInstance(buf);

        sendRequest(writeMsg);
        mySwiftSubscriberStats.incrementWriteMsgsSent();
    }

    /**
     * Sends a message to the appropriate outbound NetworkChannel.
     *
     * <p>Since we only send requests from SubscriberChannel and requests are
     * always sent over TCP, this method will always send the messages over
     * underlying TCPNetworkChannel.
     *
     * @param msg The message to be sent.
     */
    @Override
    protected void sendToNetworkChannel(SwiftMessage msg)
    {
        if (msg instanceof SwiftMessage.Request
            || msg instanceof SwiftMessage.Write)
        {
            // We always send requests over TCP for now.
            // We may want to support sending requests over multicast
            // in future.
            getTcpNetworkChannel().send(msg);
        }
        else {
            throw new RuntimeException(
                "Cannot send messages of type " + msg.getClass()
                + " over subscriber channel for namespace " + getNamespace());
        }
    }

    /**
     * Sets up required NetworkChannels for receiving messages on this channel.
     *
     * @param tcpNetworkLayer TCPNetworkLayer to be used for TCP communication.
     * @param shouldConnect Flag indicating whether this channel should
     *                      initiate a TCP connection to the publisher.
     * @param mcastNetworkLayer MulticastNetworLayer to be used for multicast
     *                          communication.
     * @param defaultTransport The default transport to be used for receiving
     *                         messages on this channel.
     */
    public void setupRequiredNetworkChannels(
        TCPNetworkLayer tcpNetworkLayer,
        boolean shouldConnect,
        MulticastNetworkLayer mcastNetworkLayer,
        TransportType defaultTransport)
    {
        setTransportType(defaultTransport);

        if (tcpNetworkLayer != null && getTcpNetworkChannel() == null) {

            TCPNetworkChannel tcpChannel = new TCPNetworkChannel(
                tcpNetworkLayer, shouldConnect,
                getDispatcher(), getReceivingChannelRegistry()
            );
            setTcpNetworkChannel(tcpChannel);

            //
            // If this SubscriberChannel is already started, we should enable
            // receiving for the newly created TCPNetworkChannel as well.
            //
            if (isStarted()) {
                tcpChannel.setId(getChannelId());
                getReceivingChannelRegistry().register(tcpChannel, this);
                tcpChannel.startReceiving(mySwiftReceiveCallback);
            }
        }

        if (defaultTransport == TransportType.MULTICAST
            && mcastNetworkLayer != null
            && getMulticastNetworkChannel() == null)
        {
            MulticastNetworkChannel mcastChannel =
                new MulticastNetworkChannel(
                    mcastNetworkLayer,
                    SwiftConfig.getConfig(getNamespace()).getMulticastSocketAddress(),
                    getDispatcher(),
                    getReceivingChannelRegistry()
                );
            setMulticastNetworkChannel(mcastChannel);

            //
            // If this SubscriberChannel is already started, we should enable
            // receiving for the newly created MulticastNetworkChannel as well.
            //
            if (isStarted()) {
                mcastChannel.setId(getChannelId());
                getReceivingChannelRegistry().register(mcastChannel, this);
                mcastChannel.startReceiving(mySwiftReceiveCallback);
            }
        }
    }

    /**
     * Adds the given peer to the set of publishers on this channel.
     *
     * @param publisherId ClientId of the publisher.
     */
    public void addPublisher(ClientId publisherId)
    {
        if (getTcpNetworkChannel() != null) {
            getTcpNetworkChannel().addRemotePeer(publisherId);
        }

        if (getMulticastNetworkChannel() != null) {
            getMulticastNetworkChannel().addPublisher(publisherId);
        }
    }

    /**
     * Removes the given peer from the set of publishers on this channel.
     *
     * @param publisherId ClientId of the publisher.
     */
    public void removePublisher(ClientId publisherId)
    {
        if (getTcpNetworkChannel() != null) {
            getTcpNetworkChannel().removeRemotePeer(publisherId);
        }

        if (getMulticastNetworkChannel() != null) {
            getMulticastNetworkChannel().removePublisher(publisherId);
        }
    }
}
