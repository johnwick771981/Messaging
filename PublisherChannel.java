

package johnwick771981.smart.swift;

import static johnwick771981.smart.swift.NamedChannelDatabase.TransportType.TCP;

import johnwick771981.common.util.LogFactory;

import johnwick771981.smart.swift.NamedChannelDatabase.ChannelDirection;
import johnwick771981.smart.swift.NamedChannelDatabase.TransportType;
import johnwick771981.smart.swift.stats.SwiftPublisherStats;
import johnwick771981.smart.swift.stats.SwiftStatistics;

import java.nio.ByteBuffer;

import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * A PublisherChannel implements features of a namespace publisher for
 * a given namespace.
 */
public class PublisherChannel extends AbstractNamedChannel
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(PublisherChannel.class);

    /**
     * The maximum allowed size of a message that can be sent over multicast
     * channels.
     */
    private static final int MAX_ALLOWED_MULTICAST_MESSAGE_SIZE =
        SwiftProperties.getMaxAllowedMulticastDataSize();

    /**
     * SwiftStatistics instance to collect Swift related stats.
     */
    private final SwiftStatistics mySwiftStatistics;

    /**
     * SwiftPublisherStats instance to count all SWIFT publisher stats.
     */
    private final SwiftPublisherStats mySwiftPublisherStats;

    /**
     * Receive callback to which the received request messages are to be
     * delivered.
     *
     * <p>Note that this PublisherChannel could receive requests
     * from subscribers and hence needs the receive callback.
     */
    private SwiftReceiveCallback mySwiftReceiveCallback = null;

    /**
     * Constructor.
     *
     * <p>This is currently being used to instantiate resolver channels.</p>
     *
     * @param namespace The namespace corresponding to this channel.
     * @param tcpNetworkChannel Underlying TCPNetworkChannel used for sending
     *                          messages over TCP.
     * @param eventDispatcher EventDispatcher instance used by this channel.
     * @param receivingChannelRegistry The ReceivingChannelRegistry which is
     *                                 used to maintain a mapping from the
     *                                 NetworkChannel to NamedChannel.
     * @param clientId The ClientId of the SwiftClient using this Channel.
     */
    public PublisherChannel(String namespace,
                            TCPNetworkChannel tcpNetworkChannel,
                            EventDispatcher eventDispatcher,
                            ReceivingChannelRegistry receivingChannelRegistry,
                            ClientId clientId)
    {
        this(namespace, tcpNetworkChannel, null, eventDispatcher,
             TCP, receivingChannelRegistry, clientId);
    }

    /**
     * Constructor.
     *
     * @param namespace The namespace corresponding to this channel.
     * @param tcpNetworkChannel Underlying TCPNetworkChannel used for sending
     *                          messages over TCP.
     * @param mcastNetworkChannel Underlying MulticastNetworkChannel used for
     *                            sending messages over multicast.
     * @param eventDispatcher EventDispatcher instance used by this channel.
     * @param defaultTransport Default transport to be used for sending
     *                         messages on this channel.
     * @param receivingChannelRegistry The ReceivingChannelRegistry which is
     *                                 used to maintain a mapping from the
     *                                 NetworkChannel to NamedChannel.
     * @param clientId The ClientId of the SwiftClient using this Channel.
     */
    public PublisherChannel(String namespace,
                            TCPNetworkChannel tcpNetworkChannel,
                            MulticastNetworkChannel mcastNetworkChannel,
                            EventDispatcher eventDispatcher,
                            TransportType defaultTransport,
                            ReceivingChannelRegistry receivingChannelRegistry,
                            ClientId clientId)
    {
        super(namespace, tcpNetworkChannel, mcastNetworkChannel, eventDispatcher,
            receivingChannelRegistry, clientId);

        mySwiftStatistics = SwiftStatistics.getInstance(clientId);
        mySwiftPublisherStats =
            mySwiftStatistics.getTotalSwiftPublisherStats();

        setTransportType(defaultTransport);
    }

    /**
     * Creates a PublisherChannel for the special namespace "/", which is
     * automatically configured to send messages to the Central Resolver.
     * It is not necessary to register this channel with a ResolverClient,
     * as the connection is hard-coded.
     *
     * @param networkLayer the underlying NetworkLayer to be used.
     * @param crClientId the ClientId of the CentralResolver.
     * @param eventDispatcher The EventDispatcher instance used by this channel.
     * @param receivingChannelRegistry The ReceivingChannelRegistry which is
     *                                 used to maintain a mapping from the
     *                                 NetworkChannel to NamedChannel.
     * @param clientId The ClientId of the SwiftClient using this channel.
     * @return A PublisherChannel that's ready to send messages to the
     *         Central Resolver.
     */
    public static PublisherChannel createRootChannel(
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

        PublisherChannel root = new PublisherChannel(
            CentralResolver.ROOT_NAMESPACE,
            tcpChannel,
            eventDispatcher,
            receivingChannelRegistry,
            clientId);

        // Set up the channel to receive messages from the CentralResolver.
        root.start(ChannelId.get(CentralResolver.ROOT_NAMESPACE_ID));

        // Start connecting to the CentralResolver.
        tcpChannel.addRemotePeer(crClientId);

        return root;
    }

    /**
     * Publishes this channel to its namespace.
     *
     * @param client The ResolverClient that will do the publishing.
     */
    @Override
    public void register(ResolverClient client)
    {
        client.publish(this);
    }

    /**
     * Unpublishes this channel from its namespace.
     *
     * @param client The ResolverClient that will do the unpublishing.
     */
    @Override
    public void unregister(ResolverClient client)
    {
        client.unpublish(this);
    }

    /**
     * Starts the channel and sets up the underlying NetworkChannels to
     * send messages with the specified ID.
     *
     * @param channelId The ID assigned to this channel by our Resolver.
     */
    @Override
    public void start(ChannelId channelId)
    {
        super.start(channelId);

        final TCPNetworkChannel tcpChannel = getTcpNetworkChannel();

        tcpChannel.startSending();

        // Enable the underlying TCPNetworkChannel to receive requests
        // and register ourselves with the ReceivingChannelRegistry.
        tcpChannel.startReceivingRequests(mySwiftReceiveCallback);
        getReceivingChannelRegistry().register(tcpChannel, this);

        final MulticastNetworkChannel mcastChannel =
            getMulticastNetworkChannel();

        if (mcastChannel != null) {
            mcastChannel.startSending();
        }

        setStarted(true);
        flushChannel();
    }

    /**
     * Set the receiver callback to be used to deliver requests received
     * on this channel.
     *
     * <p>Note that we do not use this for resolver channels currently.
     *
     * @param receiveCb The callback to be used to deliver the
     *                  received requests.
     */
    public void setReceiveCallback(SwiftReceiveCallback receiveCb)
    {
        mySwiftReceiveCallback = receiveCb;
    }

    /**
     * Stops sending messages on this channel.
     */
    @Override
    public void stop()
    {
        synchronized (getDispatcher()) {

            if (isStarted()) {
                setStarted(false);

                final TCPNetworkChannel tcpChannel = getTcpNetworkChannel();

                tcpChannel.stopSending();

                if (getMulticastNetworkChannel() != null) {
                    getMulticastNetworkChannel().stopSending();
                }

                // Stop receiving requests over the TCPNetworkChannel.
                tcpChannel.stopReceivingRequests();
                getReceivingChannelRegistry().unregister(tcpChannel);
                super.stop();
            }
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public ChannelDirection direction()
    {
        return ChannelDirection.OUTPUT;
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
     * Adds the specified peer to the set of subscribers for this channel.
     *
     * @param subscriberId ClientId of the subscriber.
     */
    public void addSubscriber(ClientId subscriberId)
    {
        if (getTcpNetworkChannel() != null) {
            getTcpNetworkChannel().addRemotePeer(subscriberId);
        }
    }

    /**
     * Removes the specified peer from the set of subscribers for this channel.
     *
     * @param subscriberId ClientId of the subscriber.
     */
    public void removeSubscriber(ClientId subscriberId)
    {
        if (getTcpNetworkChannel() != null) {
            getTcpNetworkChannel().removeRemotePeer(subscriberId);
        }
    }

    /**
     * Sends application specific data message on this channel.
     *
     * <p>If this channel is currently buffering, the send is delayed
     * until the next call to flush(). Otherwise, the message is sent
     * immediately to the appropriate NetworkChannel.
     *
     * @param buf The ByteBuffer containing the data payload to be sent.
     */
    public void sendData(ByteBuffer buf)
    {
        final SwiftMessage.Data dataMsg = SwiftMessage.Data.getInstance(buf);
        send(dataMsg);

        mySwiftPublisherStats.incrementDataMsgsSent();
    }

    /**
     * Sends a message on this channel. If this channel is currently
     * buffering, the send is delayed until the next call to flush().
     * Otherwise, it tries to send immediately on the appropriate
     * NetworkChannel.
     *
     * @param msg The message to send.
     */
    public void send(SwiftMessage msg)
    {
        if (isBuffering()) {
            bufferMessage(msg);
        }
        else {
            sendToNetworkChannel(msg);
        }
    }

    /**
     * Returns true if the given message should be sent over TCP transport,
     * false otherwise.
     *
     * <p>A message will be sent over TCP if this channel's default transport
     * is TCP or if the message size is higher than the maximum allowed
     * message size on the multicast transport.</p>
     *
     * @param msg message for which we are checking the transport to be used.
     */
    protected boolean shouldSendOverTcp(SwiftMessage msg)
    {
        if (isDefaultTransportTCP()) {
            return true;
        }
        else {
            final int msgSize =
                NetworkLayer.MAX_NETWORK_LAYER_HEADER_LENGTH
                + msg.getSerializedLength();

            if (msgSize > MAX_ALLOWED_MULTICAST_MESSAGE_SIZE) {
                return true;
            }

            return false;
        }
    }

    /**
     * Sends a message to the appropriate outbound NetworkChannel.
     *
     * <p>This method uses the message size to determine whether to send
     * message over TCP or multicast transport. If the size exceeds
     * the maximum allowed multicast datagram size, the message is sent
     * over TCP transport. Otherwise, it is sent over the configured
     * transport.</p>
     *
     * <p>If the send fails, we log a warning that the given message is
     * not sent.
     *
     * @param msg The message to be sent.
     */
    @Override
    protected final void sendToNetworkChannel(SwiftMessage msg)
    {
        final NetworkChannel networkChannel;

        if (shouldSendOverTcp(msg)) {
            networkChannel = getTcpNetworkChannel();
        }
        else {
            networkChannel = getMulticastNetworkChannel();
        }

        try {
            networkChannel.send(msg);
        }
        catch (IllegalStateException e) {
            LOG.log(
                Level.WARNING,
                "Cannot send a message over channel "
                + getNamespace()
                + ", which is not yet started.",
                e);
        }
    }
}
