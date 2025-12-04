package johnwick771981.smart.swift;

import johnwick771981.common.util.LogFactory;

import java.nio.ByteBuffer;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.logging.Logger;

public abstract class NetworkLayer
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(NetworkLayer.class);

    /**
     * Maximum length of the NetworkLayer header.
     *
     * <p>Note that if we ever need to support hierarchies deeper than one
     * level of DomainResolvers with a CentralResolver at the top, we should
     * modify this accordingly.</p>
     */
    public final static int MAX_NETWORK_LAYER_HEADER_LENGTH =
        getMaximumMessageHeaderLength(1);

    /**
     * The EventDispatcher used to dispatch the received messages.
     */
    private final EventDispatcher myDispatcher;

    /**
     * Map from ChannelId to the corresponding registered subscriber
     * NetworkChannel.
     */
    private final ConcurrentMap<ChannelId, NetworkChannel>
        myIdToSubscriberChannelMap = new ConcurrentHashMap<>();

    /**
     * Map from ChannelId to the corresponding registered publisher
     * NetworkChannel.
     */
    private final ConcurrentMap<ChannelId, NetworkChannel>
        myIdToPublisherChannelMap = new ConcurrentHashMap<>();

    /**
     * Constructor.
     */
    protected NetworkLayer(EventDispatcher dispatcher)
    {
        myDispatcher = dispatcher;
    }

    /**
     * Returns the maximum size of a message header given the depth in the
     * network hierarchy of the ResolverClient, which dictates the serialized
     * length of a ChannelId assigned by that ResolverClient.
     *
     * @param resolverDepth The level of the RC (0 for CR, 1 for regular DR,
     *        etc.)
     *
     * @return The maximum length in bytes of the header prepended to each
     *         message when it's sent over the network.
     */
    public static int getMaximumMessageHeaderLength(int resolverDepth)
    {
        return 4 +     // message length or multicast header
               1 +     // NetworkLayer message type
               ChannelId.getMaximumSerializedLength(resolverDepth + 1); // ChannelId
    }

    /**
     * Returns the size of a message header given the ChannelId that
     * will be used in the message header.
     *
     * @param channelId The ChannelId that will be included in the header.
     *
     * @return The length in bytes of the header prepended to each message when
     *  it's sent over the network.
     */
    public static int getMessageHeaderLength(ChannelId channelId)
    {
        return 4 +     // message length
               1 +     // message header
               channelId.getSerializedLength(); // ChannelId
    }

    /**
     * Shuts down this NetworkLayer and closes all the sockets it used.
     * Do <b>NOT</b> stop the timer, since it may be shared with other code.
     */
    public void stop()
    {
        myIdToSubscriberChannelMap.clear();
        myIdToPublisherChannelMap.clear();
    }

    /**
     * Register the given channel to receive messages with the given ChannelId.
     *
     * @param channelId      The ChannelId with which we want to receive
     *                       messages.
     * @param networkChannel The subscriber NetworkChannel to be associated
     *                       with the given ChannelId.
     */
    public void registerSubscriberChannel(ChannelId channelId,
                                          NetworkChannel networkChannel)
    {
        NetworkChannel old =
            myIdToSubscriberChannelMap.putIfAbsent(channelId,
                                                   networkChannel);

        if (old != null && old != networkChannel) {
            LOG.warning("Ignoring attempt to register multiple "
                        + " subscriber NetworkChannels for the ChannelId : "
                        + channelId.toString());
        }
    }

    /**
     * Unregisters the given subscriber NetworkChannel so that it does not
     * receive any more messages.
     *
     * @param networkChannel The NetworkChannel to be unregistered.
     */
    public void unregisterSubscriberChannel(NetworkChannel networkChannel)
    {
        myIdToSubscriberChannelMap.remove(networkChannel.getId());
    }

    /**
     * Registers the given publisher NetworkChannel so that it starts
     * receiving the request messages with the given ChannelId.
     *
     * @param channelId The ChannelId with which we want to register the
     *                  given NetworkChannel.
     * @param networkChannel NetworkChannel to be associated with the
     *                       given ChannelId to receive request messages.
     */
    public void registerPublisherChannel(ChannelId channelId,
                                         NetworkChannel networkChannel)
    {
        NetworkChannel old =
            myIdToPublisherChannelMap.putIfAbsent(channelId,
                                                  networkChannel);

        if (old != null && old != networkChannel) {
            LOG.warning("Ignoring attempt to register multiple publisher "
                        + " NetworkChannels to receive requests with the "
                        + "ChannelId : " + channelId);
        }
    }

    /**
     * Unregisters the given publisher NetworkChannel so that it does not
     * receive any more request messages.
     *
     * @param networkChannel The network channel to be unregistered.
     */
    public void unregisterPublisherChannel(NetworkChannel networkChannel)
    {
        myIdToPublisherChannelMap.remove(networkChannel.getId());
    }

    /**
     * This is called by the subclasses of this class when their receive
     * threads get a message.
     *
     * @param buffer The ByteBuffer that was just received over the network.
     * @return true if this message is successfully delivered to upper layers,
     *         false if it is a noTopic message.
     */
    public boolean receive(ByteBuffer buffer)
    {
        return receive(buffer, ChannelId.read(buffer), null);
    }

    /**
     * This is called by the subclasses of this class when their receive
     * threads get a message.
     *
     * @param buffer The ByteBuffer that was just received over the network.
     * @param authenticatedUser The authenticated user who sent the request.
     * @return true if this message is successfully delivered to upper layers,
     *         false if it is a noTopic message.
     */
    public boolean receive(ByteBuffer buffer, String authenticatedUser)
    {
        return receive(buffer, ChannelId.read(buffer), authenticatedUser);
    }

    /**
     * Delivers a received packet with the specified ChannelId to the upper
     * layers.
     *
     * @param buffer The ByteBuffer that was just received over the network.
     * @param channelId The channelId of the received message.
     */
    public boolean receive(ByteBuffer buffer, ChannelId channelId)
    {
        return receive(buffer, channelId, null);
    }

    /**
     * Delivers a received packet with the specified ChannelId to the upper
     * layers.
     *
     * @param buffer The ByteBuffer that was just received over the network.
     * @param channelId The channelId of the received message.
     * @param authenticatedUser The authenticated user who sent the request.
     * @return true if this message is successfully delivered to upper layers,
     *         false if it is a noTopic message.
     */
    public boolean receive(ByteBuffer buffer,
                           ChannelId channelId,
                           String authenticatedUser)
    {
        NetworkChannel networkChannel = null;

        SwiftMessage.MessageType msgType = SwiftMessage.getMessageType(buffer);

        //
        // If this message is a Request or Write, deliver it to the
        // publisher channel. Otherwise, deliver it to the subscriber
        // channel.
        //
        if (shouldDispatchToPublisherChannel(msgType)) {
            networkChannel = myIdToPublisherChannelMap.get(channelId);
        }
        else {
            networkChannel = myIdToSubscriberChannelMap.get(channelId);
        }

        if (networkChannel != null) {
            networkChannel.receive(msgType, buffer, authenticatedUser);
            return true;
        }

        return false;
    }

    /**
     * Returns true if a message of given type should be dispatched to
     * the PublisherChannel, false if it should be dispatched to the
     * SubscriberChannel.
     *
     * @param msgType the type of message received.
     */
    private boolean shouldDispatchToPublisherChannel(
        SwiftMessage.MessageType msgType)
    {
    	if (msgType == SwiftMessage.MessageType.REQUEST
            || msgType == SwiftMessage.MessageType.WRITE
            || msgType == SwiftMessage.MessageType.DURABLE_REQUEST
            || msgType == SwiftMessage.MessageType.DURABLE_WRITE
            || msgType == SwiftMessage.MessageType.RETRANSMISSION_REQUEST
            || msgType == SwiftMessage.MessageType.TRANSMISSION_ACK)
        {
            return true;
        }
        return false;
    }

    /**
     * Give subclasses access to the dispatcher.
     */
    protected final EventDispatcher getDispatcher()
    {
        return myDispatcher;
    }
}
