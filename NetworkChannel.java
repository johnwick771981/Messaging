

package johnwick771981.smart.swift;

import johnwick771981.common.util.LogFactory;

import johnwick771981.smart.swift.stats.SwiftPublisherStats;
import johnwick771981.smart.swift.stats.SwiftStatistics;
import johnwick771981.smart.swift.stats.SwiftSubscriberStats;

import java.nio.ByteBuffer;

import java.util.logging.Logger;

public abstract class NetworkChannel
{
    /**
     * How we respond to incoming messages.
     */
    private class MessageCallback implements SwiftMessage.Callback
    {
        @Override
        public void gotData(ByteBuffer buf)
        {
            // Lookup the SubscriberChannel associated with this NetworkChannel.
            SubscriberChannel channel = (SubscriberChannel)
                myReceivingChannelRegistry.getRegisteredChannel(NetworkChannel.this);

            if (channel != null) {
                // Deliver this non-durable data message.
                mySwiftReceiveCallback.onReceiveData(
                    channel.getNamespace(), buf);

                mySwiftSubscriberStats.incrementDataMsgsReceived();
            }
            else {
                // We don't expect to receive any messages for which there is
                // no associated SubscriberChannel.
                LOG.warning("Received a message of type: "
                            + SwiftMessage.Data.class.getName()
                            + " over channel with ID : " + myId
                            + " which has no associated SubscriberChannel.");
            }
        }

        @Override
        public void gotRequest(ByteBuffer buf, RequestToken token)
        {
            // Lookup the PublisherChannel associated with this NetworkChannel.
            PublisherChannel channel = (PublisherChannel)
                myReceivingChannelRegistry
                    .getRegisteredChannel(NetworkChannel.this);

            if (channel != null) {
                // Deliver this request message.
                mySwiftReceiveCallback.onReceiveRequest(
                    channel.getNamespace(),
                    token,
                    buf
                );

                if (token != null) {
                    mySwiftPublisherStats.incrementRequestMsgsReceived();
                }
                else {
                    mySwiftPublisherStats.incrementWriteMsgsReceived();
                }
            }
            else {
                // We don't expect to receive any requests for which there is
                // no associated PublisherChannel.
                LOG.warning("Received a message of type: "
                            + SwiftMessage.Request.class.getName()
                            + " over channel with ID : " + myId
                            + " which has no associated PublisherChannel.");
            }
        }

        @Override
        public void gotResponse(ByteBuffer buf, RequestToken requestToken)
        {
            //
            // There would't be any SubscriberChannel associated with
            // response channel. So, if the received message is a
            // response, we directly pass it to the SwiftReceiveCallback,
            // without setting the channel information in this message.
            //
            mySwiftReceiveCallback.onReceiveResponse(
                requestToken, buf);

            mySwiftSubscriberStats.incrementResponseMsgsReceived();
        }

        @Override
        public void gotMessageForDurableChannel(SwiftMessage msg)
        {
            // If there is a version mismatch in the message, then we
            // simply return.
            if (msg == null) {
                return;
            }

            // Lookup the NamedChannel associated with this NetworkChannel.
            NamedChannel channel =
                myReceivingChannelRegistry
                    .getRegisteredChannel(NetworkChannel.this);

            if (channel != null) {
                // Make sure that the channel is durable, else
                // log a warning and drop the message.
                if (channel.isDurable()) {
                    msg.setChannel(channel);
                    myDispatcher.put(msg);
                }
                else {
                    LOG.warning("Received a durable message of type: "
                                + msg.getClass().getName()
                                + " for namespace " + channel.getNamespace()
                                + " which is not configured to be durable.");
                }
            }
            else if (msg instanceof SwiftMessage.DurableResponse) {
                //
                // Note that there is no NamedChannel associated with
                // the response channel, so we do not set any channel
                // for DurableResponse messages. But we still want to
                // put these messages into the EventDispatcher so that
                // it is processed by SwiftClient.
                //
                myDispatcher.put(msg);
            }
            else {
                // We don't expect to receive any messages for which there is
                // no associated NamedChannel.
                LOG.warning("Received a message of type: "
                            + msg.getClass().getName()
                            + " over channel with ID : " + myId
                            + " which has no associated NamedChannel.");
            }
        }

        @Override
        public void gotGenericSwiftMessage(SwiftMessage msg)
        {
            // Lookup the NamedChannel associated with this NetworkChannel.
            NamedChannel channel =
                myReceivingChannelRegistry
                    .getRegisteredChannel(NetworkChannel.this);

            if (channel != null) {
                msg.setChannel(channel);
                myDispatcher.put(msg);
            }
            else {
                // We don't expect to receive any messages for which there is
                // no associated SubscriberChannel.
                LOG.warning("Received a message of type: "
                            + msg.getClass().getName()
                            + " over channel with ID : " + myId
                            + " which has no associated SubscriberChannel.");
            }
        }
    }

    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(NetworkChannel.class);

    /**
     * Registry which maintains the mapping from NetworkChannel to the
     * corresponding NamedChannel which is registered to receive messages
     * arrived on that NetworkChannel.
     */
    private final ReceivingChannelRegistry myReceivingChannelRegistry;

    /**
     * Used to process incoming messages.
     */
    private final MessageCallback myMessageCallback = new MessageCallback();

    /**
     * This channel's ID. Only channels with the same ID can communicate
     * with one another, and a channel with no ID cannot send or receive
     * messages.
     */
    private ChannelId myId;

    /**
     * Any messages received from Resolver are dispatched to this
     * EventDispatcher.
     */
    private final EventDispatcher myDispatcher;

    /**
     * The underlying networking implementation that allows the channel
     * to send and receive messages.
     */
    private final NetworkLayer myNetworkLayer;

    /**
     * True if the channel is set up for sending.
     */
    private boolean myIsSending = false;

    /**
     * True if the channel is set up for receiving.
     */
    private boolean myIsReceiving = false;

    /**
     * Callback that processes data, request and response messages.
     */
    private SwiftReceiveCallback mySwiftReceiveCallback;

    /**
     * SwiftStatistics instance to collect Swift related stats.
     */
    private final SwiftStatistics mySwiftStatistics;

    /**
     * SwiftPublisherStats instance to count all the swift publisher stats.
     */
    private final SwiftPublisherStats mySwiftPublisherStats;

    /**
     * SwiftSubscriberStats instance to count all the swift subscriber stats.
     */
    private final SwiftSubscriberStats mySwiftSubscriberStats;

    /**
     * Constructor.
     *
     * @param networkLayer The underlying networking implementation that
     *                     allows this channel to send and receive messages.
     * @param eventDispatcher The EventDispatcher to which messages received
     *                        are dispatched.
     * @param receivingChannelRegistry The ReceivingChannelRegistry which is
     *                                 used to maintain a mapping from the
     *                                 NetworkChannel to NamedChannel.
     * @param clientId The ClientId of the SwiftClient using this Channel.
     */
    protected NetworkChannel(NetworkLayer networkLayer,
                             EventDispatcher eventDispatcher,
                             ReceivingChannelRegistry receivingChannelRegistry,
                             ClientId clientId)
    {
        myNetworkLayer    = networkLayer;
        myDispatcher = eventDispatcher;
        myReceivingChannelRegistry = receivingChannelRegistry;

        mySwiftStatistics = SwiftStatistics.getInstance(clientId);

        mySwiftPublisherStats =
            mySwiftStatistics.getTotalSwiftPublisherStats();

        mySwiftSubscriberStats =
            mySwiftStatistics.getTotalSwiftSubscriberStats();
    }

    /**
     * @return The ChannelId associated with this NetworkChannel
     */
    public ChannelId getId()
    {
        return myId;
    }

    /**
     * @param id The ChannelId to assign to this NetworkChannel
     */
    public void setId(ChannelId id)
    {
        myId = id;
    }

    /**
     * Enables this channel for sending.
     */
    public void startSending()
    {
        if (myIsSending) {
            throw new IllegalStateException(
                "Attempt to start channel with ChannelId " + getId()
                + " which was already started.");
        }

        if (myId == null) {
            throw new IllegalStateException(
                "Cannot start the channel before ChannelId is assigned.");
        }

        myIsSending = true;
    }

    /**
     * Stops this channel from sending.
     */
    public void stopSending()
    {
        myIsSending = false;
    }

    /**
     * Sends a message on this channel. The actual send should
     * be implemented in a subclass that implements a specific
     * transport type.
     *
     * @param msg The message to send.
     */
    public void send(SwiftMessage msg)
    {
        if (!myIsSending) {
            throw new IllegalStateException(
                "Cannot send over channel with Id " + getId()
                + " since it is not started yet.");
        }
    }

    /**
     * Sends a message on this channel to one recipient only.
     * The actual send should be implemented in a subclass that
     * implements a specific transport type.
     *
     * @param recipient The ID of the application to send the message to
     * @param msg The message to send.
     */
    public void send(ClientId recipient, SwiftMessage msg)
    {
        if (!myIsSending) {
            throw new IllegalStateException(
                "Cannot send over channel with Id " + getId()
                + " since it is not started yet.");
        }
    }

    /**
     * Enables this channel for receiving and registers this NetworkChannel
     * with the NetworkLayer to receive the data messages.
     *
     * <p>Note that this should only be invoked from input channels which
     * expect to receive data messages.
     *
     * @param receiveCb The callback that processes data, request and response
     *                  messages received.
     */
    public void startReceiving(SwiftReceiveCallback receiveCb)
    {
        setReceiving(true);
        setReceiveCallback(receiveCb);
        myNetworkLayer.registerSubscriberChannel(myId, this);
    }

    /**
     * Enable/disable receiving on this channel.
     */
    protected final void setReceiving(boolean shouldReceive)
    {
        // If we are setting this channel to receive, make sure that it's
        // not already receiving and also channel has a non-null ChannelId.
        if (shouldReceive) {

            if (myIsReceiving) {
                throw new IllegalStateException(
                    "Attempt to start channel with Id " + getId()
                    + " which was already started.");
            }

            if (myId == null) {
                throw new IllegalStateException(
                    "Cannot start the channel before ChannelId is assigned.");
            }
        }

        myIsReceiving = shouldReceive;
    }

    /**
     * Sets the SwiftReceiveCallback which processes the data, request
     * and response messages.
     */
    protected final void setReceiveCallback(SwiftReceiveCallback callback)
    {
        mySwiftReceiveCallback = callback;
    }

    /**
     * Stops this channel from receiving.
     *
     * <p>Note that this should only be invoked from input channels which
     * expect to receive data messages.
     */
    public void stopReceiving()
    {
        myNetworkLayer.unregisterSubscriberChannel(this);

        setReceiving(false);
    }

    /**
     * The type of data on the channel.
     */
    public abstract NamedChannelDatabase.TransportType transportType();

    /**
     * Returns true if this channel is being used for sending messages.
     */
    protected final boolean isSending()
    {
        return myIsSending;
    }

    /**
     * Returns true if this channel is being used for receiving messages.
     */
    protected final boolean isReceiving()
    {
        return myIsReceiving;
    }

    /**
     * Returns the underlying NetworkLayer of this NetworkChannel.
     */
    protected final NetworkLayer getNetworkLayer()
    {
        return myNetworkLayer;
    }

    /**
     * This is called by the NetworkLayer when a message arrives for
     * this channel. Not to be called by the user.
     *
     * @param messageType The type of SwiftMessage arrived.
     * @param buffer The bytes that just received.
     * @param authenticatedUser The authenticated user who sent the request.
     */
    void receive(SwiftMessage.MessageType messageType,
                 ByteBuffer buffer,
                 String authenticatedUser)
    {
        if (!myIsReceiving) {
            //
            // We do not really expect to receive any messages when
            // myIsReceiving is disabled. However, sometimes it is observed
            // that the NetworkLayer delivers a message when EventDispatcher
            // thread is in the middle of stopping a channel. For now, we
            // ignore any such messages and continue.
            //
            LOG.warning("Ignoring message of type " + messageType
                        + " received on the channel with ID: " + myId
                        + " since receiving is disabled on this channel.");
            return;
        }

        // Note that some SwiftMessage subclasses may retain
        // a pointer to this buffer.
        SwiftMessage.readAndCallback(messageType,
                                     buffer,
                                     myMessageCallback,
                                     authenticatedUser);
    }
}
