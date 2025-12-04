

package johnwick771981.smart.swift;

import johnwick771981.common.io.Encodings;
import johnwick771981.common.util.Numerics;
import johnwick771981.common.util.SwappingListSpinLockPool;

import johnwick771981.smart.registry.NamespaceRegistrationStatus;
import johnwick771981.smart.swift.NamedChannelDatabase.TransportType;
import johnwick771981.smart.swift.Resolver.NamespaceInfo;
import johnwick771981.smart.swift.event.NamespaceRegistrationAction;
import johnwick771981.smart.swift.stats.SwiftPublisherStats;
import johnwick771981.smart.swift.stats.SwiftReceiverSessionStats;
import johnwick771981.smart.swift.stats.SwiftSourceSessionStats;
import johnwick771981.smart.swift.stats.SwiftSubscriberStats;

import java.io.IOException;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;

import java.nio.ByteBuffer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * This class contains all the message types used in SWIFT.
 * The Messages are just POD-style classes with getters and setters
 * and functions to write them to ByteBuffers and read them back.
 */
public abstract class SwiftMessage
{
    /**
     * Constants used to write boolean flags as a byte in SwiftMessages.
     */
    private static final byte TRUE  = (byte) 0;
    private static final byte FALSE = (byte) 1;
    /**
     * Useful for deserialization.
     */
    private static final ThreadLocal<StringBuilder> ourStringBuilder =
        new ThreadLocal<StringBuilder>() {
            @Override
            public StringBuilder initialValue()
            {
                return new StringBuilder();
            }
        };

    /**
     * ThreadLocal byte array useful for deserialization. We use this
     * to eliminate the garbage generated while reading InetAddress.
     */
    private static final ThreadLocal<byte[]> ourAddressBytes =
        new ThreadLocal<byte[]>() {
            @Override
            public byte[] initialValue()
            {
                return new byte[4];
            }
        };

    /**
     * MessageType enum indicating the type of SWIFT message.
     */
    public static enum MessageType
    {
        UNSUBSCRIBE_REGEX           ((byte) 0),
        NOTIFY_PUBLISH              ((byte) 1),
        DISCONNECT                  ((byte) 2),
        REQUEST                     ((byte) 3),
        NOTIFY_PEER_DISCONNECTED_FROM_RESOLVER ((byte) 4),
        REGISTER_DOMAIN_RESOLVER    ((byte) 5),
        NOTIFY_PEER_TIMEOUT_WITH_RESOLVER      ((byte) 6),
        NOTIFY_UNSUBSCRIBE          ((byte) 7),
        CLIENT_HEARTBEAT            ((byte) 8),
        UNPUBLISH                   ((byte) 9),
        DUPLICATE_DR                ((byte) 10),
        NOTIFY_SUBSCRIBE            ((byte) 11),
        SERVER_HEARTBEAT            ((byte) 12),
        NOTIFY_TCP_CONNECTION_FAILURE           ((byte) 13),
        NOTIFY_UNPUBLISH            ((byte) 14),
        SUBSCRIBE                   ((byte) 15),
        UNSUBSCRIBE                 ((byte) 16),
        CR_CONNECT                  ((byte) 17),
        DATA                        ((byte) 18),
        RESPONSE                    ((byte) 19),
        CR_PRESENCE                 ((byte) 20),
        SUBSCRIBE_REGEX             ((byte) 21),
        CLIENT_REGISTERED           ((byte) 22),
        DURABLE_DATA                ((byte) 23),
        NOTIFY_MCAST_PUBLISH_REJECTED  ((byte) 24),
        SOURCE_CHANNEL_ID           ((byte) 25),
        PUBLISH                     ((byte) 26),
        RECEIVER_CHANNEL_ID         ((byte) 27),
        REGEX_CHANNEL_ID            ((byte) 28),
        LOCATE_PUBLISHER            ((byte) 29),
        WRITE                       ((byte) 30),
        CLIENT_VERSION_MISMATCH     ((byte) 31),
        DURABLE_PUBLISH_REQUEST     ((byte) 33),
        DURABLE_UNPUBLISH_REQUEST   ((byte) 34),
        DURABLE_PUBLISH_RESPONSE    ((byte) 35),
        PUBLISHER_REGISTRATION_STATUS   ((byte) 36),
        HEARTBEAT                   ((byte) 37),
        RETRANSMISSION_REQUEST      ((byte) 38),
        RETRANSMISSION_FAILED_RESPONSE  ((byte) 39),
        RETRANSMISSION_RESPONSE         ((byte) 40),
        TRANSMISSION_ACK                ((byte) 41),
        SNAPSHOT_LOCATION_SERVER_INFO   ((byte) 42),
        NOTIFY_SNAPSHOT_LOCATION_SERVER_INFO   ((byte) 43),
        DURABLE_REQUEST             ((byte) 44),
        DURABLE_WRITE               ((byte) 45),
        DURABLE_RESPONSE            ((byte) 46),
        CLIENT_STATS                ((byte) 47),
        RESOLVER_STATS              ((byte) 48);

        /**
         * Maximum value of type id we use in our MessageType. Note that
         * this should be updated whenever a new MessageType is added.
         */
        private static final byte MAX_TYPE_ID = 48;

        /**
         * The serialized form of the MessageType object.
         */
        private final byte serialForm;

        /**
         * Array containing all the MessageTypes indexed on their
         * serialized form.
         */
        private static final MessageType[] myMessageTypes =
            new MessageType[MAX_TYPE_ID + 1];

        static {
            for (MessageType type : MessageType.values()) {
                myMessageTypes[type.toSerialForm()] = type;
            }
        }

        /**
         * Constructor.
         *
         * @param type Byte indicating the serial form of MessageType.
         */
        private MessageType(byte type)
        {
            serialForm = type;
        }

        /**
         * Returns the MessageType by converting the serialized (byte) form
         * to the corresponding MessageType object.
         *
         * @throws IllegalArgumentException if it cannot convert the
         *         serialized form to a valid MessageType.
         */
        public static MessageType fromSerialForm(byte type)
        {
            MessageType msgType = myMessageTypes[type];

            if (msgType == null) {
                throw new IllegalArgumentException(
                    "Cannot determine the MessageType for the type id : "
                    + (int) type);
            }

            return msgType;
        }

        /**
         * Returns the serialized byte form of this MessageType.
         */
        public byte toSerialForm()
        {
            return serialForm;
        }
    }

    /**
     * The channel on which this SWIFT message is received.
     */
    private NamedChannel myChannel;

    /**
     * Returns the channel associated with this message.
     */
    public NamedChannel getChannel()
    {
        return myChannel;
    }

    /**
     * Sets the given channel as the channel for this message.
     *
     * @param channel The channel that has to be associated with the message.
     */
    public void setChannel(NamedChannel channel)
    {
        myChannel = channel;
    }

    /**
     * This is the buffer of data we received over the network.
     * For many types of messages, this may be null, indicating that
     * we did not store any such data.
     */
    public ByteBuffer getBuffer()
    {
        return null;
    }

    /**
     * Returns the MessageType of SWIFT message included in the given buffer.
     *
     * @param buf The buffer that has to be read to know the message type.
     */
    public static MessageType getMessageType(ByteBuffer buf)
    {
        return MessageType.fromSerialForm(buf.get());
    }

    /**
     * Interface that one can use to process incoming messages.
     * The purpose of this interface is so that we can avoid actually
     * creating SwiftMessage objects when we read certain types of messages
     * (like Data messages) -- we can instead send the fields we parse
     * from the message directly to the relevant listeners, without
     * enclosing them in a SwiftMessage object.
     */
    public interface Callback
    {
        /**
         * Called when we receive a Request message.
         *
         * @param buf   The data content of the incoming request.
         * @param token The RequestToken that's associated with the Request.
         */
        public void gotRequest(ByteBuffer buf, RequestToken token);

        /**
         * Called when we receive a Data message.
         *
         * @param buf The data content we received.
         */
        public void gotData(ByteBuffer buf);

        /**
         * Called when we receive a Response message.
         *
         * @param buf          The data content of the response.
         * @param requestToken The RequestToken associated with the request.
         */
        public void gotResponse(ByteBuffer buf, RequestToken requestToken);

        /**
         * Called when we receive a message for a durable channel.
         *
         * @param msg The SwiftMessage received.
         */
        public void gotMessageForDurableChannel(SwiftMessage msg);

        /**
         * Called when we receive a message which is not one of the
         * ones we currently handle specially, like Data/Response/Request.
         *
         * @param msg The SwiftMessage that we created from the incoming data.
         */
        public void gotGenericSwiftMessage(SwiftMessage msg);
    }

    /**
     * Parse the incoming data and callback with an appropriate SwiftMessage
     * based on the given {@link MessageType}.
     *
     * @param msgType The {@link MessageType} which has to be read from the
     *                given buffer.
     * @param buf     The buffer from which the SWIFT message has to be read.
     * @param cb      The callback we inform about the parsed contents of the
     *                given buffer.
     * @param authenticatedUser The authenticated user who sent the request.
     * @throws        IllegalArgumentException if the given MessageType is
     *                unknown.
     */
    public static void readAndCallback(MessageType msgType,
                                       ByteBuffer buf,
                                       Callback cb,
                                       String authenticatedUser)
    {
        switch (msgType) {
        case CR_CONNECT:
            cb.gotGenericSwiftMessage(CRConnect.initFromBuf(buf));
            break;
        case DISCONNECT:
            cb.gotGenericSwiftMessage(Disconnect.initFromBuf(buf));
            break;
        case PUBLISH:
            cb.gotGenericSwiftMessage(Publish.initFromBuf(buf));
            break;
        case UNPUBLISH:
            cb.gotGenericSwiftMessage(Unpublish.initFromBuf(buf));
            break;
        case SUBSCRIBE:
            cb.gotGenericSwiftMessage(Subscribe.initFromBuf(buf));
            break;
        case LOCATE_PUBLISHER:
            cb.gotGenericSwiftMessage(LocatePublisher.initFromBuf(buf));
            break;
        case UNSUBSCRIBE:
            cb.gotGenericSwiftMessage(Unsubscribe.initFromBuf(buf));
            break;
        case REGISTER_DOMAIN_RESOLVER:
            cb.gotGenericSwiftMessage(RegisterDomainResolver.initFromBuf(buf));
            break;
        case SUBSCRIBE_REGEX:
            cb.gotGenericSwiftMessage(SubscribeRegex.initFromBuf(buf));
            break;
        case CLIENT_REGISTERED:
            cb.gotGenericSwiftMessage(ClientRegistered.initFromBuf(buf));
            break;
        case UNSUBSCRIBE_REGEX:
            cb.gotGenericSwiftMessage(UnsubscribeRegex.initFromBuf(buf));
            break;
        case NOTIFY_PUBLISH:
            cb.gotGenericSwiftMessage(NotifyPublish.initFromBuf(buf));
            break;
        case NOTIFY_SUBSCRIBE:
            cb.gotGenericSwiftMessage(NotifySubscribe.initFromBuf(buf));
            break;
        case NOTIFY_UNPUBLISH:
            cb.gotGenericSwiftMessage(NotifyUnpublish.initFromBuf(buf));
            break;
        case NOTIFY_UNSUBSCRIBE:
            cb.gotGenericSwiftMessage(NotifyUnsubscribe.initFromBuf(buf));
            break;
        case NOTIFY_MCAST_PUBLISH_REJECTED:
            cb.gotGenericSwiftMessage(NotifyMulticastPublishRejected.initFromBuf(buf));
            break;
        case SOURCE_CHANNEL_ID:
            cb.gotGenericSwiftMessage(SourceChannelId.initFromBuf(buf));
            break;
        case RECEIVER_CHANNEL_ID:
            cb.gotGenericSwiftMessage(ReceiverChannelId.initFromBuf(buf));
            break;
        case REGEX_CHANNEL_ID:
            cb.gotGenericSwiftMessage(RegexChannelId.initFromBuf(buf));
            break;
        case DATA:
            Data.callbackFromBuf(buf, cb);
            break;
        case REQUEST:
            Request.callbackFromBuf(buf, cb);
            break;
        case WRITE:
            Write.callbackFromBuf(buf, cb);
            break;
        case RESPONSE:
            Response.callbackFromBuf(buf, cb);
            break;
        case DURABLE_REQUEST:
            cb.gotMessageForDurableChannel(
                DurableRequest.initFromBuf(buf, authenticatedUser));
            break;
        case DURABLE_WRITE:
            cb.gotMessageForDurableChannel(
                DurableWrite.initFromBuf(buf, authenticatedUser));
            break;
        case DURABLE_RESPONSE:
            cb.gotMessageForDurableChannel(DurableResponse.initFromBuf(buf));
            break;
        case CLIENT_HEARTBEAT:
            cb.gotGenericSwiftMessage(ClientHeartbeat.initFromBuf(buf));
            break;
        case SERVER_HEARTBEAT:
            cb.gotGenericSwiftMessage(ServerHeartbeat.initFromBuf(buf));
            break;
        case CR_PRESENCE:
            cb.gotGenericSwiftMessage(CRPresence.initFromBuf(buf));
            break;
        case DUPLICATE_DR:
            cb.gotGenericSwiftMessage(DuplicateDR.initFromBuf(buf));
            break;
        case NOTIFY_TCP_CONNECTION_FAILURE:
            cb.gotGenericSwiftMessage(NotifyTcpConnectionFailure.initFromBuf(buf));
            break;
        case NOTIFY_PEER_DISCONNECTED_FROM_RESOLVER:
            cb.gotGenericSwiftMessage(NotifyPeerDisconnectedFromResolver.initFromBuf(buf));
            break;
        case NOTIFY_PEER_TIMEOUT_WITH_RESOLVER:
            cb.gotGenericSwiftMessage(NotifyPeerTimeoutWithResolver.initFromBuf(buf));
            break;
        case CLIENT_VERSION_MISMATCH:
            cb.gotGenericSwiftMessage(ClientVersionMismatch.initFromBuf(buf));
            break;
        case DURABLE_DATA:
            cb.gotMessageForDurableChannel(DurableData.initFromBuf(buf));
            break;
        case DURABLE_PUBLISH_REQUEST:
            cb.gotGenericSwiftMessage(DurablePublishRequest.initFromBuf(buf));
            break;
        case DURABLE_UNPUBLISH_REQUEST:
            cb.gotGenericSwiftMessage(DurableUnpublishRequest.initFromBuf(buf));
            break;
        case DURABLE_PUBLISH_RESPONSE:
            cb.gotGenericSwiftMessage(DurablePublishResponse.initFromBuf(buf));
            break;
        case RETRANSMISSION_REQUEST:
            cb.gotMessageForDurableChannel(RetransmissionRequest.initFromBuf(buf));
            break;
        case RETRANSMISSION_FAILED_RESPONSE:
            cb.gotMessageForDurableChannel(RetransmissionFailedResponse.initFromBuf(buf));
            break;
        case RETRANSMISSION_RESPONSE:
            cb.gotMessageForDurableChannel(RetransmissionResponse.initFromBuf(buf));
            break;
        case HEARTBEAT:
            cb.gotMessageForDurableChannel(Heartbeat.initFromBuf(buf));
            break;
        case TRANSMISSION_ACK:
            cb.gotMessageForDurableChannel(TransmissionAck.initFromBuf(buf));
            break;
        case PUBLISHER_REGISTRATION_STATUS:
            cb.gotGenericSwiftMessage(PublisherRegistrationStatus.initFromBuf(buf));
            break;
        case SNAPSHOT_LOCATION_SERVER_INFO:
            cb.gotGenericSwiftMessage(SnapshotLocationServerInfo.initFromBuf(buf));
            break;
        case NOTIFY_SNAPSHOT_LOCATION_SERVER_INFO:
            cb.gotGenericSwiftMessage(NotifySnapshotLocationServerInfo.initFromBuf(buf));
            break;
        case CLIENT_STATS:
            cb.gotGenericSwiftMessage(ClientStats.initFromBuf(buf));
            break;
        case RESOLVER_STATS:
            cb.gotGenericSwiftMessage(ResolverStats.initFromBuf(buf));
            break;
        default:
            throw new IllegalArgumentException(
                "Unknown message type with type id : "
                + msgType.toSerialForm());
        }
    }

    /**
     * Write the serialized form of this SwiftMessage to the
     * provided buffer.
     *
     * @param buf ByteBuffer to write the message to.
     */
    public abstract void write(ByteBuffer buf);

    /**
     * Returns the complete length of this SWIFT message including
     * the data if any.
     */
    public abstract int getSerializedLength();

    /**
     * Return the object to a pool when we're done with it.
     * Note that not all objects are necessarily pooled.
     */
    public void releaseInstance()
    {
        // By default, we do nothing.
    }

    public static class UnsubscribeRegex extends SwiftMessage
    {
        private final ClientId myClientId;
        private final String myRegex;

        public UnsubscribeRegex(ClientId clientId, String regex)
        {
            myClientId = clientId;
            myRegex    = regex;
        }

        private static UnsubscribeRegex initFromBuf(ByteBuffer buf)
        {
            ClientId clientId = ClientId.read(buf);
            String   regex    = bufferToString(buf);
            return new UnsubscribeRegex(clientId, regex);
        }

        public ClientId getClientId()
        {
            return myClientId;
        }

        public String getRegex()
        {
            return myRegex;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.UNSUBSCRIBE_REGEX.toSerialForm());
            myClientId.write(buf);
            stringToBuffer(myRegex, buf);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength() +
                   serializedStringLength(myRegex);
        }
    }

    public static class NotifyPublish extends SwiftMessage
    {
        private final ClientId myClientId;
        private final String myNamespace;

        public NotifyPublish(ClientId clientId, String namespace)
        {
            myClientId  = clientId;
            myNamespace = namespace;
        }

        private static NotifyPublish initFromBuf(ByteBuffer buf)
        {
            ClientId clientId  = ClientId.read(buf);
            String   namespace = bufferToString(buf);
            return new NotifyPublish(clientId, namespace);
        }

        public ClientId getClientId()
        {
            return myClientId;
        }

        public String getNamespace()
        {
            return myNamespace;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.NOTIFY_PUBLISH.toSerialForm());
            myClientId.write(buf);
            stringToBuffer(myNamespace, buf);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength() +
                   serializedStringLength(myNamespace);
        }
    }

    /**
     * Message sent by resolver to publisher to indicate that
     * it can start publishing on the corresponding namespace.
     */
    public static class SourceChannelId extends SwiftMessage
    {
        /**
         * The published namespace.
         */
        private final String myNamespace;

        /**
         * ChannelId corresponding to the published namespace.
         */
        private final ChannelId myChannelId;

        /**
         * Constructor.
         *
         * @param namespace The published namespace.
         * @param channelId ChannelId corresponding to the published namespace.
         */
        public SourceChannelId(String namespace, ChannelId channelId)
        {
            myNamespace = namespace;
            myChannelId = channelId;
        }

        /**
         * Reads a SourceChannelId message from the given ByteBuffer.
         *
         * @param buf ByteBuffer to read the message from.
         * @return SourceChannelId messages read from the given ByteBuffer.
         */
        private static SourceChannelId initFromBuf(ByteBuffer buf)
        {
            String    namespace = bufferToString(buf);
            ChannelId channelId = ChannelId.read(buf);
            return new SourceChannelId(namespace, channelId);
        }

        /**
         * Returns the published namespace.
         */
        public String getNamespace()
        {
            return myNamespace;
        }

        /**
         * Returns the ChannelId corresponding to the published namespace.
         */
        public ChannelId getChannelId()
        {
            return myChannelId;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.SOURCE_CHANNEL_ID.toSerialForm());
            stringToBuffer(myNamespace, buf);
            myChannelId.write(buf);
        }

        /**
         * Returns the length of this message in serialized form.
         */
        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   serializedStringLength(myNamespace) +
                   myChannelId.getSerializedLength();
        }
    }

    /**
     * Message sent by the subscriber to the publisher on the corresponding
     * namespace expecting a response back from the publisher. This message
     * includes the RequestToken which should be included in the response sent.
     */
    public static class Request extends SwiftMessage
    {
        /**
         * Pool of Request messages.
         */
        private static final SwappingListSpinLockPool<Request> ourPool =
            new SwappingListSpinLockPool<SwiftMessage.Request>(1000, 1) {

                @Override
                protected Request newInstance()
                {
                    return new Request();
                }

                @Override
                protected void prepareForReuse(Request t)
                {
                    t.setBuffer(null);
                    t.setRequestToken(null);
                }
            };

        /**
         * The <code>RequestToken</code> included in the request.
         */
        private RequestToken myRequestToken;

        /**
         * Actual data included in the request.
         */
        private ByteBuffer   myBuffer;

        /**
         * Get a request message from our pool of requests.
         *
         * @param buf The data content of the request.
         * @param requestToken RequestToken of this request.
         * @return A new Request message with the given token and data.
         */
        public static Request getInstance(ByteBuffer buf, RequestToken requestToken)
        {
            Request request = ourPool.getInstance();
            request.setBuffer(buf);
            request.setRequestToken(requestToken);
            return request;
        }

        /**
         * Return the Request message to the pool when we are done with it.
         */
        @Override
        public void releaseInstance()
        {
            ourPool.releaseInstance(this);
        }

        /**
         * Reads the RequestToken and calls back with the given data buffer.
         *
         * @param buf The ByteBuffer containing the actual data.
         * @param cb The callback that should be invoked with the received
         *           request.
         */
        private static void callbackFromBuf(ByteBuffer buf, Callback cb)
        {
            RequestToken token = RequestToken.read(buf);

            cb.gotRequest(buf, token);
        }

        /**
         * Get the RequestToken associated with this request message.
         */
        public RequestToken getRequestToken()
        {
            return myRequestToken;
        }

        /**
         * Sets the given RequestToken as the token for this request message.
         *
         * @param requestToken The request token to be set to this Request.
         */
        private void setRequestToken(RequestToken requestToken)
        {
            myRequestToken = requestToken;
        }

        /**
         * Write this Request message into the given buffer.
         *
         * @param buf The ByteBuffer into which we write this Request.
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.REQUEST.toSerialForm());
            myRequestToken.write(buf);
        }

        /**
         * Returns the size of the request message including the actual data.
         */
        @Override
        public int getSerializedLength()
        {
            return getSerializedLengthWithoutBuffer(myRequestToken)
                   + getBuffer().remaining();
        }

        /**
         * The size of the message, in bytes, without the actual data
         * in the buffer.
         *
         * @param token This is the token that we will be putting into
         *              the message.
         */
        public static int getSerializedLengthWithoutBuffer(RequestToken token)
        {
            return 1 + // message type
                   token.getSerializedLength();
        }

        /**
         * Returns the the data buffer of this request message.
         */
        @Override
        public ByteBuffer getBuffer()
        {
            return myBuffer;
        }

        /**
         * Set the given buffer as the data of this request message.
         *
         * @param buf The buffer which has to be set as data.
         */
        private void setBuffer(ByteBuffer buf)
        {
            myBuffer = buf;
        }
    }

    /**
     * A Heartbeat is sent on a namespace to indicate that the publisher is
     * still alive. These messages are sent only for durable namespaces for
     * which heartbeats have been enabled. These messages include a field
     * indicating the most recent sequence number published on the namespace
     * so that clients can use them to determine whether messages have been
     * missed, etc.
     *
     * <p>Heartbeats also include the heart rate (in milliseconds), which
     * indicates to the client how much time will elapse before the next
     * heartbeat will be published on the namespace.  They also include a
     * timestamp which can be used to determine the age of the heartbeat,
     * in case the messaging layer delays heartbeats.  Users of the latter
     * should be careful to recognize that clock skew between the publisher
     * and receiver may cause unexpected results.
     */
    public static class Heartbeat extends SwiftMessage
    {
        /**
         * The current heart rate (in milliseconds) in use.
         */
        private final long myHeartRate;

        /**
         * The last message number published on a namespace.
         */
        private final int myMessageNum;

        /**
         * The time at which this heartbeat was created, in ms since epoch.
         */
        private final long myCreationTimeMs;

        /**
         * Constructor.
         */
        public Heartbeat(long heartRate,
                         int messageNum,
                         long creationTimeMs)
        {
            myHeartRate      = heartRate;
            myMessageNum     = messageNum;
            myCreationTimeMs = creationTimeMs;
        }

        /**
         * Get current heart rate (time between heartbeats) in milliseconds.
         */
        public long getHeartRate()
        {
            return myHeartRate;
        }

        /**
         * Get last message number published on a namespace.
         */
        public int getLastPublishedMessageNum()
        {
            return myMessageNum;
        }

        /**
         * Get time (in milliseconds since epoch) when this heartbeat
         * was created.
         *
         * <p>Beware of clock skew between publisher and receiver!
         */
        public long getCreationTimeMs()
        {
            return myCreationTimeMs;
        }

        /**
         * Reads a Heartbeat message from the given buffer.
         */
        private static Heartbeat initFromBuf(ByteBuffer buf)
        {
            long heartRate      = buf.getLong();
            int messageNum      = buf.getInt();
            long creationTimeMs = buf.getLong();
            return new Heartbeat(heartRate, messageNum, creationTimeMs);
        }

        /**
         * Write this Heartbeat message into the given buffer.
         *
         * @param buf The ByteBuffer into which we write this message.
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.HEARTBEAT.toSerialForm());
            buf.putLong(myHeartRate);
            buf.putInt(myMessageNum);
            buf.putLong(myCreationTimeMs);
        }

        /**
         * Returns the size of the request message including the actual data.
         */
        @Override
        public int getSerializedLength()
        {
            return 1 +  // class  id
                8 +  // heart rate
                4 +  // message num
                8;   // creation time
        }
    }

    /**
     * A RetransmissionRequest is sent to the publisher when subscriber
     * requests to resend a set of messages.
     */
    public static class RetransmissionRequest extends SwiftMessage
    {
        /**
         * Pool of RetransmissionRequest messages.
         */
        private static final SwappingListSpinLockPool<RetransmissionRequest> ourPool =
            new SwappingListSpinLockPool<RetransmissionRequest>(1000, 1) {

                @Override
                protected RetransmissionRequest newInstance()
                {
                    return new RetransmissionRequest();
                }

                @Override
                protected void prepareForReuse(RetransmissionRequest t)
                {
                    t.setRequestingClient(null);
                    t.setSessionKey(SessionKey.NULL);
                    t.setStartMsgNum(MessageNum.NULL);
                    t.setEndMsgNum(MessageNum.NULL);
                }
            };

        /**
         * <code>ClientId</code> of the client which is asking for
         * retransmissions. This is used by the publisher to respond
         * back to the client.
         */
        private ClientId myRequestingClient;

        /**
         * Current session key.
         */
        private int mySessionKey;

        /**
         * The message number where the gap starts (lowest/earliest).
         */
        private int myStartMsgNum;

        /**
         * The message number where the gap ends
         * (highest/last, inclusive).
         */
        private int myEndMsgNum;

        /**
         * Get a RetransmissionRequest message from our pool of requests.
         */
        public static RetransmissionRequest getInstance(
            ClientId requestingClient, int sessionKey,
            int startMsgNum, int endMsgNum)
        {
            RetransmissionRequest request = ourPool.getInstance();

            request.setRequestingClient(requestingClient);
            request.setSessionKey(sessionKey);
            request.setStartMsgNum(startMsgNum);
            request.setEndMsgNum(endMsgNum);
            return request;
        }

        /**
         * Return the Request message to the pool when we are done with it.
         */
        @Override
        public void releaseInstance()
        {
            ourPool.releaseInstance(this);
        }

        /**
         * Reads a RetransmissionRequest message from the given buffer.
         */
        private static RetransmissionRequest initFromBuf(ByteBuffer buf)
        {
            ClientId client = ClientId.read(buf);
            int sessionKey  = readUnsignedByte(buf);
            int startMsgNum  = buf.getInt();
            int endMsgNum    = buf.getInt();
            return getInstance(client, sessionKey,
                               startMsgNum, endMsgNum);
        }

        /**
         * Gets the <code>ClientId</code> of the subscriber which is
         * requesting retransmissions. This is used by the publisher
         * to respond back to the subscriber.
         */
        public ClientId getRequestingClient()
        {
            return myRequestingClient;
        }

        /**
         * Sets the given ClientId as the ClientId for this request message.
         */
        private void setRequestingClient(ClientId requestToken)
        {
            myRequestingClient = requestToken;
        }

        /**
         * Write this Request message into the given buffer.
         *
         * @param buf The ByteBuffer into which we write this Request.
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.RETRANSMISSION_REQUEST.toSerialForm());

            // We don't need to include the application id in the ClientId.
            myRequestingClient.write(buf, false);
            buf.put((byte) mySessionKey);
            buf.putInt(myStartMsgNum);
            buf.putInt(myEndMsgNum);
        }

        /**
         * Returns the size of the request message.
         */
        @Override
        public int getSerializedLength()
        {
            return 1 + // message type
                ClientId.getSerializedLengthWithoutAppId() +
                1 +    // session key
                4 + 4; // message numbers
        }

        /**
         * Returns the message number where the gap starts
         * (lowest/earliest, inclusive).
         */
        public int getStartMsgNum()
        {
            return myStartMsgNum;
        }

        /**
         * Returns the last message number where the gap ends
         * (highest/last, inclusive).
         */
        public int getEndMsgNum()
        {
            return myEndMsgNum;
        }

        /**
         * Gets the session key.
         */
        public int getSessionKey()
        {
            return mySessionKey;
        }

        /**
         * Sets the message number where the gap starts
         * (lowest/earliest, inclusive).
         */
        private void setStartMsgNum(int startMsgNum)
        {
            myStartMsgNum = startMsgNum;
        }

        /**
         * Sets the ending message number where the gap ends
         * (highest/last, inclusive).
         */
        private void setEndMsgNum(int endMsgNum)
        {
            myEndMsgNum = endMsgNum;
        }

        /**
         * Set the current session key.
         */
        private void setSessionKey(int sessionKey)
        {
            mySessionKey = sessionKey;
        }

        @Override
        public String toString()
        {
            return getClass().getSimpleName() + "<"
                + MessageNum.toString(getStartMsgNum()) + "-"
                + MessageNum.toString(getEndMsgNum())
                + ", Subscriber=" + myRequestingClient + ">";
        }
    }

    /**
     * A TransmissionAck message is sent to the publisher to indicate
     * that all messages up to a given message number have been received.
     */
    public static class TransmissionAck extends SwiftMessage
    {
        /**
         * Pool of TransmissionAck messages.
         */
        private static final SwappingListSpinLockPool<TransmissionAck> ourPool =
            new SwappingListSpinLockPool<SwiftMessage.TransmissionAck>(1000, 1) {

                @Override
                protected TransmissionAck newInstance()
                {
                    return new TransmissionAck();
                }

                @Override
                protected void prepareForReuse(TransmissionAck t)
                {
                    t.setLastReceivedMessageNum(MessageNum.NULL);
                }
        };

        private int myMessageNum;

        /**
         * Get a TransmissionAck message from our pool of requests.
         */
        public static TransmissionAck getInstance(int messageNum)
        {
            TransmissionAck request = ourPool.getInstance();
            request.setLastReceivedMessageNum(messageNum);
            return request;
        }

        @Override
        public void releaseInstance()
        {
            ourPool.releaseInstance(this);
        }

        /**
         * Reads a TransmisionAck message from the given buffer.
         */
        private static TransmissionAck initFromBuf(ByteBuffer buf)
        {
            int messageNum = buf.getInt();
            return getInstance(messageNum);
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.TRANSMISSION_ACK.toSerialForm());
            buf.putInt(myMessageNum);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + 4;
        }

        /**
         * Gets last received message number.
         */
        public int getLastReceivedMessageNum()
        {
            return myMessageNum;
        }

        /**
         * Sets the last received message number.
         */
        private void setLastReceivedMessageNum(int msgNum)
        {
            myMessageNum = msgNum;
        }

        @Override
        public String toString()
        {
            return getClass().getSimpleName() + "<" + myMessageNum + ">";
        }
    }

    /**
     * Message sent by the subscriber to the publisher on the corresponding
     * namespace. This message does not expect a response back.
     */
    public static class Write extends SwiftMessage
    {
        /**
         * Pool of Write messages.
         */
        private static final SwappingListSpinLockPool<Write> ourPool =
            new SwappingListSpinLockPool<SwiftMessage.Write>(1000, 1) {

                @Override
                protected Write newInstance()
                {
                    return new Write();
                }

                @Override
                protected void prepareForReuse(Write t)
                {
                    t.setBuffer(null);
                }
            };

        /**
         * Actual data included in the request.
         */
        private ByteBuffer myBuffer;

        /**
         * Get a write message from our pool of requests.
         *
         * @param buf The data content of the request.
         * @return A new Write message with the given token and data.
         */
        public static Write getInstance(ByteBuffer buf)
        {
            Write write = ourPool.getInstance();
            write.setBuffer(buf);
            return write;
        }

        /**
         * Return the Write message to the pool when we are done with it.
         */
        @Override
        public void releaseInstance()
        {
            ourPool.releaseInstance(this);
        }

        /**
         * Calls back the given callback passing the data contents of the
         * given buffer.
         *
         * @param buf The ByteBuffer containing the data contents.
         * @param cb The callback that should be invoked with the request
         *           message read from the buffer.
         */
        private static void callbackFromBuf(ByteBuffer buf, Callback cb)
        {
            // Since this is a Write, subscriber does not expect a response
            // and RequestToken will be null.
            cb.gotRequest(buf, null);
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.WRITE.toSerialForm());
        }

        /**
         * Returns the size of the write message including the actual data.
         */
        @Override
        public int getSerializedLength()
        {
            return getSerializedLengthWithoutBuffer()
                   + getBuffer().remaining();
        }

        /**
         * The size of the message, in bytes, without the actual data
         * in the buffer.
         */
        public static int getSerializedLengthWithoutBuffer()
        {
            return 1;
        }

        /**
         * Returns the the data buffer of this request message.
         */
        @Override
        public ByteBuffer getBuffer()
        {
            return myBuffer;
        }

        /**
         * Set the given buffer as the data of this request message.
         *
         * @param buf The buffer which has to be set as data.
         */
        private void setBuffer(ByteBuffer buf)
        {
            myBuffer = buf;
        }
    }

    /**
     * Message sent by publisher to the resolver to indicate that it wants
     * to publish on the corresponding namespace.
     */
    public static class Publish extends SwiftMessage
    {
        /**
         * The ClientId of the publisher.
         */
        private final ClientId myClientId;

        /**
         * The namespace to be published.
         */
        private final String myNamespace;

        /**
         * Transport to be used for publishing on the given namespace.
         */
        private final TransportType myTransport;

        /**
         * The multicast address to be used for publishing on the given
         * namespace.
         */
        private final InetAddress myMulticastAddress;

        /**
         * Constructor.
         *
         * @param clientId ClientId of the publisher.
         * @param namespace The namespace to be published.
         * @param transport The transport to be used for publishing on the
         *                  given namespace.
         * @param mcastAddress The multicast address to be used for publishing
         *                     messages on the given namespace.
         */
        public Publish(ClientId clientId,
                       String namespace,
                       TransportType transport,
                       InetAddress mcastAddress)
        {
            myClientId         = clientId;
            myNamespace        = namespace;
            myTransport        = transport;
            myMulticastAddress = mcastAddress;
        }

        /**
         * Reads a publish message from the given ByteBuffer.
         *
         * @param buf ByteBuffer to read the message from.
         * @return Publish message read from the given ByteBuffer.
         */
        private static Publish initFromBuf(ByteBuffer buf)
        {
            ClientId clientId       = ClientId.read(buf);
            String namespace        = bufferToString(buf);
            TransportType transport = TransportType.fromSerialForm(buf.get());
            InetAddress mcastAddr   = null;

            // If the transport type is multicast, we need to read the
            // multicast address information as well from the buffer.
            if (transport == TransportType.MULTICAST) {
                mcastAddr = readInetAddress(buf);
            }
            return new Publish(clientId, namespace, transport, mcastAddr);
        }

        /**
         * Returns the publisher's clientId.
         */
        public ClientId getClientId()
        {
            return myClientId;
        }

        /**
         * Returns the namespace to be published.
         */
        public String getNamespace()
        {
            return myNamespace;
        }

        /**
         * Returns the transport to be used for publishing on the given
         * namespace.
         */
        public TransportType getTransport()
        {
            return myTransport;
        }

        /**
         * Returns the multicast address to be used for publishing on the
         * given namespace.
         */
        public InetAddress getMulticastAddress()
        {
            return myMulticastAddress;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.PUBLISH.toSerialForm());

            myClientId.write(buf);
            stringToBuffer(myNamespace, buf);
            buf.put(myTransport.serialForm);

            // If the transport type is multicast, we should also
            // write the multicast address information to the buffer.
            if (myTransport == TransportType.MULTICAST) {
                buf.put(myMulticastAddress.getAddress());
            }
        }

        /**
         * Returns the length of this message in serialized form.
         */
        @Override
        public int getSerializedLength()
        {
            int mcastAddrLen = 0;

            // If the transport type is multicast, we should also
            // account for the length of the multicast address.
            if (myTransport == TransportType.MULTICAST) {
                mcastAddrLen = 4;
            }

            return 1 + // classId
                   myClientId.getSerializedLength() +
                   serializedStringLength(myNamespace) +
                   1 + mcastAddrLen; // transport and multicast address
        }
    }

    /**
     * RegisterDomainResolver message is sent by the DomainResolver to
     * CentralResolver to register itself in the startup.
     */
    public static class RegisterDomainResolver extends SwiftMessage
    {
        private final ClientId myClientId;
        private final String   myRegex;
        private final boolean  myShouldForceDomainTakeOver;

        /**
         * Constructor.
         *
         * @param clientId      The ClientId of the DomainResolver sending this
         *                      message.
         * @param regex         The regex pattern for the domain that has to be
         *                      registered.
         * @param forceTakeOver Flag indicating if this DomainResolver should
         *                      take over the domain even if other Domain
         *                      Resolver is already running.
         */
        public RegisterDomainResolver(
            ClientId clientId, String regex, boolean forceTakeOver)
        {
            myClientId = clientId;
            myRegex    = regex;
            myShouldForceDomainTakeOver = forceTakeOver;
        }

        private static RegisterDomainResolver initFromBuf(ByteBuffer buf)
        {
            ClientId clientId = ClientId.read(buf);
            String   regex    = bufferToString(buf);
            boolean  forceTakeOver = (buf.get() == TRUE ? true : false);

            return new RegisterDomainResolver(clientId, regex, forceTakeOver);
        }

        /**
         * Returns the ClientId of the DomainResolver sending this message.
         */
        public ClientId getClientId()
        {
            return myClientId;
        }

        /**
         * Returns the regex pattern for the domain name which has to be
         * registered.
         */
        public String getRegex()
        {
            return myRegex;
        }

        /**
         * Returns true if this DomainResolver is configured to take over its
         * domain even if another DomainResolver is running, false otherwise.
         */
        public boolean shouldForceDomainTakeOver()
        {
            return myShouldForceDomainTakeOver;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.REGISTER_DOMAIN_RESOLVER.toSerialForm());
            myClientId.write(buf);
            stringToBuffer(myRegex, buf);
            buf.put(myShouldForceDomainTakeOver ? TRUE : FALSE);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength() +
                   serializedStringLength(myRegex) +
                   1;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public String toString()
        {
            return getClass().getSimpleName() + "<" + myClientId + ", "
                   + myRegex + ", " + myShouldForceDomainTakeOver + ">";
        }
    }

    public static class SubscribeRegex extends SwiftMessage
    {
        private final ClientId myClientId;
        private final String   myRegex;

        public SubscribeRegex(ClientId clientId, String regex)
        {
            myClientId = clientId;
            myRegex    = regex;
        }

        private static SubscribeRegex initFromBuf(ByteBuffer buf)
        {
            ClientId clientId = ClientId.read(buf);
            String   regex    = bufferToString(buf);
            return new SubscribeRegex(clientId, regex);
        }

        public ClientId getClientId()
        {
            return myClientId;
        }

        public String getRegex()
        {
            return myRegex;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.SUBSCRIBE_REGEX.toSerialForm());
            myClientId.write(buf);
            stringToBuffer(myRegex, buf);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength() +
                   serializedStringLength(myRegex);
        }
    }

    /**
     * NotifyPeerTimeoutWithResolver message is sent by a resolver to
     * peers of a client when resolver sees timeout with that client.
     */
    public static class NotifyPeerTimeoutWithResolver extends SwiftMessage
    {
        /**
         * The client with which the resolver has seen timeout.
         */
        private final ClientId myClientId;

        /**
         * Constructor.
         */
        public NotifyPeerTimeoutWithResolver(ClientId clientId)
        {
            myClientId = clientId;
        }

        private static NotifyPeerTimeoutWithResolver initFromBuf(ByteBuffer buf)
        {
            ClientId clientId = ClientId.read(buf);
            return new NotifyPeerTimeoutWithResolver(clientId);
        }

        /**
         * Returns the ClientId of the client with which the resolver has
         * seen timeout.
         */
        public ClientId getClientId()
        {
            return myClientId;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.NOTIFY_PEER_TIMEOUT_WITH_RESOLVER.toSerialForm());
            myClientId.write(buf);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength();
        }
    }

    /**
     * NotifyPeerDisconnectedFromResolver message is sent by a resolver
     * to peers of a client to indicate that the client has gracefully
     * disconnected from this resolver.
     */
    public static class NotifyPeerDisconnectedFromResolver extends SwiftMessage
    {
        /**
         * ClientId of the client which is disconnected from the resolver.
         */
        private final ClientId myClientId;

        /**
         * Constructor.
         */
        public NotifyPeerDisconnectedFromResolver(ClientId clientId)
        {
            myClientId = clientId;
        }

        private static NotifyPeerDisconnectedFromResolver initFromBuf(ByteBuffer buf)
        {
            return new NotifyPeerDisconnectedFromResolver(ClientId.read(buf));
        }

        /**
         * Returns the ClientId of the client which has disconnected from
         * the resolver.
         */
        public ClientId getClientId()
        {
            return myClientId;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.NOTIFY_PEER_DISCONNECTED_FROM_RESOLVER.toSerialForm());
            myClientId.write(buf);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength();
        }
    }

    public static class NotifyUnsubscribe extends SwiftMessage
    {
        private final ClientId myClientId;
        private final String myNamespace;

        public NotifyUnsubscribe(ClientId clientId, String namespace)
        {
            myClientId  = clientId;
            myNamespace = namespace;
        }

        private static NotifyUnsubscribe initFromBuf(ByteBuffer buf)
        {
            ClientId clientId  = ClientId.read(buf);
            String   namespace = bufferToString(buf);
            return new NotifyUnsubscribe(clientId, namespace);
        }

        public ClientId getClientId()
        {
            return myClientId;
        }

        public String getNamespace()
        {
            return myNamespace;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.NOTIFY_UNSUBSCRIBE.toSerialForm());

            myClientId.write(buf);
            stringToBuffer(myNamespace, buf);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength() +
                   serializedStringLength(myNamespace);
        }
    }

    public static class ClientHeartbeat extends SwiftMessage
    {
        private final ClientId myClientId;

        public ClientHeartbeat(ClientId clientId)
        {
            myClientId = clientId;
        }

        private static ClientHeartbeat initFromBuf(ByteBuffer buf)
        {
            ClientId clientId = ClientId.read(buf);
            return new ClientHeartbeat(clientId);
        }

        public ClientId getClientId()
        {
            return myClientId;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.CLIENT_HEARTBEAT.toSerialForm());

            // We don't want to send the application name in client
            // heartbeats, since it's not needed and we don't want
            // to increase the size of these control messages.
            myClientId.write(buf, false);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   ClientId.getSerializedLengthWithoutAppId();
        }
    }

    public static class Unpublish extends SwiftMessage
    {
        private final ClientId myClientId;
        private final String   myNamespace;
        private final byte     myTransportType;

        public Unpublish(ClientId clientId,
                         String namespace,
                         byte transportType)
        {
            myClientId      = clientId;
            myNamespace     = namespace;
            myTransportType = transportType;
        }

        private static Unpublish initFromBuf(ByteBuffer buf)
        {
            ClientId clientId      = ClientId.read(buf);
            String   namespace     = bufferToString(buf);
            byte     transportType = buf.get();
            return new Unpublish(clientId, namespace, transportType);
        }

        public ClientId getClientId()
        {
            return myClientId;
        }

        public String getNamespace()
        {
            return myNamespace;
        }

        public byte getTransportType()
        {
            return myTransportType;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.UNPUBLISH.toSerialForm());
            myClientId.write(buf);
            stringToBuffer(myNamespace, buf);
            buf.put(myTransportType);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength() +
                   serializedStringLength(myNamespace) +
                   1;  // transportType
        }
    }

    public static class DuplicateDR extends SwiftMessage
    {
        private final ClientId myExistingResolver;

        public DuplicateDR(ClientId existingResolver)
        {
            myExistingResolver = existingResolver;
        }

        private static DuplicateDR initFromBuf(ByteBuffer buf)
        {
            ClientId existingResolver = ClientId.read(buf);
            return new DuplicateDR(existingResolver);
        }

        public ClientId getExistingResolver()
        {
            return myExistingResolver;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.DUPLICATE_DR.toSerialForm());
            myExistingResolver.write(buf);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myExistingResolver.getSerializedLength();
        }
    }

    public static class NotifySubscribe extends SwiftMessage
    {
        private final ClientId myClientId;
        private final String   myNamespace;

        public NotifySubscribe(ClientId clientId, String namespace)
        {
            myClientId = clientId;
            myNamespace = namespace;
        }

        private static NotifySubscribe initFromBuf(ByteBuffer buf)
        {
            ClientId clientId  = ClientId.read(buf);
            String   namespace = bufferToString(buf);
            return new NotifySubscribe(clientId, namespace);
        }

        public ClientId getClientId()
        {
            return myClientId;
        }

        public String getNamespace()
        {
            return myNamespace;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.NOTIFY_SUBSCRIBE.toSerialForm());

            myClientId.write(buf);
            stringToBuffer(myNamespace, buf);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength() +
                   serializedStringLength(myNamespace);
        }
    }

    public static class ServerHeartbeat extends SwiftMessage
    {
        private final ClientId myResolverId;

        public ServerHeartbeat(ClientId resolverId)
        {
            myResolverId = resolverId;
        }

        private static ServerHeartbeat initFromBuf(ByteBuffer buf)
        {
            ClientId resolverId = ClientId.read(buf);
            return new ServerHeartbeat(resolverId);
        }

        public ClientId getResolverId()
        {
            return myResolverId;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.SERVER_HEARTBEAT.toSerialForm());

            // We don't want to send the application name in server
            // heartbeats, since it's not needed and we don't want
            // to increase the size of these control messages.
            myResolverId.write(buf, false);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   ClientId.getSerializedLengthWithoutAppId();
        }
    }

    public static class NotifyTcpConnectionFailure extends SwiftMessage
    {
        private final ClientId myClientId;

        public NotifyTcpConnectionFailure(ClientId clientId)
        {
            myClientId = clientId;
        }

        private static NotifyTcpConnectionFailure initFromBuf(ByteBuffer buf)
        {
            ClientId clientId = ClientId.read(buf);
            return new NotifyTcpConnectionFailure(clientId);
        }

        public ClientId getClientId()
        {
            return myClientId;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.NOTIFY_TCP_CONNECTION_FAILURE.toSerialForm());
            myClientId.write(buf);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength();
        }
    }

    public static class NotifyUnpublish extends SwiftMessage
    {
        private final ClientId myClientId;
        private final String   myNamespace;

        public NotifyUnpublish(ClientId clientId, String namespace)
        {
            myClientId  = clientId;
            myNamespace = namespace;
        }

        private static NotifyUnpublish initFromBuf(ByteBuffer buf)
        {
            ClientId clientId  = ClientId.read(buf);
            String   namespace = bufferToString(buf);
            return new NotifyUnpublish(clientId, namespace);
        }

        public ClientId getClientId()
        {
            return myClientId;
        }

        public String getNamespace()
        {
            return myNamespace;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.NOTIFY_UNPUBLISH.toSerialForm());
            myClientId.write(buf);
            stringToBuffer(myNamespace, buf);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength() +
                   serializedStringLength(myNamespace);
        }
    }

    public static class Subscribe extends SwiftMessage
    {
        private final ClientId myClientId;
        private final String   myNamespace;

        public Subscribe(ClientId clientId, String namespace)
        {
            myClientId  = clientId;
            myNamespace = namespace;
        }

        private static Subscribe initFromBuf(ByteBuffer buf)
        {
            ClientId clientId  = ClientId.read(buf);
            String   namespace = bufferToString(buf);
            return new Subscribe(clientId, namespace);
        }

        public ClientId getClientId()
        {
            return myClientId;
        }

        public String getNamespace()
        {
            return myNamespace;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.SUBSCRIBE.toSerialForm());
            myClientId.write(buf);
            stringToBuffer(myNamespace, buf);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength() +
                   serializedStringLength(myNamespace);
        }
    }

    /**
     * Message sent by subscriber to the resolver to locate the publishers
     * on the given namespace.
     */
    public static class LocatePublisher extends SwiftMessage
    {
        /**
         * ClientId of the subscriber.
         */
        private final ClientId myClientId;

        /**
         * The namespace on which to locate the publishers.
         */
        private final String myNamespace;

        /**
         * Constructor.
         *
         * @param clientId ClientId of the subscriber.
         * @param namespace The namespace on which to locate the publishers.
         */
        public LocatePublisher(ClientId clientId, String namespace)
        {
            myClientId  = clientId;
            myNamespace = namespace;
        }

        /**
         * Reads the LocatePublisher message from the given buffer.
         *
         * @param buf ByteBuffer to read the message from.
         * @return LocatePublisher message read from the given buffer.
         */
        private static LocatePublisher initFromBuf(ByteBuffer buf)
        {
            ClientId clientId  = ClientId.read(buf);
            String   namespace = bufferToString(buf);
            return new LocatePublisher(clientId, namespace);
        }

        /**
         * Returns the ClientId of the subscriber.
         */
        public ClientId getClientId()
        {
            return myClientId;
        }

        /**
         * Returns the namespace on which the subscriber want to locate the
         * publishers.
         */
        public String getNamespace()
        {
            return myNamespace;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.LOCATE_PUBLISHER.toSerialForm());
            myClientId.write(buf);
            stringToBuffer(myNamespace, buf);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength() +
                   serializedStringLength(myNamespace);
        }
    }

    public static class Unsubscribe extends SwiftMessage
    {
        private final ClientId myClientId;
        private final String   myNamespace;

        public Unsubscribe(ClientId clientId, String namespace)
        {
            myClientId  = clientId;
            myNamespace = namespace;
        }

        private static Unsubscribe initFromBuf(ByteBuffer buf)
        {
            ClientId clientId  = ClientId.read(buf);
            String   namespace = bufferToString(buf);
            return new Unsubscribe(clientId, namespace);
        }

        public ClientId getClientId()
        {
            return myClientId;
        }

        public String getNamespace()
        {
            return myNamespace;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.UNSUBSCRIBE.toSerialForm());

            myClientId.write(buf);
            stringToBuffer(myNamespace, buf);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength() +
                   serializedStringLength(myNamespace);
        }
    }

    /**
     * CRConnect message is sent by the clients to CentralResolver
     * in the startup to register themselves with the CentralResolver.
     */
    public static class CRConnect extends SwiftMessage
    {
        /**
         * The SWIFT version being used by the client.
         */
        private final byte myClientVersion;

        /**
         * The ClientId of the client that is sending this message.
         */
        private final ClientId myClientId;

        public CRConnect(byte version, ClientId clientId)
        {
            myClientVersion = version;
            myClientId = clientId;
        }

        private static CRConnect initFromBuf(ByteBuffer buf)
        {
            final byte version = buf.get();
            final ClientId clientId = ClientId.read(buf);

            return new CRConnect(version, clientId);
        }

        /**
         * Returns the ClientId of the client which wants to register with
         * the CentralResolver.
         */
        public ClientId getClientId()
        {
            return myClientId;
        }

        /**
         * Returns the SWIFT version being used by the Client.
         */
        public byte getClientVersion()
        {
            return myClientVersion;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.CR_CONNECT.toSerialForm());
            buf.put(myClientVersion);
            myClientId.write(buf);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public int getSerializedLength()
        {
            return 2 + // classId and client version
                   myClientId.getSerializedLength();
        }
    }

    /**
     * Disconnect message is sent by a client to the resolver when the
     * client is shutting down or when it is unpublishing and unsubscribing
     * to all the namespaces for a domain.
     */
    public static class Disconnect extends SwiftMessage
    {
        /**
         * The client sending this message.
         */
        private final ClientId myClientId;

        /**
         * Constructor.
         */
        public Disconnect(ClientId clientId)
        {
            myClientId = clientId;
        }

        private static Disconnect initFromBuf(ByteBuffer buf)
        {
            return new Disconnect(ClientId.read(buf));
        }

        /**
         * Returns the ClientId of the client which is disconnecting from
         * the resolver.
         */
        public ClientId getClientId()
        {
            return myClientId;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.DISCONNECT.toSerialForm());
            myClientId.write(buf);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength();
        }

        @Override
        public String toString()
        {
            return getClass().getSimpleName() + "<" + myClientId + ">";
        }
    }

    public static class Data extends SwiftMessage
    {
        private static final SwappingListSpinLockPool<Data> ourPool =
            new SwappingListSpinLockPool<SwiftMessage.Data>(1000, 1) {

                @Override
                protected Data newInstance()
                {
                    return new Data();
                }

                @Override
                protected void prepareForReuse(Data t)
                {
                    t.setBuffer(null);
                }
            };

        private ByteBuffer myBuffer;

        public static Data getInstance(ByteBuffer buf)
        {
            Data data = ourPool.getInstance();
            data.setBuffer(buf);
            return data;
        }

        @Override
        public void releaseInstance()
        {
            ourPool.releaseInstance(this);
        }

        private static void callbackFromBuf(ByteBuffer buf, Callback cb)
        {
            cb.gotData(buf);
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.DATA.toSerialForm());
        }

        @Override
        public int getSerializedLength()
        {
            return getSerializedLengthWithoutBuffer() +
                   getBuffer().remaining();
        }

        /**
         * The size of the message, in bytes, without the actual data
         * in the buffer.
         */
        public static int getSerializedLengthWithoutBuffer()
        {
            return 1; // classId
        }

        @Override
        public ByteBuffer getBuffer()
        {
            return myBuffer;
        }

        private void setBuffer(ByteBuffer buf)
        {
            myBuffer = buf;
        }
    }

    /**
     * DurableData messages are data messages sent by durable namespace
     * publishers. These messages have different header information applied
     * compared to non-durable messages.
     *
     * <p>Note that all durable messages follow threading scheme which is
     * different from non-durable messages. Messages on durable namespaces are
     * dispatched to be processed on the EventDispatcher's thread where as
     * non-durable Data messages are directly delivered to the receive
     * callbacks.
     */
    public static class DurableData extends SwiftMessage
    {
        /**
         * Header size of a DurableData message. This accounts for message
         * type, message number and one header version byte.
         */
        private static final int HEADER_BYTES = 6;

        /**
         * The version of DurableData header information.
         *
         * <p>If we change the contents of the header, we should change
         * this number to distinguish old messages from new ones.</p>
         *
         * <p>Note that currently, it should not be greater than 63(6 bits).
         *
         * <p>We use a random number here to decrease the chance that a
         * random message will share the same bit sequence.
         */
        private static final byte VERSION = 23;

        /**
         * Mask for the topmost bit of a byte.
         */
        private static final byte TOP_BIT_MASK = (byte) 0x80;

        /**
         * Mask for the second-topmost bit of a byte.
         */
        private static final byte SECOND_BIT_MASK = (byte) 0x40;

        /**
         * Maximum size of the DurableData messages pool.
         */
        private static final int POOL_SIZE =
            SwiftProperties.getDurableDataPoolSize();

        /**
         * Pool of DurableData messages.
         */
        private static final SwappingListSpinLockPool<DurableData> ourPool =
            new SwappingListSpinLockPool<DurableData>(POOL_SIZE, 1){

                @Override
                protected DurableData newInstance()
                {
                    return new DurableData();
                }

                @Override
                protected void prepareForReuse(DurableData t)
                {
                    t.setBuffer(null);
                    t.setDataLength(0);
                    t.setSessionKey(SessionKey.NULL);
                    t.setSequenceNum(SequenceNum.NULL);
                    t.setSessionChangeClean(false);
                    t.setPrevMsgSentOverTCP(false);
                }
            };

        /**
         * Dedicated storage for this DurableData message.
         */
        private ByteBuffer myBuffer;

        /**
         * True if clients should treat this message as a "clean" session
         * change (if it causes a session change), meaning that there
         * should be no unrecoverable gap between sessions.
         */
        private boolean myIsSessionChangeClean;

        /**
         * True if the previous DurableData message for the same namespace
         * was sent over TCP.
         *
         * <p>Note that if a publisher is configured to use multicast transport,
         * it can still send larger messages over TCP. Sometimes, this larger
         * message sent over TCP may reach subscribers after the subsequent
         * smaller message sent over multicast. Due to this out-of-ordering
         * between TCP and multicast messages sent over same channel,
         * subscriber may see GAP and request for retransmissions. We
         * include this flag in the message so that subscriber can use this
         * as a hint to avoid generating retransmission requests.</p>
         */
        private boolean myIsPrevMsgSentOverTCP;

        /**
         * The current session key.
         */
        private int mySessionKey;

        /**
         * The last published/received message sequence number.
         */
        private int mySequenceNum;

        /**
         * Length of the actual data bytes. Note that NetworkLayer could
         * be changing the position of the ByteBuffer back and forth and
         * hence we do not depend on our ByteBuffer to get the length
         * of the serialized data.
         */
        private int myDataLength;

        /**
         * Returns an instance of DurableData message with the given
         * data and session information.
         *
         * @param buf         The ByteBuffer containing the data.
         * @param length      Number of data bytes present in the given buffer.
         * @param sessionKey  The session key of this message.
         * @param sequenceNum The sequence number of this DurableData.
         * @param isSessionChangeClean Flag indicating if this message
         *                             indicates a clean session change.
         * @param isPrevMsgSentOverTCP Flag indicating if previous DurableData
         *                             message was sent over TCP.
         */
        public static DurableData getInstance(
            ByteBuffer buf,
            int      length,
            int      sessionKey,
            int      sequenceNum,
            boolean  isSessionChangeClean,
            boolean  isPrevMsgSentOverTCP)
        {
            DurableData data = ourPool.getInstance();

            data.setBuffer(buf);
            data.setDataLength(length);
            data.setSessionKey(sessionKey);
            data.setSequenceNum(sequenceNum);
            data.setSessionChangeClean(isSessionChangeClean);
            data.setPrevMsgSentOverTCP(isPrevMsgSentOverTCP);
            return data;
        }

        private static DurableData initFromBuf(ByteBuffer buf)
        {
            // MessageType has been read already. Assert that buffer
            // now has at least the required number of header bytes.
            if (buf.remaining() < HEADER_BYTES - 1) {
                // We cannot read a DurableData message in this case.
                return null;
            }

            // Extract the header version from the first byte and make
            // sure it matches the header we are expecting.
            byte firstByte = buf.get();
            byte headerVersion = Numerics.int2byte(0, firstByte & 0x3F);

            if (headerVersion != VERSION) {
                // We cannot read a valid DurableData message in this case.
                return null;
            }

            // Extract other control information from the first byte.
            boolean isSessionChangeClean  = (firstByte & TOP_BIT_MASK) != 0;
            boolean isPrevMsgSentOverTCP  = (firstByte & SECOND_BIT_MASK) != 0;

            int     sessionKey       =  Numerics.byte2int(0, buf.get());
            int     sequenceNum      =  Numerics.byte2int(2, buf.get())
                                      | Numerics.byte2int(1, buf.get())
                                      | Numerics.byte2int(0, buf.get());

            // Create a copy of the ByteBuffer here. Note that we will read
            // the data contents from this message later. Since the
            // NetworkLayer reuses buffer to read subsequent messages, we
            // need to create a copy of our data contents. We should
            // probably find a better place to do this.
            final ByteBuffer copy =
                SwiftByteBufferPool.shared().getInstance(buf.remaining());
            copy.put(buf);
            copy.flip();

            return getInstance(copy,
                               copy.remaining(),
                               sessionKey,
                               sequenceNum,
                               isSessionChangeClean,
                               isPrevMsgSentOverTCP);
        }

        @Override
        public void releaseInstance()
        {
            // NOTE: Do not release this instance here. Note that NetworkLayer
            // tries to release sent messages to the pool. However, DurableData
            // messages are special since we retain them in in-memory cache
            // and should release to the pool only when we purge messages from
            // the publisher cache, which is when we call
            // releaseInstanceToPool().
        }

        /**
         * Release this instance to the pool so that it can be reused. We
         * should do this only when we purge messages from the publisher
         * cache.
         */
        public void releaseInstanceToPool()
        {
            ourPool.releaseInstance(this);
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.DURABLE_DATA.toSerialForm());

            byte header = VERSION;

            // The topmost bit in the byte contains the flag to indicate
            // whether this messages should be treated as a clean session
            // change.
            header |= (myIsSessionChangeClean ? TOP_BIT_MASK : 0);

            // The second-topmost bit in the byte contains the flag to
            // indicate if the last message was sent over TCP.
            header |= (myIsPrevMsgSentOverTCP ? SECOND_BIT_MASK : 0);

            buf.put(header);

            // The final four bytes contain the session key and sequence num.
            buf.put(Numerics.int2byte(0, mySessionKey));  // session is 1 byte
            buf.put(Numerics.int2byte(2, mySequenceNum)); // seqNum is 3 bytes
            buf.put(Numerics.int2byte(1, mySequenceNum));
            buf.put(Numerics.int2byte(0, mySequenceNum));
        }

        @Override
        public int getSerializedLength()
        {
            return getSerializedLengthWithoutBuffer() + myDataLength;
        }

        /**
         * The size of this message, in bytes, without the actual data
         * in the buffer.
         */
        public static int getSerializedLengthWithoutBuffer()
        {
            return 1 // message type
                + 1  // byte containing version and control flags
                + 4; // message num

        }

        /**
         * Resets the position in the message to the start of the
         * serialized data.
         */
        public void resetToDataStartPosition()
        {
            getBuffer().position(getBuffer().limit() - myDataLength);
        }

        @Override
        public ByteBuffer getBuffer()
        {
            return myBuffer;
        }

        private void setBuffer(ByteBuffer buf)
        {
            myBuffer = buf;
        }

        /**
         * Returns the length of the serialized data in this DurableData.
         */
        public int getDataLength()
        {
            return myDataLength;
        }

        /**
         * Sets the length of the serialized data in this DurableData.
         */
        private void setDataLength(int dataLength)
        {
            myDataLength = dataLength;
        }

        /**
         * True if this message represents a "clean" change to a new session,
         * which subscribers should not treat as an unrecoverable gap.
         */
        public boolean isSessionChangeClean()
        {
            return myIsSessionChangeClean;
        }

        /**
         * Returns true if the DurableData message previous to this message
         * was sent over TCP. False otherwise.
         */
        public boolean isPrevMsgSentOverTCP()
        {
            return myIsPrevMsgSentOverTCP;
        }

        /**
         * The current session key.
         */
        public int getSessionKey()
        {
            return mySessionKey;
        }

        /**
         * The last published/received message sequence number.
         */
        public int getSequenceNum()
        {
            return mySequenceNum;
        }

        /**
         * Sets the flag indicating whether this message represents a clean
         * session change.
         */
        private void setSessionChangeClean(boolean isSessionChangeClean)
        {
            myIsSessionChangeClean = isSessionChangeClean;
        }

        /**
         * Sets the flag indicating whether the previous DurableData message
         * was sent over TCP or not.
         */
        private void setPrevMsgSentOverTCP(boolean isPrevMsgSentOverTCP)
        {
            myIsPrevMsgSentOverTCP = isPrevMsgSentOverTCP;
        }

        /**
         * Sets the current session key.
         */
        private void setSessionKey(int sessionKey)
        {
            mySessionKey = sessionKey;
        }

        /**
         * Sets the last published/received message sequence number.
         */
        private void setSequenceNum(int seqNum)
        {
            mySequenceNum  = seqNum;
        }

        /**
         * Returns a new DurableData message which contains the duplicated
         * version of the underlying ByteBuffer. That is, the newly created
         * message and this message share the same buffer's content but have
         * independent position, limit and mark values.
         */
        public DurableData duplicate()
        {
            return getInstance(getBuffer().duplicate(),
                               myDataLength,
                               mySessionKey,
                               mySequenceNum,
                               myIsSessionChangeClean,
                               myIsPrevMsgSentOverTCP);
        }

        /**
         * Pretty printing.
         */
        @Override
        public String toString()
        {
            return getClass().getSimpleName() + "<["
                + mySessionKey + ", " + mySequenceNum
                + "], clean-session-change=" + isSessionChangeClean()
                + ", previous-message-sent-over-tcp=" + isPrevMsgSentOverTCP()
                + ">";
        }
    }

    /**
     * DurableRequests are requests sent by the durable subscribers to durable
     * publishers. This message includes the RequestToken which should be
     * included in the response sent and current session key for the namespace.
     *
     * <p>Note that we use separate DurableRequest messages instead of normal
     * Request messages on durable namespaces because we want to include
     * session key in this case and also due to differences in threading scheme.
     */
    public static class DurableRequest extends SwiftMessage
    {
        /**
         * Pool of DurableRequest messages.
         */
        private static final SwappingListSpinLockPool<DurableRequest> ourPool =
            new SwappingListSpinLockPool<SwiftMessage.DurableRequest>(1000, 1) {

                @Override
                protected DurableRequest newInstance()
                {
                    return new DurableRequest();
                }

                @Override
                protected void prepareForReuse(DurableRequest t)
                {
                    t.setBuffer(null);
                    t.setRequestToken(null);
                    t.setSessionKey(SessionKey.NULL);
                }
            };

        /**
         * The <code>RequestToken</code> included in the DurableRequest.
         */
        private RequestToken myRequestToken;

        /**
         * The session key with which this request is sent.
         */
        private int mySessionKey;

        /**
         * Actual data included in the request.
         */
        private ByteBuffer myBuffer;

        /**
         * Authenticated user.
         */
        private String myAuthenticatedUser;

        /**
         * Get a DurableRequest message from our pool of requests.
         *
         * @param buf          The data content of the DurableRequest.
         * @param requestToken RequestToken of this request.
         * @param sessionKey   The session key of this request message.
         *
         * @return A new DurableRequest message with the given token and data.
         */
        public static DurableRequest getInstance(ByteBuffer buf,
                                                 RequestToken requestToken,
                                                 int sessionKey)
        {
            return getInstance(buf, requestToken, sessionKey, null);
        }

        /**
         * Get a DurableRequest message from our pool of requests.
         *
         * @param buf          The data content of the DurableRequest.
         * @param requestToken RequestToken of this request.
         * @param sessionKey   The session key of this request message.
         * @param authenticatedUser The authenticated user who sent the request.
         *
         * @return A new DurableRequest message with the given token and data.
         */
        public static DurableRequest getInstance(ByteBuffer buf,
                                                 RequestToken requestToken,
                                                 int sessionKey,
                                                 String authenticatedUser)
        {
            DurableRequest request = ourPool.getInstance();

            request.setBuffer(buf);
            request.setRequestToken(requestToken);
            request.setSessionKey(sessionKey);
            request.setAuthenticatedUser(authenticatedUser);
            return request;
        }

        /**
         * Returns the DurableRequest message to the pool.
         */
        @Override
        public void releaseInstance()
        {
            ourPool.releaseInstance(this);
        }

        /**
         * Reads the RequestToken, session key and returns a new instance
         * of DurableRequest message.
         *
         * @param buf The ByteBuffer containing the actual data.
         * @param authenticatedUser The authenticated user who sent the request.
         */
        private static DurableRequest initFromBuf(ByteBuffer buf,
                                                  String authenticatedUser)
        {
            RequestToken token = RequestToken.read(buf);
            int sessionKey = readUnsignedByte(buf);

            //
            // Create a copy of the ByteBuffer here. Note that we will read
            // the request contents from this message later. Since the
            // NetworkLayer reuses buffer to read subsequent messages, we
            // need to create a copy of our request contents. We should
            // probably find a better place to do this.
            //
            final ByteBuffer copy =
                SwiftByteBufferPool.shared().getInstance(buf.remaining());
            copy.put(buf);
            copy.flip();

            return getInstance(copy, token, sessionKey, authenticatedUser);
        }

        /**
         * Get the RequestToken associated with this DurableRequest message.
         */
        public RequestToken getRequestToken()
        {
            return myRequestToken;
        }

        /**
         * Sets the given RequestToken as the token for this DurableRequest
         * message.
         *
         * @param requestToken The request token to be set to this
         *                     DurableRequest.
         */
        private void setRequestToken(RequestToken requestToken)
        {
            myRequestToken = requestToken;
        }

        /**
         * Returns the session key on which this DurableRequest was sent.
         */
        public int getSessionKey()
        {
            return mySessionKey;
        }

        /**
         * Sets the given value as the session key for this
         * DurableRequest message.
         *
         * @param sessionKey The value to be set as session key.
         */
        private void setSessionKey(int sessionKey)
        {
            mySessionKey = sessionKey;
        }

        /**
         * Returns the authenticated user who sent the request.
         */
        public String getAuthenticatedUser()
        {
            return myAuthenticatedUser;
        }

        /**
         * Sets the authenticated user.
         *
         * @param authenticatedUser The authenticated user.
         */
        public void setAuthenticatedUser(String authenticatedUser)
        {
            myAuthenticatedUser = authenticatedUser;
        }

        /**
         * Write this DurableRequest message into the given buffer.
         *
         * @param buf The ByteBuffer into which we write this DurableRequest.
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.DURABLE_REQUEST.toSerialForm());
            myRequestToken.write(buf);
            buf.put((byte) mySessionKey);
        }

        /**
         * Returns the size of the DurableRequest message including the
         * actual data.
         */
        @Override
        public int getSerializedLength()
        {
            return getSerializedLengthWithoutBuffer(myRequestToken)
                   + getBuffer().remaining();
        }

        /**
         * The size of the message, in bytes, without the actual data
         * in the buffer.
         *
         * @param token This is the token that we will be putting into
         *              the message.
         */
        public static int getSerializedLengthWithoutBuffer(RequestToken token)
        {
            return 1 + // message type
                   1 + // session key byte
                   token.getSerializedLength();
        }

        /**
         * Returns the the data buffer of this DurableRequest message.
         */
        @Override
        public ByteBuffer getBuffer()
        {
            return myBuffer;
        }

        /**
         * Set the given buffer as the data of this DurableRequest message.
         *
         * @param buf The buffer which has to be set as data.
         */
        private void setBuffer(ByteBuffer buf)
        {
            myBuffer = buf;
        }

        /**
         * Pretty printing.
         */
        @Override
        public String toString()
        {
            return getClass().getSimpleName() + "<"
                   + myRequestToken + ":" + mySessionKey + ">";
        }
    }

    /**
     * Message sent by the durable subscriber to a durable publisher on the
     * corresponding namespace. This message does not expect a response back.
     */
    public static class DurableWrite extends SwiftMessage
    {
        /**
         * Pool of DurableWrite messages.
         */
        private static final SwappingListSpinLockPool<DurableWrite> ourPool =
            new SwappingListSpinLockPool<SwiftMessage.DurableWrite>(1000, 1) {

                @Override
                protected DurableWrite newInstance()
                {
                    return new DurableWrite();
                }

                @Override
                protected void prepareForReuse(DurableWrite t)
                {
                    t.setBuffer(null);
                    t.setSessionKey(SessionKey.NULL);
                }
            };

        /**
         * The session key on which this DurableWrite message is sent.
         */
        private int mySessionKey;

        /**
         * Actual data included in the DurableWrite message.
         */
        private ByteBuffer myBuffer;

        /**
         * Authenticated user.
         */
        private String myAuthenticatedUser;

        /**
         * Get a DurableWrite message from our pool of messages.
         *
         * @param buf The data content of the DurableWrite message.
         *
         * @return A new DurableWrite message with the given token and
         *         session key.
         */
        public static DurableWrite getInstance(ByteBuffer buf,
                                               int sessionKey)
        {
            return getInstance(buf, sessionKey, null);
        }

        /**
         * Get a DurableWrite message from our pool of messages.
         *
         * @param buf The data content of the DurableWrite message.
         * @param authenticatedUser The authenticated user who sent the message.
         *
         * @return A new DurableWrite message with the given token and
         *         session key.
         */
        public static DurableWrite getInstance(ByteBuffer buf,
                                               int sessionKey,
                                               String authenticatedUser)
        {
            DurableWrite write = ourPool.getInstance();

            write.setBuffer(buf);
            write.setSessionKey(sessionKey);
            write.setAuthenticatedUser(authenticatedUser);
            return write;
        }

        /**
         * Return the DurableWrite message to the pool when we are done with it.
         */
        @Override
        public void releaseInstance()
        {
            ourPool.releaseInstance(this);
        }

        /**
         * Get a DurableWrite message from our pool.
         *
         * @param buf          The data content of the DurableWrite.
         * @param authenticatedUser The authenticated user who sent the message.
         *
         * @return A new DurableWrite message with the given token and data.
         */
        private static DurableWrite initFromBuf(ByteBuffer buf,
                                                String authenticatedUser)
        {
            int sessionKey = readUnsignedByte(buf);

            //
            // Create a copy of the ByteBuffer here. Note that we will read
            // the request contents from this message later. Since the
            // NetworkLayer reuses buffer to read subsequent messages, we
            // need to create a copy of our request contents. We should
            // probably find a better place to do this.
            //
            final ByteBuffer copy =
                SwiftByteBufferPool.shared().getInstance(buf.remaining());
            copy.put(buf);
            copy.flip();

            return getInstance(copy, sessionKey, authenticatedUser);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.DURABLE_WRITE.toSerialForm());
            buf.put((byte) mySessionKey);
        }

        /**
         * Returns the size of the DurableWrite message including the
         * actual data.
         */
        @Override
        public int getSerializedLength()
        {
            return getSerializedLengthWithoutBuffer()
                   + getBuffer().remaining();
        }

        /**
         * The size of the message, in bytes, without the actual data
         * in the buffer.
         */
        public static int getSerializedLengthWithoutBuffer()
        {
            return 1 + 1;  // type + session key
        }

        /**
         * Returns the authenticated user who sent the message.
         */
        public String getAuthenticatedUser()
        {
            return myAuthenticatedUser;
        }

        /**
         * Sets the authenticated user.
         *
         * @param authenticatedUser The authenticated user.
         */
        public void setAuthenticatedUser(String authenticatedUser)
        {
            myAuthenticatedUser = authenticatedUser;
        }

        /**
         * Returns the session key on which this message was sent/received.
         */
        public int getSessionKey()
        {
            return mySessionKey;
        }

        /**
         * Sets the given value as the session key for this DurableWrite
         * message.
         *
         * @param sessionKey The value which has to be session as
         *                   session key.
         */
        private void setSessionKey(int sessionKey)
        {
            mySessionKey = sessionKey;
        }

        /**
         * Returns the the data buffer of this DurableWrite message.
         */
        @Override
        public ByteBuffer getBuffer()
        {
            return myBuffer;
        }

        /**
         * Set the given buffer as the data of this DurableWrite message.
         *
         * @param buf The buffer which has to be set as data.
         */
        private void setBuffer(ByteBuffer buf)
        {
            myBuffer = buf;
        }

        /**
         * Pretty printing.
         */
        @Override
        public String toString()
        {
            return getClass().getSimpleName() + "<" + mySessionKey + ">";
        }
    }

    /**
     * Message sent by the durable publishers as a response to the
     * DurableRequest message.
     */
    public static class DurableResponse extends SwiftMessage
    {
        /**
         * Pool of DurableResponse messages.
         */
        private static final SwappingListSpinLockPool<DurableResponse> ourPool =
            new SwappingListSpinLockPool<SwiftMessage.DurableResponse>(1000, 1) {

                @Override
                protected DurableResponse newInstance()
                {
                    return new DurableResponse();
                }

                @Override
                protected void prepareForReuse(DurableResponse t)
                {
                    t.setBuffer(null);
                    t.setRequestToken(null);
                    t.setSessionKey(SessionKey.NULL);
                }
            };

        /**
         * Actual response contents.
         */
        private ByteBuffer myBuffer;

        /**
         * The <code>RequestToken</code> included in the DurableResponse.
         */
        private RequestToken myRequestToken;

        /**
         * The session key with which this response is sent.
         */
        private int mySessionKey;

        /**
         * Get a DurableResponse message from our pool.
         *
         * @param buf          The data content of the DurableResponse.
         * @param requestToken RequestToken of this response.
         * @param sessionKey   The session key of this response message.
         *
         * @return A new DurableResponse message with the given token and data.
         */
        public static DurableResponse getInstance(
            ByteBuffer buf, RequestToken requestToken, int sessionKey)
        {
            DurableResponse response = ourPool.getInstance();

            response.setBuffer(buf);
            response.setRequestToken(requestToken);
            response.setSessionKey(sessionKey);
            return response;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void releaseInstance()
        {
            ourPool.releaseInstance(this);
        }

        /**
         * Reads the RequestToken, session key and returns a new instance
         * of DurableResponse message.
         *
         * @param buf The ByteBuffer containing the actual data.
         */
        private static DurableResponse initFromBuf(ByteBuffer buf)
        {
            RequestToken requestToken = RequestToken.read(buf);
            int sessionKey = readUnsignedByte(buf);

            //
            // Create a copy of the ByteBuffer here. Note that we will read
            // the response contents from this message later. Since the
            // NetworkLayer reuses buffer to read subsequent messages, we
            // need to create a copy of our response contents. We should
            // probably find a better place to do this.
            //
            final ByteBuffer copy =
                SwiftByteBufferPool.shared().getInstance(buf.remaining());
            copy.put(buf);
            copy.flip();

            return getInstance(copy, requestToken, sessionKey);
        }

        /**
         * Returns the RequestToken associated with this DurableResponse.
         */
        public RequestToken getRequestToken()
        {
            return myRequestToken;
        }

        /**
         * Sets the given RequestToken as the token for this response.
         */
        private void setRequestToken(RequestToken requestToken)
        {
            myRequestToken = requestToken;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.DURABLE_RESPONSE.toSerialForm());
            myRequestToken.write(buf);
            buf.put((byte) mySessionKey);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public int getSerializedLength()
        {
            return getSerializedLengthWithoutBuffer(myRequestToken) +
                   getBuffer().remaining();
        }

        /**
         * Returns the session key on which this DurableResponse message
         * was sent/received.
         */
        public int getSessionKey()
        {
            return mySessionKey;
        }

        /**
         * Sets the given value as the session key for this
         * DurableResponse message.
         *
         * @param sessionKey The value which has to be set as session key.
         */
        private void setSessionKey(int sessionKey)
        {
            mySessionKey = sessionKey;
        }

        /**
         * The size of the message, in bytes, without the actual data
         * in the buffer.
         *
         * @param token This is the token that we will be putting into
         *              the message.
         */
        public static int getSerializedLengthWithoutBuffer(RequestToken token)
        {
            return 1 + // classId
                   1 + // session key
                   token.getSerializedLength();
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public ByteBuffer getBuffer()
        {
            return myBuffer;
        }

        /**
         * Sets the given buffer as the data content of this DurableResponse
         * message.
         *
         * @param buf The ByteBuffer containing the data contents.
         */
        private void setBuffer(ByteBuffer buf)
        {
            myBuffer = buf;
        }

        /**
         * Pretty printing.
         */
        @Override
        public String toString()
        {
            return getClass().getSimpleName() + "<"
                   + myRequestToken + ":" + mySessionKey + ">";
        }
    }

    public static class Response extends SwiftMessage
    {
        private static final SwappingListSpinLockPool<Response> ourPool =
            new SwappingListSpinLockPool<SwiftMessage.Response>(1000, 1) {

                @Override
                protected Response newInstance()
                {
                    return new Response();
                }

                @Override
                protected void prepareForReuse(Response t)
                {
                    t.setBuffer(null);
                    t.setRequestToken(null);
                }
            };

        private ByteBuffer   myBuffer;
        private RequestToken myRequestToken;

        public static Response getInstance(ByteBuffer buf, RequestToken requestToken)
        {
            Response response = ourPool.getInstance();

            response.setBuffer(buf);
            response.setRequestToken(requestToken);
            return response;
        }

        @Override
        public void releaseInstance()
        {
            ourPool.releaseInstance(this);
        }

        private static void callbackFromBuf(ByteBuffer buf, Callback cb)
        {
            RequestToken requestToken = RequestToken.read(buf);
            cb.gotResponse(buf, requestToken);
        }

        public RequestToken getRequestToken()
        {
            return myRequestToken;
        }

        private void setRequestToken(RequestToken requestToken)
        {
            myRequestToken = requestToken;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.RESPONSE.toSerialForm());
            myRequestToken.write(buf);
        }

        @Override
        public int getSerializedLength()
        {
            return getSerializedLengthWithoutBuffer(myRequestToken) +
                   getBuffer().remaining();
        }

        /**
         * The size of the message, in bytes, without the actual data
         * in the buffer.
         *
         * @param token This is the token that we will be putting into
         *              the message.
         */
        public static int getSerializedLengthWithoutBuffer(RequestToken token)
        {
            return 1 + // classId
                   token.getSerializedLength();
        }

        @Override
        public ByteBuffer getBuffer()
        {
            return myBuffer;
        }

        private void setBuffer(ByteBuffer buf)
        {
            myBuffer = buf;
        }
    }

    /**
     * A RetransmissionFailedResponse is sent to indicate that the publisher
     * was unable to re-publish a set of messages.
     */
    public static class RetransmissionFailedResponse extends SwiftMessage
    {
        /**
         * Maximum size of the RetransmissionFailedResponse messages pool.
         */
        private static final int POOL_SIZE = 100;

        /**
         * Pool of RetransmissionFailedResponse messages.
         */
        private static final SwappingListSpinLockPool<RetransmissionFailedResponse> ourPool =
            new SwappingListSpinLockPool<SwiftMessage.RetransmissionFailedResponse>(POOL_SIZE, 1) {

                @Override
                protected RetransmissionFailedResponse newInstance()
                {
                    return new RetransmissionFailedResponse();
                }

                @Override
                protected void prepareForReuse(RetransmissionFailedResponse t)
                {
                    t.setStartMsgNum(MessageNum.NULL);
                    t.setEndMsgNum(MessageNum.NULL);
                }
            };

        /**
         * The message number where the failure gap starts (lowest/earliest).
         */
        private int myStartMsgNum;

        /**
         * The message number where the failure gap ends
         * (highest/last, inclusive).
         */
        private int myEndMsgNum;

        /**
         * Returns an instance of RetranmissionFailedResponse message with
         * the given start and end message numbers in the gap.
         *
         * @param startMsgNum The starting message number of failure gap.
         * @param endMsgNum The ending message number of failure gap.
         */
        public static RetransmissionFailedResponse getInstance(
            int startMsgNum, int endMsgNum)
        {
            RetransmissionFailedResponse response = ourPool.getInstance();

            response.setStartMsgNum(startMsgNum);
            response.setEndMsgNum(endMsgNum);
            return response;
        }

        private static RetransmissionFailedResponse initFromBuf(ByteBuffer buf)
        {
            int startMsgNum = buf.getInt();
            int endMsgNum = buf.getInt();
            return RetransmissionFailedResponse.getInstance(startMsgNum, endMsgNum);
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.RETRANSMISSION_FAILED_RESPONSE.toSerialForm());
            buf.putInt(myStartMsgNum);
            buf.putInt(myEndMsgNum);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + 4 + 4;
        }

        /**
         * Get the message number where the failure gap starts
         * (lowest/earliest, inclusive).
         */
        public int getStartMsgNum()
        {
            return myStartMsgNum;
        }

        /**
         * Sets the given message number as the starting message number
         * in this RetransmissionFailedResponse message.
         */
        private void setStartMsgNum(int startMsgNum)
        {
            myStartMsgNum = startMsgNum;
        }

        /**
         * Get the ending message number where the failure gap ends
         * (highest/last, inclusive).
         */
        public int getEndMsgNum()
        {
            return myEndMsgNum;
        }

        /**
         * Sets the given message number as the ending message number in
         * this RetransmissionFailedResponse message.
         */
        private void setEndMsgNum(int endMsgNum)
        {
            myEndMsgNum = endMsgNum;
        }

        @Override
        public void releaseInstance()
        {
            ourPool.releaseInstance(this);
        }

        /**
         * Pretty printing.
         */
        @Override
        public String toString()
        {
            return
                getClass().getSimpleName() + "<" +
                    MessageNum.toString(getStartMsgNum()) + "-" +
                    MessageNum.toString(getEndMsgNum()) +
                ">";
        }
    }

    /**
     * A RetransmissionResponse message is sent in response to
     * RetransmissionRequest message. A single RetransmissionResponse
     * can have multiple DurableData messages or RetransmissionFailedResponse
     * messages. Note that packing multiple messages helps in efficient use
     * of network bandwidth.
     */
    public static class RetransmissionResponse extends SwiftMessage
    {
        /**
         * Maximum size of the RetransmissionResponse messages pool.
         */
        private static final int POOL_SIZE = 1000;

        /**
         * Pool of RetransmissionResponse messages.
         */
        private static final SwappingListSpinLockPool<RetransmissionResponse> ourPool =
            new SwappingListSpinLockPool<SwiftMessage.RetransmissionResponse>(POOL_SIZE, 1) {

                @Override
                protected RetransmissionResponse newInstance()
                {
                    return new RetransmissionResponse();
                }

                @Override
                protected void prepareForReuse(RetransmissionResponse t)
                {
                    t.setMessages(null);
                    t.setSessionKey(SessionKey.NULL);
                }
            };

        /**
         * The retransmitted messages.
         */
        private List<SwiftMessage> myMessages;

        private int mySessionKey;

        /**
         * Returns a new instance of RetransmissionResponse message with the
         * given session key and list of retransmission messages.
         *
         * @param messages The list of messages to be retransmitted.
         * @param sessionKey The session key in the messages.
         */
        public static RetransmissionResponse getInstance(
            List<SwiftMessage> messages, int sessionKey)
        {
            RetransmissionResponse response = ourPool.getInstance();

            response.setMessages(messages);
            response.setSessionKey(sessionKey);
            return response;
        }

        private static RetransmissionResponse initFromBuf(ByteBuffer rcvdBuffer)
        {
            int sessionKey = readUnsignedByte(rcvdBuffer);

            // Next four bytes represent the count of individual messages
            // in this retransmission bundle.
            int count = rcvdBuffer.getInt();

            ArrayList<SwiftMessage> events = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {

                // Read the serialized length of the next message.
                int serializedLength = rcvdBuffer.getInt();
                int startPos = rcvdBuffer.position();

                ByteBuffer singleMsg =
                    SwiftByteBufferPool.shared().getInstance(serializedLength);

                // Read the complete message into a new ByteBuffer.
                for (int pos = startPos; pos < startPos + serializedLength; pos++) {
                    singleMsg.put(rcvdBuffer.get());
                }
                singleMsg.flip();

                // Get the message type here.
                MessageType msgType =
                    SwiftMessage.getMessageType(singleMsg);

                SwiftMessage message;

                //
                // A single RetransmissionResponse can have multiple
                // DurableData messages or RetransmissionFailedResponse
                // messages. Note that packing multiple messages helps in
                // efficient use of network bandwidth.
                //
                if (msgType == MessageType.DURABLE_DATA) {
                    message = DurableData.initFromBuf(singleMsg);
                }
                else if (msgType == MessageType.RETRANSMISSION_FAILED_RESPONSE) {
                    message = RetransmissionFailedResponse.initFromBuf(singleMsg);
                }
                else {
                    return null;
                }

                if (message != null) {
                    events.add(message);
                }

                SwiftByteBufferPool.shared().releaseInstance(singleMsg);
            }

            return RetransmissionResponse.getInstance(events, sessionKey);
        }

        /**
         * Get the session key.
         */
        public int getSessionKey()
        {
            return mySessionKey;
        }

        /**
         * Sets the given value as the session key of this
         * RetransmissionResponse message.
         */
        private void setSessionKey(int sessionKey)
        {
            mySessionKey = sessionKey;
        }

        /**
         * Returns the list of messages in this retransmission response.
         */
        public List<SwiftMessage> getMessages()
        {
            return myMessages;
        }

        /**
         * Sets the given list of messages as the retransmission messages
         * list in this RetransmissionResponse message.
         */
        private void setMessages(List<SwiftMessage> messages)
        {
            myMessages = messages;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.RETRANSMISSION_RESPONSE.toSerialForm());

            buf.put((byte) mySessionKey);
            buf.putInt(myMessages.size());

            for (int i = 0; i < myMessages.size(); i++) {
                SwiftMessage msg = myMessages.get(i);

                buf.putInt(msg.getSerializedLength());

                // Write the message type and the message fields.
                msg.write(buf);

                // Note that msg.write() doesn't really write the message
                // buffer contents. So, we need to write that as well.
                // msg.getBuffer() would be null if this message is
                // RetransmissionFailedResponse.
                if (msg.getBuffer() != null) {
                    buf.put(msg.getBuffer());
                }
            }
        }

        @Override
        public int getSerializedLength()
        {
            int size = 1 +  // type
                1 + // session key
                4;  // number of messages in the bundle

            for (int i = 0; i < myMessages.size(); i++) {
                SwiftMessage msg = myMessages.get(i);
                size = size + 4 + msg.getSerializedLength();
            }

            return size;
        }

        @Override
        public void releaseInstance()
        {
            ourPool.releaseInstance(this);
        }

        @Override
        public String toString()
        {
            return getClass().getSimpleName()
                   + "<SESSION_KEY=" + mySessionKey
                   + ",NUM_MSGS=" + myMessages.size() + ">";
        }
    }

    /**
     * Message sent by resolver to the receiver to indicate that it can
     * start receiving messages on the corresponding namespace.
     */
    public static class ReceiverChannelId extends SwiftMessage
    {
        /**
         * The subscribed namespace.
         */
        private final String myNamespace;

        /**
         * ChannelId corresponding to the subscribed namespace.
         */
        private final ChannelId myChannelId;

        /**
         * The transport to be used for receiving messages on the subscribed
         * namespace.
         */
        private final TransportType myTransport;

        /**
         * The multicast address to be used for receiving messages on the
         * subscribed namespace.
         */
        private final InetAddress myMulticastAddress;

        /**
         * Constructor.
         *
         * @param namespace The subscribed namespace.
         * @param channelId ChannelId corresponding to the subscribed namespace.
         * @param transport The transport to be used for receiving messages
         *                  on the given namespace.
         * @param mcastAddress The multicast address to be used for receiving
         *                     messages on the given namespace.
         */
        public ReceiverChannelId(String namespace,
                                 ChannelId channelId,
                                 TransportType transport,
                                 InetAddress mcastAddress)
        {
            myChannelId        = channelId;
            myNamespace        = namespace;
            myTransport        = transport;
            myMulticastAddress = mcastAddress;
        }

        /**
         * Reads a ReceiverChannelId message from the given ByteBuffer.
         *
         * @param buf ByteBuffer to read the message from.
         * @return ReceiverChannelId message read from the given ByteBuffer.
         */
        private static ReceiverChannelId initFromBuf(ByteBuffer buf)
        {
            String        namespace = bufferToString(buf);
            ChannelId     chId      = ChannelId.read(buf);
            TransportType transport = TransportType.fromSerialForm(buf.get());
            InetAddress   mcastAddr = null;

            // If the transport type is multicast, we need to read the
            // multicast address information as well from the buffer.
            if (transport == TransportType.MULTICAST) {
                mcastAddr = readInetAddress(buf);
            }

            return new ReceiverChannelId(namespace, chId, transport, mcastAddr);
        }

        /**
         * Returns the subscribed namespace.
         */
        public String getNamespace()
        {
            return myNamespace;
        }

        /**
         * Returns the ChannelId corresponding to the given subscribed
         * namespace.
         */
        public ChannelId getChannelId()
        {
            return myChannelId;
        }

        /**
         * Returns the transport to be used for receiving messages on the
         * given namespace.
         */
        public TransportType getTransport()
        {
            return myTransport;
        }

        /**
         * Returns the multicast address to be used for receiving messages
         * on the given namespace.
         */
        public InetAddress getMulticastAddress()
        {
            return myMulticastAddress;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.RECEIVER_CHANNEL_ID.toSerialForm());

            stringToBuffer(myNamespace, buf);
            myChannelId.write(buf);
            buf.put(myTransport.serialForm);

            // If the transport type is multicast, we should also
            // write the multicast address information to the buffer.
            if (myTransport == TransportType.MULTICAST) {
                buf.put(myMulticastAddress.getAddress());
            }
        }

        /**
         * Returns the length of this message in serialized form.
         */
        @Override
        public int getSerializedLength()
        {
            int mcastAddrLen = 0;

            // If the transport type is multicast, we should also
            // account for the length of the multicast address.
            if (myTransport == TransportType.MULTICAST) {
                mcastAddrLen = 4;
            }

            return 1 + // classId
                   serializedStringLength(myNamespace) +
                   myChannelId.getSerializedLength() +
                   1 + mcastAddrLen; // transport and multicast address
        }
    }

    public static class DurablePublishRequest extends SwiftMessage
    {
        private final ClientId myClientId;
        private final String myNamespace;
        private final InetAddress myMulticastAddress;

        /**
         * The Action requested.
         */
        private final NamespaceRegistrationAction myAction;

        /**
         * The client request key, used to identify the client
         * that made the initial registration in case the original
         * client dies before receiving the Resolver's response.
         */
        private final long myClientRequestKey;

        /**
         * Transport to be used for publishing on the given namespace.
         */
        private final TransportType myTransport;

        /**
         * The expected session key.
         */
        private final int mySessionKey;

        /**
         * Snapshot location for this namespace.
         */
        private final String mySnapshotLocation;

        /**
         * Constructor.
         */
        public DurablePublishRequest(ClientId clientId,
                                     String namespace,
                                     TransportType transport,
                                     InetAddress mcastAddr,
                                     NamespaceRegistrationAction action,
                                     long clientRequestKey,
                                     int sessionKey,
                                     String snapshotLocation)
        {
            myClientId         = clientId;
            myNamespace        = namespace;
            myTransport        = transport;
            myMulticastAddress = mcastAddr;
            myAction           = action;
            myClientRequestKey = clientRequestKey;
            mySessionKey       = sessionKey;
            mySnapshotLocation = snapshotLocation;
        }

        private static DurablePublishRequest initFromBuf(ByteBuffer buf)
        {
            ClientId    clientId    = ClientId.read(buf);
            String      namespace   = bufferToString(buf);
            TransportType transport = TransportType.fromSerialForm(buf.get());

            InetAddress mcastAddr   = null;

            // If the transport type is multicast, we need to read the
            // multicast address information as well from the buffer.
            if (transport == TransportType.MULTICAST) {
                mcastAddr = readInetAddress(buf);
            }

            NamespaceRegistrationAction action = null;
            try {
                action =
                    NamespaceRegistrationAction.getAction(buf.get());
            }
            catch (Exception e) {
                throw new RuntimeException(e);
            }

            long clientRequestKey = buf.getLong();
            int sessionKey        = readUnsignedByte(buf);
            String snapshotLocation = bufferToNullableString(buf);

            return new DurablePublishRequest(clientId, namespace,
                                             transport, mcastAddr,
                                             action, clientRequestKey,
                                             sessionKey, snapshotLocation);

        }

        public InetAddress getMulticastAddress()
        {
            return myMulticastAddress;
        }

        public ClientId getClientId()
        {
            return myClientId;
        }

        public String getNamespace()
        {
            return myNamespace;
        }

        public String getSnapshotLocation()
        {
            return mySnapshotLocation;
        }

        public TransportType getTransport()
        {
            return myTransport;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.DURABLE_PUBLISH_REQUEST.toSerialForm());

            myClientId.write(buf);
            stringToBuffer(myNamespace, buf);
            buf.put(myTransport.serialForm);

            // If the transport type is multicast, we should also
            // write the multicast address information to the buffer.
            if (myTransport == TransportType.MULTICAST) {
                buf.put(myMulticastAddress.getAddress());
            }

            buf.put(myAction.getExternalId());
            buf.putLong(myClientRequestKey);
            buf.put((byte) mySessionKey);
            nullableStringToBuffer(mySnapshotLocation, buf);
        }

        @Override
        public int getSerializedLength()
        {
            int mcastAddrLen = 0;

            // If the transport type is multicast, we should also
             // account for the length of the multicast address.
            if (myTransport == TransportType.MULTICAST) {
                mcastAddrLen = 4;
            }

            return 1 + // class Id
                myClientId.getSerializedLength() +
                serializedStringLength(myNamespace) +
                1 + // transport type
                mcastAddrLen + // Multicast Address
                1 + // registration action
                8 + // client request key
                1 + // session key
                serializedNullableStringLength(mySnapshotLocation);
        }

        /**
         * Get the application that is making this request.
         */
        public String getAppName()
        {
            return myClientId.getAppId();
        }

        /**
         * Get the requested action to take before generating the response.
         */
        public NamespaceRegistrationAction getAction()
        {
            return myAction;
        }

        /**
         * Get the client request key, which is used to identify this
         * request in case the client sending it dies before receiving
         * the response.
         */
        public long getClientRequestKey()
        {
            return myClientRequestKey;
        }

        /**
         * Get the session key to match with the current registered session,
         * for use in UPDATE action only.
         */
        public int getSessionKey()
        {
            return mySessionKey;
        }

        @Override
        public String toString()
        {
            return getClass().getSimpleName()
                   + "<" + myNamespace
                   + ":" + myTransport
                   + ":" + myMulticastAddress
                   + ",CLIENT_ID=" + myClientId
                   + ",SESSION_KEY=" + mySessionKey
                   + ",ACTION=" + myAction
                   + ",CLIENT_REQ_KEY=" + myClientRequestKey
                   + ",SNAPSHOT_LOCATION=" + mySnapshotLocation + ">";
        }
    }

    public static class DurablePublishResponse extends SwiftMessage
    {
        private final String myNamespace;

        /**
         * ChannelId corresponding to the published namespace.
         */
        private final ChannelId myChannelId;

        /**
         * The ClientId of the process to which this response is being sent.
         */
        private final ClientId myClientId;

        /**
         * The status of this registration.
         */
        private final NamespaceRegistrationStatus myStatus;

        /**
         * The expected session key, for UPDATE and REMOVE actions.
         */
        private final int mySessionKey;

        public DurablePublishResponse(String namespace,
                                      ChannelId channelId,
                                      NamespaceRegistrationStatus status,
                                      int sessionKey,
                                      ClientId clientId)
        {
            myNamespace        = namespace;
            myChannelId        = channelId;
            myClientId         = clientId;
            myStatus           = status;
            mySessionKey       = sessionKey;
        }

        private static DurablePublishResponse initFromBuf(ByteBuffer buf)
        {
            String  namespace   = bufferToString(buf);
            ChannelId channelId = ChannelId.read(buf);
            ClientId clientId   = ClientId.read(buf);

            NamespaceRegistrationStatus status = null;
            try {
                status =
                    NamespaceRegistrationStatus.statusForExternalId(buf.get());
            }
            catch (Exception e) {
                throw new RuntimeException(e);
            }

            int sessionKey = readUnsignedByte(buf);

            return new DurablePublishResponse(namespace, channelId,
                                              status, sessionKey,
                                              clientId);
        }

        /**
         * Returns the ChannelId corresponding to the published namespace.
         */
        public ChannelId getChannelId()
        {
            return myChannelId;
        }

        public String getNamespace()
        {
            return myNamespace;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.DURABLE_PUBLISH_RESPONSE.toSerialForm());

            stringToBuffer(myNamespace, buf);
            myChannelId.write(buf);
            myClientId.write(buf);
            buf.put(myStatus.getExternalId());
            buf.put((byte) mySessionKey);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // class Id
                serializedStringLength(myNamespace) +
                myChannelId.getSerializedLength() +
                myClientId.getSerializedLength() +
                1 +  // registration status
                1; // session key
        }

        /**
         * Get the ClientId of the process that is making this request.
         */
        public ClientId getClientId()
        {
            return myClientId;
        }

        /**
         * Get the requested action to take before generating the response.
         */
        public NamespaceRegistrationStatus getStatus()
        {
            return myStatus;
        }

        /**
         * Get the session key to match with the current registered session,
         * for use in UPDATE and REMOVE actions only.
         */
        public int getSessionKey()
        {
            return mySessionKey;
        }

        @Override
        public String toString()
        {
            return getClass().getSimpleName()
                   + "<" + myNamespace
                   + ",CHANNEL_ID=" + myChannelId
                   + ",CLIENT_ID=" + myClientId
                   + ",STATUS=" + myStatus
                   + ",SESSION_KEY=" + mySessionKey + ">";
        }
    }

    public static class PublisherRegistrationStatus extends SwiftMessage
    {
        private final ClientId myClientId;

        /**
         * The status of this registration.
         */
        private final NamespaceRegistrationStatus myStatus;

        public PublisherRegistrationStatus(ClientId clientId,
                                           NamespaceRegistrationStatus status)
        {
            myClientId         = clientId;
            myStatus           = status;
        }

        private static PublisherRegistrationStatus initFromBuf(ByteBuffer buf)
        {
            ClientId clientId = ClientId.read(buf);
            NamespaceRegistrationStatus status = null;

            try {
                status =
                    NamespaceRegistrationStatus.statusForExternalId(buf.get());
            }
            catch (Exception e) {
                throw new RuntimeException(e);
            }

            return new PublisherRegistrationStatus(clientId, status);
        }

        public ClientId getClientId()
        {
            return myClientId;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.PUBLISHER_REGISTRATION_STATUS.toSerialForm());
            myClientId.write(buf);
            buf.put(myStatus.getExternalId());
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // class Id
                myClientId.getSerializedLength() +
                1;
        }

        /**
         * Get the requested action to take before generating the response.
         */
        public NamespaceRegistrationStatus getStatus()
        {
            return myStatus;
        }

        @Override
        public String toString()
        {
            return getClass().getSimpleName()
                   + "<CLIENT_ID=" + myClientId
                   + ",STATUS=" + myStatus + ">";
        }
    }

    public static class DurableUnpublishRequest extends SwiftMessage
    {
        private final ClientId myClientId;
        private final String myNamespace;

        /**
         * Transport to be used for publishing on the given namespace.
         */
        private final TransportType myTransport;

        public DurableUnpublishRequest(ClientId clientId,
                                       String namespace,
                                       TransportType transport)
        {
            myClientId         = clientId;
            myNamespace        = namespace;
            myTransport        = transport;
        }

        private static DurableUnpublishRequest initFromBuf(ByteBuffer buf)
        {
            ClientId    clientId    = ClientId.read(buf);
            String      namespace   = bufferToString(buf);
            TransportType transport = TransportType.fromSerialForm(buf.get());

            return new DurableUnpublishRequest(clientId,
                                               namespace,
                                               transport);
        }

        public ClientId getClientId()
        {
            return myClientId;
        }

        public String getNamespace()
        {
            return myNamespace;
        }

        /**
         * Returns the transport to be used for publishing on the given
         * namespace.
         */
        public TransportType getTransport()
        {
            return myTransport;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.DURABLE_UNPUBLISH_REQUEST.toSerialForm());
            myClientId.write(buf);
            stringToBuffer(myNamespace, buf);
            buf.put(myTransport.serialForm);
        }

        @Override
        public int getSerializedLength()
        {
            return 1 + // class Id
                myClientId.getSerializedLength() +
                serializedStringLength(myNamespace) +
                1;
        }

        /**
         * Get the application that is making this request.
         */
        public String getAppName()
        {
            return myClientId.getAppId();
        }

        @Override
        public String toString()
        {
            return getClass().getSimpleName()
                   + "<" + myNamespace
                   + ":" + myTransport
                   + ",CLIENT_ID=" + myClientId + ">";
        }
    }

    /**
     * Message sent by resolver to a regex subscriber indicating the
     * ChannelId for the corresponding regex namespace.
     */
    public static class RegexChannelId extends SwiftMessage
    {
        /**
         * The subscribed regex namespace.
         */
        private final String myNamespace;

        /**
         * ChannelId corresponding to the subscribed regex namespace.
         */
        private final ChannelId myChannelId;

        /**
         * Constructor.
         *
         * @param namespace The regex namespace.
         * @param channelId ChannelId corresponding to the given regex namespace.
         */
        public RegexChannelId(String namespace, ChannelId channelId)
        {
            myNamespace = namespace;
            myChannelId = channelId;
        }

        /**
         * Reads a RegexChannelId message from the given ByteBuffer.
         *
         * @param buf ByteBuffer to read the message from.
         * @return RegexChannelId message read from the given ByteBuffer.
         */
        private static RegexChannelId initFromBuf(ByteBuffer buf)
        {
            String    namespace = bufferToString(buf);
            ChannelId channelId = ChannelId.read(buf);
            return new RegexChannelId(namespace, channelId);
        }

        /**
         * Returns the regex namespace.
         */
        public String getNamespace()
        {
            return myNamespace;
        }

        /**
         * Returns the ChannelId corresponding to the given regex namespace.
         */
        public ChannelId getChannelId()
        {
            return myChannelId;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.REGEX_CHANNEL_ID.toSerialForm());
            stringToBuffer(myNamespace, buf);
            myChannelId.write(buf);
        }

        /**
         * Returns the length of this message in serialized form.
         */
        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   serializedStringLength(myNamespace) +
                   myChannelId.getSerializedLength();
        }
    }

    /**
     * A NotifyMulticastPublishRejected message is sent by DomainResolver
     * to notify a publisher that the namespace is already being published
     * over another multicast address.
     */
    public static class NotifyMulticastPublishRejected extends SwiftMessage
    {
        /**
         * The namespace on which the publisher is trying to publish.
         */
        private final String myNamespace;

        /**
         * The multicast address over which the given namespace is already
         * being published.
         */
        private final InetAddress myExistingMulticastAddress;

        /**
         * Constructor.
         *
         * @param namespace The namespace on which the publisher
         *                  is trying to publish.
         * @param existingMcastAddr The multicast address over which the
         *                          given namespace is being published.
         */
        public NotifyMulticastPublishRejected(String namespace,
                                              InetAddress existingMcastAddr)
        {
            myNamespace                = namespace;
            myExistingMulticastAddress = existingMcastAddr;
        }

        /**
         * Reads a NotifyMulticastPublishRejected message from given ByteBuffer.
         *
         * @param buf ByteBuffer to read the message from.
         * @return NotifyMulticastPublishRejected message read from the given
         *         ByteBuffer.
         */
        private static NotifyMulticastPublishRejected initFromBuf(ByteBuffer buf)
        {
            String      namespace = bufferToString(buf);
            InetAddress mcastAddr = readInetAddress(buf);
            return new NotifyMulticastPublishRejected(namespace, mcastAddr);
        }

        /**
         * Returns the namespace on which the publisher is trying to publish.
         */
        public String getNamespace()
        {
            return myNamespace;
        }

        /**
         * Returns the multicast address over which the given namespace
         * is being published.
         */
        public InetAddress getExistingMulticastAddress()
        {
            return myExistingMulticastAddress;
        }

        /**
         * Writes the contents of this message to the given ByteBuffer.
         *
         * @param buf ByteBuffer to which this message is to be written.
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.NOTIFY_MCAST_PUBLISH_REJECTED.toSerialForm());
            stringToBuffer(myNamespace, buf);
            buf.put(myExistingMulticastAddress.getAddress());
        }

        /**
         * Returns the length of this message in serialized form.
         */
        @Override
        public int getSerializedLength()
        {
            return 1 + // class Id
                   serializedStringLength(myNamespace) +
                   4; // Multicast Address
        }
    }

    /**
     * ClientVersionMismatch message is sent by CentralResolver to client if
     * it detects a mismatch in the SWIFT version being used.
     *
     * <p>This helps clients to detect any incompatibility with the resolver
     * protocol or message format and abort.
     */
    public static class ClientVersionMismatch extends SwiftMessage
    {
        /**
         * SWIFT version being used by CentralResolver.
         */
        private final byte myResolverVersion;

        /**
         * Constructor.
         *
         * @param version The SWIFT version being used by CentralResolver.
         */
        public ClientVersionMismatch(byte version)
        {
            myResolverVersion = version;
        }

        /**
         * Reads a ClientVersionMismatch message from given ByteBuffer.
         *
         * @param buf ByteBuffer to read the message from.
         * @return ClientVersionMismatch message read from the given
         *         ByteBuffer.
         */
        private static ClientVersionMismatch initFromBuf(ByteBuffer buf)
        {
            return new ClientVersionMismatch(buf.get());
        }

        /**
         * Returns the SWIFT version being used by CentralResolver.
         */
        public byte getResolverVersion()
        {
            return myResolverVersion;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.CLIENT_VERSION_MISMATCH.toSerialForm());
            buf.put(myResolverVersion);
        }

        /**
         * Returns the length of this message in serialized form.
         */
        @Override
        public int getSerializedLength()
        {
            return 1 + 1; // class Id and resolver's version
        }
    }

    /**
     * A SnapshotLocationServerInfo message is sent by DomainResolvers
     * to the CentralResolver. This has information related to the
     * DomainResolver's snapshot location server.
     */
    public static class SnapshotLocationServerInfo extends SwiftMessage
    {
        /**
         * The domain.
         */
        private final String myDomain;

        /**
         * The snapshot location server address corresponding to the
         * given domain.
         */
        private final InetSocketAddress mySnapshotLocationServerAddress;

        /**
         * Constructor.
         *
         * @param domain The given domain.
         * @param snapshotLocationServer The snapshot location server address
         *                               corresponding to the given domain.
         */
        public SnapshotLocationServerInfo(
            String domain, InetSocketAddress snapshotLocationServer)
        {
            myDomain = domain;
            mySnapshotLocationServerAddress = snapshotLocationServer;
        }

        /**
         * Reads a SnapshotLocationServerInfo message from the given ByteBuffer.
         *
         * @param buf The given ByteBuffer.
         * @return The SnapshotLocationServerInfo message read.
         */
        private static SnapshotLocationServerInfo initFromBuf(ByteBuffer buf)
        {
            final String domain = bufferToString(buf);
            final InetSocketAddress snapshotLocationServerAddr =
                readInetSocketAddress(buf);

            return new SnapshotLocationServerInfo(
                domain, snapshotLocationServerAddr);
        }

        /**
         * Gets the domain.
         */
        public String getDomain()
        {
            return myDomain;
        }

        /**
         * Gets the address of the snapshot location server.
         */
        public InetSocketAddress getSnapshotLocationServerAddress()
        {
            return mySnapshotLocationServerAddress;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.SNAPSHOT_LOCATION_SERVER_INFO.toSerialForm());
            stringToBuffer(myDomain, buf);
            writeInetSocketAddress(mySnapshotLocationServerAddress, buf);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public int getSerializedLength()
        {
            return 1 // class Id
                + serializedStringLength(myDomain) // domain name
                + serializedInetSocketAddressLength(mySnapshotLocationServerAddress);
        }
    }

    /**
     * A NotifySnapshotLocationServerInfo message is sent by CentralResolver.
     * This has the snapshot location server address information for all the
     * DomainResolvers registered with the CentralResolver.
     */
    public static class NotifySnapshotLocationServerInfo extends SwiftMessage
    {
        /**
         * Map from the domain name to the corresponding DomainResolver's
         * snapshot location server.
         */
        private final Map<String, InetSocketAddress>
            mySnapshotLocationServerAddressMap;

        /**
         * Constructor.
         */
        public NotifySnapshotLocationServerInfo(
            Map<String, InetSocketAddress> snapshotLocationServerAddrMap)
        {
            mySnapshotLocationServerAddressMap = snapshotLocationServerAddrMap;
        }

        /**
         * Reads a NotifySnapshotLocationServerInfo message from the given
         * ByteBuffer.
         *
         * @param buf The given ByteBuffer.
         * @return The NotifySnapshotLocationServerInfo message read.
         */
        private static NotifySnapshotLocationServerInfo initFromBuf(
            ByteBuffer buf)
        {
            final int size = buf.getInt();

            HashMap<String, InetSocketAddress> snapshotLocationServerAddrMap =
                new HashMap<>(size);

            for (int i = 0; i < size; i++) {

                String domain = bufferToString(buf);
                InetSocketAddress snapshotLocationServerAddress =
                    readInetSocketAddress(buf);

                snapshotLocationServerAddrMap.put(
                    domain, snapshotLocationServerAddress
                );
            }

            return new NotifySnapshotLocationServerInfo(
                snapshotLocationServerAddrMap);
        }

        /**
         * Returns the mapping that associates the domain name to the
         * corresponding DomainResolver's snapshot location server.
         */
        public Map<String, InetSocketAddress> getSnapshotLocationServerAddressMap()
        {
            return mySnapshotLocationServerAddressMap;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.NOTIFY_SNAPSHOT_LOCATION_SERVER_INFO.toSerialForm());

            buf.putInt(mySnapshotLocationServerAddressMap.size());

            for (Map.Entry<String, InetSocketAddress> entry :
                mySnapshotLocationServerAddressMap.entrySet())
            {
                stringToBuffer(entry.getKey(), buf);
                writeInetSocketAddress(entry.getValue(), buf);
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public int getSerializedLength()
        {
            int serializedLength =
                1 + 4; // Class Id and map size

            for (Map.Entry<String, InetSocketAddress> entry :
                mySnapshotLocationServerAddressMap.entrySet())
            {
                serializedLength +=
                    serializedStringLength(entry.getKey())
                    + serializedInetSocketAddressLength(entry.getValue());
            }

            return serializedLength;
        }
    }

    /**
     * A ClientStats message is sent by the clients to a centralized
     * SWIFT stats monitoring server.
     */
    public static class ClientStats extends SwiftMessage
    {
        /**
         * ClientId of the Client sending this message.
         */
        private final ClientId myClientId;

        /**
         * SwiftPublisherStats instance to hold the most recent
         * publisher stats.
         */
        private final SwiftPublisherStats myRecentPublisherStats;

        /**
         * SwiftsubscriberStats instance to hold the most recent
         * subscriber stats.
         */
        private final SwiftSubscriberStats myRecentSubscriberStats;

        /**
         * SwiftPublisherStats instance to hold the total publisher
         * stats.
         */
        private final SwiftPublisherStats myTotalPublisherStats;

        /**
         * SwiftSubscriberStats instance to hold the total subscriber
         * stats.
         */
        private final SwiftSubscriberStats myTotalSubscriberStats;

        /**
         * SwiftSourceSessionStats instance to hold the recent stats for
         * all source sessions.
         */
        private final SwiftSourceSessionStats myRecentSourceSessionStats;

        /**
         * SwiftReceiverSessionStats instance to hold the recent stats
         * for all receiver sessions.
         */
        private final SwiftReceiverSessionStats myRecentReceiverSessionStats;

        /**
         * SwiftSourceSessionStats instance to hold the total stats for
         * all source sessions.
         */
        private final SwiftSourceSessionStats myTotalSourceSessionStats;

        /**
         * SwiftReceiverSessionStats instance to hold the total stats
         * for all receiver sessions.
         */
        private final SwiftReceiverSessionStats myTotalReceiverSessionStats;

        /**
         * Counter holding the number of noTopic messages received
         * in the recent interval.
         */
        private final long myRecentNoTopicMsgsReceived;

        /**
         * Counter holding the total number of noTopic messages received.
         */
        private final long myTotalNoTopicMsgsReceived;

        /**
         * Counter holding the number of invalid header messages received
         * in the recent interval.
         */
        private final long myRecentInvalidHeaderMsgsReceived;

        /**
         * Constructor.
         */
        public ClientStats(ClientId clientId,
                           SwiftPublisherStats recentPubStats,
                           SwiftSubscriberStats recentSubStats,
                           SwiftPublisherStats totalPubStats,
                           SwiftSubscriberStats totalSubStats,
                           SwiftSourceSessionStats recentSrcSessionStats,
                           SwiftReceiverSessionStats recentRcvSessionStats,
                           SwiftSourceSessionStats totalSrcSessionStats,
                           SwiftReceiverSessionStats totalRcvSessionStats,
                           long recentNoTopicMessagesRcvd,
                           long totalNoTopicMessagesRcvd,
                           long recentInvalidHeaderMsgsRcvd)
        {
            myClientId                        = clientId;
            myRecentPublisherStats            = recentPubStats;
            myRecentSubscriberStats           = recentSubStats;
            myTotalPublisherStats             = totalPubStats;
            myTotalSubscriberStats            = totalSubStats;
            myRecentSourceSessionStats        = recentSrcSessionStats;
            myRecentReceiverSessionStats      = recentRcvSessionStats;
            myTotalSourceSessionStats         = totalSrcSessionStats;
            myTotalReceiverSessionStats       = totalRcvSessionStats;
            myRecentNoTopicMsgsReceived       = recentNoTopicMessagesRcvd;
            myTotalNoTopicMsgsReceived        = totalNoTopicMessagesRcvd;
            myRecentInvalidHeaderMsgsReceived = recentInvalidHeaderMsgsRcvd;
        }

        @Override
        public int getSerializedLength()
        {
            return 1
                + myClientId.getSerializedLength()
                + myRecentPublisherStats.getSerializedLength()
                + myRecentSubscriberStats.getSerializedLength()
                + myTotalPublisherStats.getSerializedLength()
                + myTotalSubscriberStats.getSerializedLength()
                + myRecentSourceSessionStats.getSerializedLength()
                + myRecentReceiverSessionStats.getSerializedLength()
                + myTotalSourceSessionStats.getSerializedLength()
                + myTotalReceiverSessionStats.getSerializedLength()
                + 8  // Recent noTopic messages
                + 8  // Total noTopic messages
                + 8; // Recent invalid header messages
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.CLIENT_STATS.toSerialForm());
            myClientId.write(buf, true);
            myRecentPublisherStats.write(buf);
            myRecentSubscriberStats.write(buf);
            myTotalPublisherStats.write(buf);
            myTotalSubscriberStats.write(buf);
            myRecentSourceSessionStats.write(buf);
            myRecentReceiverSessionStats.write(buf);
            myTotalSourceSessionStats.write(buf);
            myTotalReceiverSessionStats.write(buf);
            buf.putLong(myRecentNoTopicMsgsReceived);
            buf.putLong(myTotalNoTopicMsgsReceived);
            buf.putLong(myRecentInvalidHeaderMsgsReceived);
        }

        /**
         * Reads a ClientStats message from the given ByteBuffer.
         *
         * @param buf The given ByteBuffer.
         * @return The Constructed ClientStats Message.
         */
        public static ClientStats initFromBuf(ByteBuffer buf)
        {
            ClientId clientId = ClientId.read(buf);

            // Read the stats info from this buffer.
            SwiftPublisherStats recentPubStats  = SwiftPublisherStats.read(buf);
            SwiftSubscriberStats recentSubStats = SwiftSubscriberStats.read(buf);
            SwiftPublisherStats totalPubStats   = SwiftPublisherStats.read(buf);
            SwiftSubscriberStats totalSubStats  = SwiftSubscriberStats.read(buf);

            SwiftSourceSessionStats recentSrcStats   = SwiftSourceSessionStats.read(buf);
            SwiftReceiverSessionStats recentRcvStats = SwiftReceiverSessionStats.read(buf);
            SwiftSourceSessionStats totalSrcStats    = SwiftSourceSessionStats.read(buf);
            SwiftReceiverSessionStats totalRcvStats  = SwiftReceiverSessionStats.read(buf);

            long recentNoTopicMsgsRcvd       = buf.getLong();
            long totalNoTopicMsgsRcvd        = buf.getLong();
            long recentInvalidHeaderMsgsRcvd = buf.getLong();

            return new ClientStats(clientId,
                                   recentPubStats,
                                   recentSubStats,
                                   totalPubStats,
                                   totalSubStats,
                                   recentSrcStats,
                                   recentRcvStats,
                                   totalSrcStats,
                                   totalRcvStats,
                                   recentNoTopicMsgsRcvd,
                                   totalNoTopicMsgsRcvd,
                                   recentInvalidHeaderMsgsRcvd);
        }

        /**
         * Returns the ClientID of the client sending this message.
         */
        public ClientId getClientId()
        {
            return myClientId;
        }

        /**
         * Returns the recent publisher stats in this SWIFT message.
         */
        public SwiftPublisherStats getRecentPublisherStats()
        {
            return myRecentPublisherStats;
        }

        /**
         * Returns the recent subscriber stats in this SWIFT message.
         */
        public SwiftSubscriberStats getRecentSubscriberStats()
        {
            return myRecentSubscriberStats;
        }

        /**
         * Returns the total publisher stats in this SWIFT message.
         */
        public SwiftPublisherStats getTotalPublisherStats()
        {
            return myTotalPublisherStats;
        }

        /**
         * Returns the total subscriber stats in this SWIFT message.
         */
        public SwiftSubscriberStats getTotalSubscriberStats()
        {
            return myTotalSubscriberStats;
        }

        /**
         * Returns the recent source session stats in this SWIFT Message.
         */
        public SwiftSourceSessionStats getRecentSourceSessionStats()
        {
            return myRecentSourceSessionStats;
        }

        /**
         * Returns the recent receiver session stats in this SWIFT Message.
         */
        public SwiftReceiverSessionStats getRecentReceiverSessionStats()
        {
            return myRecentReceiverSessionStats;
        }

        /**
         * Returns the total source session stats in this SWIFT Message.
         */
        public SwiftSourceSessionStats getTotalSourceSessionStats()
        {
            return myTotalSourceSessionStats;
        }

        /**
         * Returns the total receiver session stats in this SWIFT Message.
         */
        public SwiftReceiverSessionStats getTotalReceiverSessionStats()
        {
            return myTotalReceiverSessionStats;
        }

        /**
         * Returns the number of noTopic messages received in the recent
         * interval.
         */
        public long getRecentNoTopicMsgsRcvd()
        {
            return myRecentNoTopicMsgsReceived;
        }

        /**
         * Returns the total number of noTopic messages received.
         */
        public long getTotalNoTopicMsgsRcvd()
        {
            return myTotalNoTopicMsgsReceived;
        }

        /**
         * Returns the number of invalid header messages received
         * in the recent interval.
         */
        public long getRecentInvalidHeaderMsgsRcvd()
        {
            return myRecentInvalidHeaderMsgsReceived;
        }
    }

    /**
     * A ResolverStats message is sent by a Resolver to a centralized
     * SWIFT stats monitoring server.
     */
    public static class ResolverStats extends SwiftMessage
    {
        /**
         * ClientID of the Resolver sending this message.
         */
        private final ClientId myResolverId;

        /**
         * Domain being managed by this Resolver.
         */
        private final String myDomain;

        /**
         * Set of namespace related information sent by this resolver.
         */
        private final Set<NamespaceInfo> myNamespaceInfoSet;

        /**
         * Constructor
         */
        public ResolverStats(ClientId resolverId,
                             String domain,
                             Set<NamespaceInfo> namespaceInfoSet)
        {
            myResolverId = resolverId;
            myDomain = domain;
            myNamespaceInfoSet = namespaceInfoSet;
        }

        @Override
        public int getSerializedLength()
        {
            int size = 1 //ClassId
                + myResolverId.getSerializedLength()
                + serializedStringLength(myDomain)
                + 4; // size of myNamespaceInfoSet

            for (NamespaceInfo namespaceInfo : myNamespaceInfoSet) {
                size += namespaceInfo.getSerializedLength();
            }

            return size;
        }

        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.RESOLVER_STATS.toSerialForm());
            myResolverId.write(buf, true);
            stringToBuffer(myDomain, buf);
            buf.putInt(myNamespaceInfoSet.size());

            for (NamespaceInfo namespaceInfo : myNamespaceInfoSet) {
                namespaceInfo.write(buf);
            }
        }

        /**
         * Reads a ResolverStats message from the given ByteBuffer.
         *
         * @param buf The given ByteBuffer from which we want to
         *            read a ResolverStats message.
         * @return The ResolverStats message read from the ByteBuffer.
         */
        public static ResolverStats initFromBuf(ByteBuffer buf)
        {
            ClientId resolverId = ClientId.read(buf);
            String domain = bufferToString(buf);
            int size = buf.getInt();

            Set<NamespaceInfo> namespaceInfoSet = new HashSet<>();

            for (int i = 0; i < size; i++) {
                namespaceInfoSet.add(NamespaceInfo.read(buf));
            }

            return new ResolverStats(resolverId, domain, namespaceInfoSet);
        }

        /**
         * Returns the ClientID of the Resolver that sent this SWIFT message.
         */
        public ClientId getResolverId()
        {
            return myResolverId;
        }

        /**
         * Returns the domain name corresponding to the Resolver
         * that sends this message.
         */
        public String getDomain()
        {
            return myDomain;
        }

        /**
         * Returns the set of NamespaceInfo sent by the Resolver.
         */
        public Set<NamespaceInfo> getNamespaceInfo()
        {
            return myNamespaceInfoSet;
        }
    }

    /**
     * CRPresence message is sent by a CentralResolver to other possibly
     * running CentralResolvers. This indicates its presence to other CRs
     * and also notifies whether this CentralResolver is configured to take
     * over the 'root' domain even if another instance is already running.
     *
     * <p>When a CRPresence message is received from master CR, the CR which
     * is not configured to be a master will go down. On the other hand, master
     * CR starts publishing its presence when it receives presence message of
     * any other CR. So, this message is used to make sure that there is
     * always only one CR running in a resolver network.
     */
    public static class CRPresence extends SwiftMessage
    {
        /**
         * ClientId of the CentralResolver which is sending this message.
         */
        private final ClientId myClientId;

        /**
         * Flag indicating if this is the master CentralResolver and is
         * configured to take over the root domain.
         */
        private final boolean myIsMasterCentralResolver;

        /**
         * The up time of the CentralResolver process which is sending this
         * message in milliseconds.
         */
        private final long myUpTime;

        /**
         * Constructor.
         *
         * @param clientId The ClientId of the CR sending this message.
         * @param isMaster True if this is the master CR, false otherwise.
         * @param upTime   The up time of the CR process.
         */
        public CRPresence(ClientId clientId, boolean isMaster, long upTime)
        {
            myClientId = clientId;
            myIsMasterCentralResolver = isMaster;
            myUpTime = upTime;
        }

        private static CRPresence initFromBuf(ByteBuffer buf)
        {
            ClientId clientId = ClientId.read(buf);
            boolean isMaster  = (buf.get() == TRUE ? true : false);
            long upTime       = buf.getLong();

            return new CRPresence(clientId, isMaster, upTime);
        }

        /**
         * Returns the ClientId of CR which has sent this message.
         */
        public ClientId getClientId()
        {
            return myClientId;
        }

        /**
         * Returns true if this is the master CentralResolver, false otherwise.
         */
        public boolean isMasterCentralResolver()
        {
            return myIsMasterCentralResolver;
        }

        /**
         * Returns the up time of the CR which has sent this message.
         */
        public long getUpTime()
        {
            return myUpTime;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.CR_PRESENCE.toSerialForm());
            myClientId.write(buf);
            buf.put(myIsMasterCentralResolver ? TRUE : FALSE);
            buf.putLong(myUpTime);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public int getSerializedLength()
        {
            return 1 + // classId
                   myClientId.getSerializedLength() +
                   1 + 8;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public String toString()
        {
            return getClass().getSimpleName()
                   + "<" + myClientId + ", " + myIsMasterCentralResolver
                   + ", " + myUpTime + ">";
        }
    }

    /**
     * ClientRegistered message is sent by SWIFT resolver as an acknowledgement
     * to a client to indicate that it has been registered. Client can then
     * send its publish/subscribe requests to the resolver.
     */
    public static class ClientRegistered extends SwiftMessage
    {
        private final ClientId myResolverId;

        /**
         * The resolver registry creation time in milliseconds since the epoch.
         */
        private final long myResolverRegistryCreationTimeMs;

        /**
         * Constructor.
         */
        public ClientRegistered(ClientId resolverId, long registryTimeMs)
        {
            myResolverId = resolverId;
            myResolverRegistryCreationTimeMs = registryTimeMs;
        }

        /**
         * Reads a ClientRegistered message from given ByteBuffer.
         *
         * @param buf ByteBuffer to read the message from.
         * @return ClientRegistered message read from the given ByteBuffer.
         */
        private static ClientRegistered initFromBuf(ByteBuffer buf)
        {
            ClientId id = ClientId.read(buf);

            long registryTimeMs = 0;
            if (buf.hasRemaining()) {
                registryTimeMs = buf.getLong();
            }

            return new ClientRegistered(id, registryTimeMs);
        }

        /**
         * Returns the ClientId of the resolver which has registered the
         * client.
         */
        public ClientId getResolverId()
        {
            return myResolverId;
        }

        /**
         * Returns the resolver registry creation time in milliseconds
         * since the epoch.
         */
        public long getResolverRegistryCreationTimeMs()
        {
            return myResolverRegistryCreationTimeMs;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void write(ByteBuffer buf)
        {
            buf.put(MessageType.CLIENT_REGISTERED.toSerialForm());
            myResolverId.write(buf, false);
            buf.putLong(myResolverRegistryCreationTimeMs);
        }

        /**
         * Returns the length of this message in serialized form.
         */
        @Override
        public int getSerializedLength()
        {
            return 1 + ClientId.getSerializedLengthWithoutAppId()
                + 8;   // Resolver registry time.
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public String toString()
        {
            return getClass().getSimpleName()
                + "<ResolverId=" + myResolverId
                +", ResolverRegistryTimeMs=" + myResolverRegistryCreationTimeMs
                + ">";
        }
    }

    /**
     * Encode the given String in the given ByteBuffer.
     *
     * <p>Inverse of {@link #bufferToString}.
     */
    static void stringToBuffer(String str, ByteBuffer buf)
    {
        Encodings.putString(buf, str);
    }

    /**
     * Decode a String from the given ByteBuffer.
     *
     * <p>Inverse of {@link #stringToBuffer}.
     */
    static String bufferToString(ByteBuffer buf)
    {
        try {
            StringBuilder sb = ourStringBuilder.get();
            sb.setLength(0);
            Encodings.getString(buf, sb);
            return sb.toString();
        }
        catch (IOException e) {
            throw new IllegalArgumentException("Problem decoding String", e);
        }
    }

    /**
     * Return the number of bytes the given String would occupy
     * after being encoded by {@link #stringToBuffer}.
     */
    static int serializedStringLength(String str)
    {
        return Encodings.computeStringSize(str);
    }

    /**
     * Encode the given nullable String in the given ByteBuffer.
     *
     * <p>Inverse of {@link #bufferToNullableString}.
     */
    static void nullableStringToBuffer(String str, ByteBuffer buf)
    {
        if (str == null) {
            buf.put((byte) 0);
            return;
        }

        buf.put((byte) 1);
        Encodings.putString(buf, str);
    }

    /**
     * Decode a nullable String from the given ByteBuffer.
     *
     * <p>Inverse of {@link #nullableStringToBuffer}.
     */
    static String bufferToNullableString(ByteBuffer buf)
    {
        if (buf.get() != 1) {
            return null;
        }

        try {
            StringBuilder sb = ourStringBuilder.get();
            sb.setLength(0);
            Encodings.getString(buf, sb);
            return sb.toString();
        }
        catch (IOException e) {
            throw new IllegalArgumentException("Problem decoding String", e);
        }
    }

    /**
     * Return the number of bytes the given nullable string would occupy
     * after being encoded by {@link #nullableStringToBuffer}.
     */
    static int serializedNullableStringLength(String str)
    {
        return (str == null) ? 1 : (1 + Encodings.computeStringSize(str));
    }

    /**
     * Reads the InetAddress from the given buffer.
     *
     * @param buf The buffer to read InetAddress from.
     * @return The InetAddress read from the given buffer.
     */
    private static InetAddress readInetAddress(ByteBuffer buf)
    {
        byte[] ipBytes = ourAddressBytes.get();
        buf.get(ipBytes, 0, 4);

        try {
            return InetAddress.getByAddress(ipBytes);
        }
        catch (UnknownHostException e) {
            throw new RuntimeException("Unknown host", e);
        }
    }

    /**
     * Reads the InetSocketAddress from the given buffer.
     *
     * @param buf The ByteBuffer to read InetSocketAddress from.
     * @return The InetSocketAddress read from the given buffer.
     */
    private static InetSocketAddress readInetSocketAddress(ByteBuffer buf)
    {
        byte[] ipBytes = ourAddressBytes.get();
        buf.get(ipBytes, 0, 4);

        try {
            final InetAddress inetAddr = InetAddress.getByAddress(ipBytes);
            final int port = Encodings.getSVarint32(buf);

            return new InetSocketAddress(inetAddr, port);
        }
        catch (UnknownHostException uhe) {
            throw new RuntimeException("Unknown host", uhe);
        }
        catch (IOException ioe) {
            throw new RuntimeException("Bad encoding", ioe);
        }
    }

    /**
     * Reads a byte from the given ByteBuffer as an unsigned byte, casts
     * it to an integer and returns.
     *
     * @param buf The buffer to read unsigned byte from.
     * @return An integer holding the unsigned byte read
     *         from the given buffer.
     */
    private static int readUnsignedByte(ByteBuffer buf)
    {
        return Byte.toUnsignedInt(buf.get());
    }

    /**
     * Serializes an InetSocketAddress to a given ByteBuffer in a compact form.
     *
     * @param socketAddr The InetSocketAddress to be serialized.
     * @param buf The buffer to write the given InetSocketAddress to.
     */
    private static void writeInetSocketAddress(InetSocketAddress socketAddr,
                                               ByteBuffer buf)
    {
        // Write the host address.
        buf.put(socketAddr.getAddress().getAddress());

        // Write the port number.
        Encodings.putSVarint32(buf, socketAddr.getPort());
    }

    /**
     * Return the number of bytes the given InetSocketAddress would occupy
     * after being encoded by {@link #writeInetSocketAddress}.
     *
     * @param socketAddr The given InetSocketAddress.
     */
    static int serializedInetSocketAddressLength(InetSocketAddress socketAddr)
    {
        return 4 + Encodings.computeSVarint32Size(socketAddr.getPort());
    }
}
