

package johnwick771981.smart.swift;

import johnwick771981.common.io.ExposedByteArrayOutputStream;
import johnwick771981.common.jmx.DPlatformMBeanServer;
import johnwick771981.common.monitor.DefaultWorkerMetrics;
import johnwick771981.common.monitor.WorkerMonitor;
import johnwick771981.common.util.ApplicationDeath;
import johnwick771981.common.util.LogFactory;
import johnwick771981.common.util.Numerics;
import johnwick771981.common.util.PrioritizingWorker.Priority;
import johnwick771981.common.util.ProcessId;
import johnwick771981.common.util.ValueWeakHashMap;
import johnwick771981.common.util.Worker;

import johnwick771981.smart.container.BottomTransport;
import johnwick771981.smart.container.Envelope;
import johnwick771981.smart.container.Transport;
import johnwick771981.smart.event.Event;
import johnwick771981.smart.event.FlushDoneEvent;
import johnwick771981.smart.event.FlusherEvent;
import johnwick771981.smart.event.ReplyWrapperEvent;
import johnwick771981.smart.stats.TransportDownCallStats;
import johnwick771981.smart.event.TransportEvent;
import johnwick771981.smart.stats.TransportUpCallStats;
import johnwick771981.smart.swift.event.AssertAndAckMessageNumEvent;
import johnwick771981.smart.swift.event.NamespaceStatus;
import johnwick771981.smart.swift.event.NamespaceStatusEvent;
import johnwick771981.smart.swift.event.NoOpEvent;
import johnwick771981.smart.swift.event.ResolverSharpServerPresenceEvent;
import johnwick771981.smart.swift.event.ReplayRequestEvent;
import johnwick771981.smart.swift.event.RetransmissionRequestEvent;
import johnwick771981.smart.swift.event.TransmissionAckEvent;
import johnwick771981.smart.swift.security.SecuritySegment;
import johnwick771981.smart.swift.security.SwiftCipher;
import johnwick771981.smart.util.RequestId;
import johnwick771981.smart.util.TrafficType;

import johnwick771981.sonar.transponder.SonarWorkerMonitor;

import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.Serializable;

import java.net.InetSocketAddress;

import java.nio.ByteBuffer;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

import javax.management.NotCompliantMBeanException;
import javax.management.StandardMBean;

/**
 * AbstractSwiftTransport is an abstract implementation of {@link Transport}
 * interface over SWIFT. This class makes appropriate Swift calls to implement
 * Publish/Subscribe and Request/Response paradigm over Swift.
 */
public abstract class AbstractSwiftTransport
    extends BottomTransport
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(AbstractSwiftTransport.class);

    /**
     * The version number to distinguish messages produced by this
     * transport from other versions.  If we make a change to the
     * format of our messages, we should change this number.
     */
    private static final byte HEADER_VERSION = 'v';

    /**
     * Our ProcessId, as a long.
     */
    private static final long PROCESS_ID = ProcessId.current();

    /**
     * Our ProcessId, as an array of bytes.
     */
    private static final byte[] ourProcessIdBytes =
        Numerics.longToBytes(PROCESS_ID);

    /**
     * The offset of the TrafficType byte in the transport header.
     */
    private static final int TRAFFIC_TYPE_OFFSET = 2;

    /**
     * The offset of the processId in the transport header.
     */
    private static final int PROCESS_ID_OFFSET = 3;

    /**
     * The total number of bytes in the transport header, including
     * version + message_type + traffic_type + process_id.
     */
    private static final int DATA_OFFSET = 11;

    /**
     * Types of messages. Type of the message is sent as the first byte in
     * the message payload. Depending on the type of message appropriate
     * upcalls are made.
     */
    private static final byte TYPE_UPDATE                 = 'u';
    private static final byte TYPE_WRITE                  = 'w';
    private static final byte TYPE_WRITE_WITH_REPLY       = 'W';
    private static final byte TYPE_READ                   = 'r';
    private static final byte TYPE_COMMAND                = 'c';
    private static final byte TYPE_COMMAND_WITH_REPLY     = 'C';
    private static final byte TYPE_COMMAND_INFO           = 'i';
    private static final byte TYPE_PUBLISH                = 'p';
    private static final byte TYPE_UNPUBLISH              = 'P';
    private static final byte TYPE_SUBSCRIBE              = 's';
    private static final byte TYPE_UNSUBSCRIBE            = 'S';

    /**
     * String indicating a wildcard topic.
     */
    private static final String WILD_CARD_STRING          = "*";

    /**
     * Pre-serialized command info message.
     */
    private static final byte[] COMMAND_INFO_MESSAGE =
        preSerializeMsgToBytes(TYPE_COMMAND_INFO);

    /**
     * Pre-serialize the given no-payload message type to a byte array.
     */
    private static byte[] preSerializeMsgToBytes(byte type)
    {
        int numProcIdBytes = ourProcessIdBytes.length;
        byte[] bytes = new byte[numProcIdBytes + PROCESS_ID_OFFSET];
        bytes[0] = HEADER_VERSION;
        bytes[1] = type;

        // All preserialized messages have the default priority.
        bytes[2] = TrafficType.DEFAULT.getByte();

        System.arraycopy(ourProcessIdBytes,
                         0,
                         bytes,
                         PROCESS_ID_OFFSET,
                         numProcIdBytes);
        return bytes;
    }

    /**
     * Used to create output messages.
     */
    private final ExposedByteArrayOutputStream myByteArrayOutputStream =
        new ExposedByteArrayOutputStream();

    /**
     * Wraps myByteArrayOutputStream.
     */
    private final DataOutputStream myDataOutputStream =
        new DataOutputStream(myByteArrayOutputStream);

    /**
     * The Swift API used to send things over the network.
     */
    private SwiftClient mySwiftClient;

    /**
     * DurableSwiftAdapter that is used to invoke some utility methods
     * for durable services from SWIFT.
     */
    private DurableSwiftAdapter myDurableSwiftAdapter;

    // -- Request mappings

    /**
     * Map between RequestToken objects to request ids.
     *
     * <p>An entry gets inserted in this map when sending a command/write
     * that expects a reply, and removed once the reply has been received.
     *
     * <p>Note that this is a ValueWeakHashMap, so, if this process loses
     * interest in the reply to the request with RequestId and drops
     * references to it, the corresponding entries will be GC'ed.
     */
    private final ValueWeakHashMap<RequestToken, RequestId>
        myRequestTokenToRequestIdMap = new ValueWeakHashMap<>();

    /**
     * Map between the request id and its type (command/write).
     */
    private final WeakHashMap<RequestId, Byte> myRequestIdToRequestTypeMap =
        new WeakHashMap<>();

    /**
     * Map between the request id and namespace on which the request
     * is sent.
     */
    private final WeakHashMap<RequestId, String> myRequestIdToSubjectMap =
        new WeakHashMap<>();

    /**
     * Map between request ids to Message objects
     *
     * <p>An entry gets inserted in this map when receiving a command
     * that expects a reply, and removed once the reply has been sent.
     *
     * <p>Note that this is a WeakHashMap, so, if the request with RequestId
     * is dropped by this process during processing, the corresponding
     * entries will be GC'ed.
     */
    private final WeakHashMap<RequestId, RequestToken> myRequestIdToTokenMap =
        new WeakHashMap<>();

    /**
     * Set of subjects on which application is publishing messages. In the
     * shutdown hook we iterate over this set and send unpublish notification
     * for each subject.
     */
    private final Set<String> myPublishingSubjects =
	ConcurrentHashMap.newKeySet();

    /**
     * Set of subjects to which the application is subscribed to. In the
     * shutdown hook we iterate over this set and send unsubscribe
     * notification for each subject.
     */
    private final Set<String> mySubscribedSubjects =
	ConcurrentHashMap.newKeySet();

    /**
     * Set of subjects from which the application has unsubscribed.
     *
     * <p>We use this set to avoid delivering any updates that were put
     * into the MWC worker while we were in the process of unsubscribing
     * that namespace. Delivering updates to the upper layers after they
     * have unsubscribed can trigger on-the-fly recovery otherwise.
     */
    private final Set<String> myUnsubscribedSubjects = new HashSet<>();

    // -- Event handlers

    /**
     * The event handler to process the data received over the network.
     */
    private final ReceiveDataEventHandler myReceiveDataEventHandler =
        new ReceiveDataEventHandler();

    /**
     * The event handler to process requests received over the network.
     */
    private final ReceiveRequestEventHandler myReceiveRequestEventHandler =
        new ReceiveRequestEventHandler();

    /**
     * The event handler to process the response data received
     * over the network.
     */
    private final ReceiveResponseEventHandler myReceiveResponseEventHandler =
        new ReceiveResponseEventHandler();

    /**
     * The limit we impose on the MWC worker queue size.
     * If the queue size exceeds this threshold, we will not
     * enqueue events from the network until it falls.
     */
    private static final long MAX_MWC_QUEUE_SIZE =
    	SwiftProperties.getReceiverMaxMiddlewareQueueSize();

    /**
     * Flag to indicate that the SwiftTransport API can be accessed.
     * This needs to be unset when we stop the transport before the
     * object clean up starts.
     */
    private volatile boolean myIsSendEnabled = true;

    /**
     * Flag to indicate if we should put a limit on the MWC Worker queue
     * size. By default, we impose limit on the Worker queue size.
     */
    private boolean myShouldLimitMiddlewareQueueSize = true;

    /**
     * Swift stats collector.
     */
    private SwiftStatsCollector mySwiftStatsCollector;

    /**
     * TransportUpCallStats instance to hold the cumulative and the
     * interval upcall stats.
     */
    private TransportUpCallStats myTransportUpCallStats;

    /**
     * TransportDownCallStats instance to hold the cumulative and the
     * interval downcall stats.
     */
    private TransportDownCallStats myTransportDownCallStats;

    /**
     * This is used to monitor the MWC worker metrics on SONAR.
     */
    private SonarWorkerMonitor mySonarWorkerMonitor;

    /* ************* Abstract Methods for Down calls ********************** */

    /**
     * Subclasses implement this method to serialize the update event to
     * byte array and to supply the namespace on which the update should be
     * sent.
     *
     * @param subject the namespace on which update is to be sent.
     * @param event the event to be sent as an update.
     */
    abstract protected void update(String subject, Event event);

    /**
     * Subclasses implement this method to serialize the write event to byte
     * array and to supply the namespace on which the write request should be
     * sent.
     *
     * @param subject gives the information about the destination of the event.
     * @param event the event to be written.
     */
    abstract protected void write(String subject, Event event);

    /**
     * Subclasses implement this method to serialize the command event to
     * byte array and to supply the namespace on which the command request
     * should be sent.
     *
     * @param subject gives information about the destination of the event.
     * @param event the event to be sent as a command.
     */
    abstract protected void command(String subject, Event event);

    /**
     * Subclasses implement this method to serialize the write with reply
     * event to byte array and to supply the namespace on which the
     * write with reply request should be sent, along with the namespace to
     * which it should subscribe to receive reply(if needed, null otherwise).
     *
     * @param subject gives information about the destination of the event.
     * @param event  the event to be written.
     */
    abstract protected void writeWithReply(String subject, Event event);

    /**
     * Subclasses implement this method to serialize the command with reply
     * event to byte array and to supply the namespace on which the command
     * with reply request should be sent, along with the request id to which it
     * has mapped the command with reply event.
     *
     * @param subject gives information about the destination of the event.
     * @param event  the event to be sent as a command.
     */
    abstract protected void commandWithReply(String subject, Event event);

    /**
     * Subclasses implement this method to serialize the response event to
     * byte array and to supply the namespace on which the response should be
     * sent along with the original request event.
     *
     * @param subject gives information about the destination of the event.
     * @param request The original request that has come.
     * @param response The response to the original request.
     */
    abstract protected void replyToWrite(String subject, Event request,
                                         Event response);

    /**
     * Subclasses implement this method to serialize the response event to
     * byte array and to supply the request id of the message which
     * encapsulated the original request.
     *
     * @param subject gives information about the destination of the event.
     * @param request The original request that has come.
     * @param response The response to the original request.
     */
    abstract protected void replyToCommand(String subject, Event request,
                                           Event response);

    /* ************* Abstract Methods for Up calls *********************** */

    /**
     * Subclasses implement this method to deliver publication notification to
     * the application.
     *
     * @param subject The subject on which a new publisher has come.
     */
    abstract protected void publishCb(String subject);

    /**
     * Subclasses implement this method to deliver unpublish notification to
     * the application.
     *
     * @param subject The subject from which an application is unpublishing.
     */
    abstract protected void unpublishCb(String subject);

    /**
     * Subclasses implement this method to deliver subscribe notification to
     * the application.
     * @param subject The subject to which a new subscriber has come.
     */
    abstract protected void subscribeCb(String subject);

    /**
     * Subclasses implement this method to deliver unsubscribe notification to
     * the application.
     *
     * @param subject The subject from which an application is unsubscribing.
     */
    abstract protected void unsubscribeCb(String subject);

    /**
     * Subclasses implement this method to deserialize the byte array to
     * update event and delivers the event to the application.
     *
     * @param subject The subject the message was received on.
     * @param message byte array containing the event.
     * @param messageOffset index of first relevant byte in message.
     * @param messageNum MessageNum of the received update.
     * @param senderProcessId ProcessId of the sender.
     */
    abstract protected void updateCb(String subject,
                                     byte[] message,
                                     int    messageOffset,
                                     int    messageNum,
                                     long   senderProcessId);

    /**
     * Subclasses implement this method to deserialize the byte array to
     * write event and delivers the event to the application.
     *
     * @param subject The subject the message was received on.
     * @param message byte array containing the event.
     * @param messageOffset index of first relevant byte in message.
     * @param sessionKey SessionKey in the received message.
     * @param senderProcessId ProcessId of the sender.
     * @param authenticatedUser The authenticated user who sent the message.
     */
    abstract protected void writeCb(String subject,
                                    byte[] message,
                                    int    messageOffset,
                                    int    sessionKey,
                                    long   senderProcessId,
                                    String authenticatedUser);

    /**
     * Subclasses implement this method to deserialize the byte array to
     * command event and delivers the event to the application.
     *
     * @param subject The subject the message was received on.
     * @param message byte array containing the event.
     * @param messageOffset index of first relevant byte in message.
     * @param sessionKey SessionKey in the received message.
     * @param senderProcessId ProcessId of the sender.
     */
    abstract protected void commandCb(String subject,
                                      byte[] message,
                                      int    messageOffset,
                                      int    sessionKey,
                                      long   senderProcessId);

    /**
     * Subclasses implement this method to deserialize the byte array to
     * write with reply event and delivers the event to the application.
     *
     * @param subject The subject the message was received on.
     * @param message byte array containing the event.
     * @param messageOffset index of first relevant byte in message.
     * @param sessionKey SessionKey in the received message.
     * @param senderProcessId ProcessId of the sender.
     * @param requestId internal id of the request to be used when replying.
     * @param authenticatedUser The authenticated user who sent the request.
     */
    abstract protected void writeWithReplyCb(String    subject,
                                             byte[]    message,
                                             int       messageOffset,
                                             int       sessionKey,
                                             long      senderProcessId,
                                             RequestId requestId,
                                             String authenticatedUser);

    /**
     * Subclasses implement this method to deserialize the byte array to
     * command with reply event and delivers the event to the application.
     *
     * @param subject The subject the message was received on.
     * @param message byte array containing the event.
     * @param messageOffset index of first relevant byte in message.
     * @param sessionKey SessionKey in the received message.
     * @param senderProcessId ProcessId of the sender.
     * @param requestId Internal id of the request to be used when replying.
     */
    abstract protected void commandWithReplyCb(String    subject,
                                               byte[]    message,
                                               int       messageOffset,
                                               int       sessionKey,
                                               long      senderProcessId,
                                               RequestId requestId);

    /**
     * Subclasses implement this method to deserialize the byte array to
     * read event and delivers the event to the application.
     *
     * @param subject The namespace whose status is being queried.
     * @param message byte array representing the event.
     * @param messageOffset index of first relevant byte in message.
     */
    abstract protected void readCb(String subject,
                                   byte[] message,
                                   int    messageOffset,
                                   RequestId requestId);

    /**
     * Subclasses implement this method to deserialize the byte array to
     * response event for write request and delivers the event to the
     * application.
     *
     * @param subject The subject the reply was received on.
     * @param response byte array representing the response event.
     * @param responseOffset index of first relevant byte in response.
     * @param sessionKey SessionKey in the received message.
     * @param senderProcessId ProcessId of the sender.
     * @param requestId Identifier of the response.
     */
    abstract protected void replyToWriteCb(String subject,
                                           byte[] response,
                                           int    responseOffset,
                                           int    sessionKey,
                                           long   senderProcessId,
                                           RequestId requestId);

    /**
     * Subclasses implement this method to deserialize the byte array to
     * response event for command request and delivers the event to the
     * application.
     *
     * @param subject   The topic the reply was received on.
     * @param response byte array representing the response event.
     * @param responseOffset index of first relevant byte in response.
     * @param sessionKey SessionKey in the received reply.
     * @param senderProcessId ProcessId of the sender.
     * @param requestId Identifier of the response.
     */
    abstract protected void replyToCommandCb(String    subject,
                                             byte[]    response,
                                             int       responseOffset,
                                             int       sessionKey,
                                             long      senderProcessId,
                                             RequestId requestId);

    /**
     * Subclasses implement this method to deserialize the byte array to
     * info event and delivers the event to the application.
     *
     * @param subject The namespace for which info request has come.
     * @param requestId internal id of the message that requested info.
     */
    abstract protected void infoCb(String subject, RequestId requestId);

    /* ************* Inner Classes ******************** */

    /**
     * An object which can serialize its payload to a stream.
     */
    protected static interface PayloadWriter
    {
        /**
         * Tells the object to serialize its payload to the given
         * stream.
         */
        public void writePayload(DataOutput out) throws IOException;
    }

    /**
     * Handler for messages received directly from IO threads.
     *
     * <p>Note that currently only Data, Request, Response messages for
     * non-durable namespaces are delivered to this callback. Messages
     * for durable namespaces follow different threading scheme and are
     * delivered via SwiftEventQueueCallback.
     */
    private class SwiftReceiveCallbackHandler extends AbstractSwiftCallback
        implements SwiftReceiveCallback
    {
        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveData(String namespace,
                                  ByteBuffer message)
        {
            limitQueueSize();

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.finest("Received data message on " + namespace);
            }

            // We need to copy the message, since the ByteBuffer
            // may be reused when we return from this method.
            final ByteBuffer copy =
                SwiftByteBufferPool.shared().getInstance(message.remaining());
            copy.put(message);
            copy.flip();
            ReceiveDataEvent receiveDataEvent =
                new ReceiveDataEvent(copy, namespace, MessageNum.NULL);
            if (SwiftCipher.shouldSecure(namespace)) {
                schedule(
                    new ReceiveEncryptedDataEventTask(receiveDataEvent),
                    0L,
                    Priority.LOW
                );
            }
            else {
                processReceiveDataEvent(receiveDataEvent);
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveRequest(String namespace,
            RequestToken token, ByteBuffer message)
        {
            limitQueueSize();

            if (token == null) {
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.finest("Received a request with null token on " + namespace);
                }
            }
            else {
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.finest(
                        "Received a request with the token " + token.getId() + " on " + namespace);
                }
            }

            // We need to copy the message, since the ByteBuffer
            // may be reused when we return from this method.
            final ByteBuffer copy = SwiftByteBufferPool.shared()
                                                       .getInstance(message.remaining());
            copy.put(message);
            copy.flip();

            ReceiveRequestEvent requestEvent = new ReceiveRequestEvent(copy,
                                                                       namespace,
                                                                       token,
                                                                       SessionKey.NULL,
                                                                       null);

            if (SwiftCipher.shouldSecure(namespace)) {
                schedule(new ReceiveEncryptedRequestEventTask(requestEvent),
                         0L,
                         Priority.LOW);
            }
            else {
                processReceiveRequestEvent(requestEvent);
            }

        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveResponse(
            RequestToken token, ByteBuffer message)
        {
            limitQueueSize();

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.finest("Received response with token " + token.getId());
            }

            // We need to copy the message, since the ByteBuffer
            // may be reused when we return from this method.
            final ByteBuffer copy =
                SwiftByteBufferPool.shared().getInstance(message.remaining());
            copy.put(message);
            copy.flip();

            ReceiveResponseEvent responseEvent =
                new ReceiveResponseEvent(copy, token, SessionKey.NULL);
            String namespace = mySwiftClient.getSubscriberNamespace(token);
            if (SwiftCipher.shouldSecure(namespace)) {
                schedule(
                    new ReceiveEncryptedResponseEventTask(namespace,
                                                          responseEvent),
                    0L,
                    Priority.LOW
                );
            }
            else {
                schedule(() -> myReceiveResponseEventHandler.handle(responseEvent),
                         0L,
                         null);
            }
        }
    }

    /**
     * Handler for flush related notifications received from SWIFT.
     */
    private class SwiftFlushCallbackHandler implements SwiftFlushCallback
    {
        /**
         * {@inheritDoc}
         */
        @Override
        public void onFlushDone(String namespace, boolean success, Object event)
        {
            if (!success) {
                if (LOG.isLoggable(Level.WARNING)) {
                    LOG.warning("Flushing the namespace " + namespace
                                + " has failed. Please check if the resolver"
                                + " is running for this domain.");
                }
            }

            if (!(event instanceof FlusherEvent)) {
                LOG.severe("Received unknown type of attachment with"
                           + " flush success status " + success
                           + " on the namespace " + namespace
                           + ". Not delivering the event to upper layers.");
                return;
            }

            schedule(
                () -> receiveAbove(new FlushDoneEvent((FlusherEvent)event)),
                0L,
                null
            );
        }
    }

    /**
     * Handler for messages received in SWIFT EventDispatcher thread.
     *
     * <p>Note that currently only Data, Request, Response messages for
     * durable namespaces are processed by this callback.
     */
    private class SwiftEventQueueCallbackHandler extends AbstractSwiftCallback
        implements SwiftEventQueueCallback
    {
        // Named classes since these turn up in LatencyStats tags. Comments
        // omitted for conciseness.

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveData(String namespace,
                                  ByteBuffer copy,
                                  int msgNum)
        {
            limitQueueSize();
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.finest("Received data message on " + namespace
                           + " with message number " + msgNum);
            }
            ReceiveDataEvent receiveDataEvent =
                new ReceiveDataEvent(copy, namespace, msgNum);
            if (SwiftCipher.shouldSecure(namespace)) {
                schedule(
                    new ReceiveEncryptedDataEventTask(receiveDataEvent),
                    0L,
                    Priority.LOW
                );
            }
            else {
                processReceiveDataEvent(receiveDataEvent);
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveRequest(String namespace,
                                     RequestToken token,
                                     int sessionKey,
                                     ByteBuffer copy,
                                     String authenticatedUser)
        {
            limitQueueSize();

            if (token == null) {
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.finest("Received a request with null token on "
                               + namespace);
                }
            }
            else {
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.finest("Received a request with the token "
                               + token.getId() + " on " + namespace);
                }
            }

            ReceiveRequestEvent requestEvent = new ReceiveRequestEvent(copy,
                                                                       namespace,
                                                                       token,
                                                                       sessionKey,
                                                                       authenticatedUser);
            if (SwiftCipher.shouldSecure(namespace)) {
                schedule(
                    new ReceiveEncryptedRequestEventTask(requestEvent),
                    0L,
                    Priority.LOW
                );
            }
            else {
                processReceiveRequestEvent(requestEvent);
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveResponse(
            RequestToken token, int sessionKey, ByteBuffer copy)
        {
            limitQueueSize();

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.finest("Received response with token " +
                               token.getId() +
                               " and sessionKey " +
                               sessionKey);
            }
            ReceiveResponseEvent responseEvent =
                new ReceiveResponseEvent(copy, token, sessionKey);
            String namespace = mySwiftClient.getSubscriberNamespace(token);
            if (SwiftCipher.shouldSecure(namespace)) {
                schedule(
                    new ReceiveEncryptedResponseEventTask(namespace,
                                                          responseEvent),
                    0L,
                    Priority.LOW
                );
            }
            else {
                schedule(() -> myReceiveResponseEventHandler.handle(responseEvent),
                         0L,
                         null);
            }
        }

    }

    /**
     * A super class for {@link SwiftEventQueueCallback} and
     * {@link SwiftReceiveCallback} classes, contains the common logic to
     * decrypt the events in MWC thread.
     */
    private abstract class AbstractSwiftCallback
    {
        /**
         * Thread specific {@link SecuritySegment} instance.
         */
        private final ThreadLocal<SecuritySegment> mySecuritySegment = ThreadLocal.withInitial(SecuritySegment::new);

        /**
         * A temporary byte array to reduce the garbage.
         */
        private byte[] myDecodeByteArray = new byte[128 * 1024];

        /**
         * An internal event to process the encrypted data event on MWC thread.
         */
        class ReceiveEncryptedDataEventTask
            implements TransportRunnable
        {
            /**
             * Binary data corresponding to data event.
             */
            private final ReceiveDataEvent myEvent;

            /**
             * CTOR
             */
            public ReceiveEncryptedDataEventTask(ReceiveDataEvent event)
            {
                myEvent = event;
            }

            /**
             * {@inheritDoc}
             */
            @Override
            public void run()
            {
                if (decodeMessage(myEvent.getNamespace(),
                                  myEvent.getMessage()))
                {
                    processReceiveDataEvent(myEvent);
                }
            }
        }

        private class ReceiveDataEventTask
            implements TransportRunnable
        {
            private final ReceiveDataEvent myEvent;

            public ReceiveDataEventTask(ReceiveDataEvent event)
            {
                myEvent = event;
            }

            @Override
            public void run()
            {
                myReceiveDataEventHandler.handle(myEvent);
            }
        }

        /**
         * An internal event to process encrypted request data in
         * MWC thread.
         */
        class ReceiveEncryptedRequestEventTask
            implements TransportRunnable
        {
            /**
             * Binary data corresponding to request event.
             */
            private final ReceiveRequestEvent myEvent;

            /**
             * CTOR
             */
            public ReceiveEncryptedRequestEventTask(ReceiveRequestEvent event)
            {
                myEvent = event;
            }

            /**
             * {@inheritDoc}
             */
            @Override
            public void run()
            {

                if (decodeMessage(myEvent.getNamespace(),
                                  myEvent.getMessage()))
                {
                    processReceiveRequestEvent(myEvent);
                }
            }
        }

        /**
         * An internal event to process encrypted response data in
         * MWC thread.
         */
        class ReceiveEncryptedResponseEventTask
            implements TransportRunnable
        {
            /**
             * Namespace corresponding to a response event.
             */
            private final String myNamespace;

            /**
             * The binary data corresponding to response event.
             */
            private final ReceiveResponseEvent myEvent;

            /**
             * CTOR
             */
            public ReceiveEncryptedResponseEventTask(String namespace,
                                                     ReceiveResponseEvent event)
            {
                myNamespace = namespace;
                myEvent = event;
            }

            /**
             * {@inheritDoc}
             */
            @Override
            public void run()
            {
                if (decodeMessage(myNamespace,
                                  myEvent.getMessage()))
                {
                    schedule(() -> myReceiveResponseEventHandler.handle(myEvent),
                             0L,
                             null);
                }
            }
        }

        protected class ReceiveRequestEventTask
            implements TransportRunnable
        {
            private final ReceiveRequestEvent myEvent;

            public ReceiveRequestEventTask(ReceiveRequestEvent event)
            {
                myEvent = event;
            }

            @Override
            public void run()
            {
                myReceiveRequestEventHandler.handle(myEvent);
            }
        }

        /**
         * Decodes the message by using the various security operations
         * like decryption, MAC verification, etc...
         */
        protected boolean decodeMessage(String namespace,
                                        ByteBuffer message)
        {
            final byte[] array = message.array();
            final byte versionByte = array[message.arrayOffset() + message.position()];
            if (!SwiftCipher.shouldSecure(namespace)) {
                if (versionByte == SecuritySegment.VERSION_ID) {
                    throw new ApplicationDeath(
                        "Unsecured namespace " + namespace
                            + " encrypted content received, version "
                            + versionByte + ", stopping the application.");
                }
                return true;
            }
            else if (versionByte != SecuritySegment.VERSION_ID) {
                throw new ApplicationDeath("Secured namespace " + namespace
                                               + " unencrypted content received, version "
                                               + versionByte
                                               + ", stopping the application.");
            }
            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Decrypting a message received on namespace: "
                             + namespace);
            }
            SwiftCipher decodeCipher = SwiftCipher.getDecodeCipher(namespace);
            assert decodeCipher != null;

            SecuritySegment segment = mySecuritySegment.get();
            segment.init(namespace,
                         message);
            final int ipPosition = message.position();
            final int ipLength = message.remaining();
            if (ipLength + SecuritySegment.MAX_SECURITY_SEGMENT_SIZE
                > myDecodeByteArray.length) {
                myDecodeByteArray = new byte[message.remaining()
                    + SecuritySegment.MAX_SECURITY_SEGMENT_SIZE];
            }
            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine(
                    "Decoding data of namespace " + namespace + " with length "
                        + ipLength);
            }
            int outputLength = decodeCipher.crypt(message,
                                                  myDecodeByteArray,
                                                  0,
                                                  segment);
            if (outputLength != 0) {
                message.position(ipPosition);
                message.limit(ipPosition + outputLength);
                message.put(myDecodeByteArray,
                            0,
                            outputLength);
            }
            message.position(ipPosition);
            return true;
        }

        /**
         * Process {@link ReceiveRequestEvent} depending on the traffic
         * priority.
         */
        protected void processReceiveRequestEvent(ReceiveRequestEvent requestEvent)
        {
            Priority priority = Priority.LOW;
            ByteBuffer message = requestEvent.getMessage();
            if (SwiftProperties.isAllowTrafficPrioritization()
                && (requestEvent.getMessage().remaining() >= PROCESS_ID_OFFSET))
            {
                // Traffic type byte is at an offset of TRAFFIC_TYPE_OFFSET
                // relative to current position.
                int trafficTypeBytePosition =
                    message.position() + TRAFFIC_TYPE_OFFSET;

                byte trafficTypeByte = message.get(trafficTypeBytePosition);
                priority = SwiftConfig.getConfig(requestEvent.getNamespace())
                                      .getPriority(trafficTypeByte);
            }

            // Hand off to the Worker thread for immediate processing
            schedule(
                new ReceiveRequestEventTask(requestEvent),
                0L,
                priority
            );
        }

        /**
         * Processes {@link ReceiveDataEvent} depending on the traffic
         * priority.
         */
        protected void processReceiveDataEvent(ReceiveDataEvent receiveDataEvent)
        {
            Priority priority = Priority.LOW;
            ByteBuffer message = receiveDataEvent.getMessage();
            if (SwiftProperties.isAllowTrafficPrioritization()
                && (message.remaining() >= PROCESS_ID_OFFSET))
            {
                // Traffic type byte is at an offset of TRAFFIC_TYPE_OFFSET
                // relative to current position.
                int trafficTypeBytePosition =
                    message.position() + TRAFFIC_TYPE_OFFSET;

                byte trafficTypeByte = message.get(trafficTypeBytePosition);
                priority = SwiftConfig.getConfig(receiveDataEvent.getNamespace())
                                      .getPriority(trafficTypeByte);
            }

            // We do not need to create a copy of the buffer here.
            schedule(
                new ReceiveDataEventTask(receiveDataEvent),
                0L,
                priority
            );
        }
    }

    /**
     * Implementation of {@link SwiftNamespaceStatusCallback} to handle
     * namespace status changes received from SWIFT.
     */
    private class SwiftNamespaceStatusHandler implements
        SwiftNamespaceStatusCallback
    {
        /**
         * {@inheritDoc}
         */
        @Override
        public void namespaceDown(String namespace, int msgNum)
        {
            NamespaceStatusEvent statusEvent =
                new NamespaceStatusEvent(namespace, NamespaceStatus.DOWN,
                                         MessageNum.sessionKey(msgNum),
                                         MessageNum.sequenceNum(msgNum));

            Envelope envelope =
                new Envelope(namespace, statusEvent, Envelope.Type.WRITE);

            scheduleNamespaceEnvelope(envelope, getDefaultPriority(namespace));
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void namespaceUp(String namespace, int msgNum)
        {
            NamespaceStatusEvent statusEvent =
                new NamespaceStatusEvent(namespace, NamespaceStatus.UP,
                                         MessageNum.sessionKey(msgNum),
                                         MessageNum.sequenceNum(msgNum));

            Envelope envelope =
                new Envelope(namespace, statusEvent, Envelope.Type.WRITE);

            scheduleNamespaceEnvelope(envelope, getDefaultPriority(namespace));
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void domainDown(String domain)
        {
            handleDomainStatus(domain, false);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void domainUp(String domain)
        {
            handleDomainStatus(domain, true);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void gapDetected(String namespace, int startMsgNum, int endMsgNum)
        {
            NamespaceStatusEvent statusEvent =
                new NamespaceStatusEvent(namespace,
                                         NamespaceStatus.GAP_DETECTED,
                                         MessageNum.sessionKey(startMsgNum),
                                         MessageNum.sequenceNum(startMsgNum));

            Envelope envelope =
                new Envelope(namespace, statusEvent, Envelope.Type.WRITE);

            scheduleNamespaceEnvelope(envelope, getDefaultPriority(namespace));
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void gapRecovered(String namespace, int msgNum)
        {
            NamespaceStatusEvent statusEvent =
                new NamespaceStatusEvent(namespace,
                                         NamespaceStatus.GAP_RECOVERED,
                                         MessageNum.sessionKey(msgNum),
                                         MessageNum.sequenceNum(msgNum));

            Envelope envelope =
                new Envelope(namespace, statusEvent, Envelope.Type.WRITE);

            scheduleNamespaceEnvelope(envelope, getDefaultPriority(namespace));
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void unrecoverableGap(
            String namespace, int startMsgNum, int endMsgNum)
        {
            NamespaceStatusEvent statusEvent =
                new NamespaceStatusEvent(namespace,
                                         NamespaceStatus.GAP_UNRECOVERABLE,
                                         MessageNum.sessionKey(endMsgNum),
                                         MessageNum.sequenceNum(endMsgNum));

            Envelope envelope =
                new Envelope(namespace, statusEvent, Envelope.Type.WRITE);

            scheduleNamespaceEnvelope(envelope, getDefaultPriority(namespace));
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void messageNumUpdated(String namespace, int messageNum)
        {
            Envelope env = new Envelope(namespace,
                                        new NoOpEvent(namespace, messageNum),
                                        Envelope.Type.UPDATE);
            scheduleNamespaceEnvelope(env, getDefaultPriority(namespace));
        }

        /**
         * Returns the default priority level to be used for a namespace
         * for scheduling NamespaceStatusEvent with the MWC worker.
         */
        private Priority getDefaultPriority(String namespace)
        {
            //
            // If traffic prioritization is enabled, then use the
            // default priority level specified by the user.
            //
            if (SwiftProperties.isAllowTrafficPrioritization()) {
                return SwiftConfig.getConfig(namespace).getDefaultTrafficPriority();
            }

            return Priority.LOW;
        }
    }

    /**
     * Implementation of {@link ResolverSharpServerInfoCallback} to process
     * the DomainResolver's sharp server information received.
     */
    private class ResolverSharpServerInfoHandler implements
        ResolverSharpServerInfoCallback
    {
        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveResolverSharpServerInfo(
            String domain, InetSocketAddress serverAddr)
        {
            // Pass the resolver's sharp server information to upper layers.

            LOG.info("Received resolver sharp server address "
                     + serverAddr + " for domain " + domain);

            // Hand the event to the worker thread; this will actually be
            // consumed by applications(!)
            schedule(
                () -> receive(
                    new Envelope(
                        domain, // ???
                        new ResolverSharpServerPresenceEvent(domain, serverAddr),
                        Envelope.Type.WRITE
                    )
                ),
                0L,
                null
            );
        }
    }

    /**
     * A control event class to encapsulate the messages
     * received over the network
     */
    private static class ReceiveEvent implements Event
    {
        private static final long serialVersionUID = 6643599613567761835L;
        private transient final ByteBuffer myMessage;
        private final String myNamespace;

        /**
         * Constructor.
         */
        public ReceiveEvent(ByteBuffer message, String namespace)
        {
            myMessage = message;
            myNamespace = namespace;
        }

        /**
         * Returns the received message.
         */
        public ByteBuffer getMessage()
        {
            return myMessage;
        }

        /**
         * Returns the namespace the message was received on.
         */
        public String getNamespace()
        {
            return myNamespace;
        }
    }

    private static class ReceiveDataEvent extends ReceiveEvent
    {
        private static final long serialVersionUID = -9139176073275387699L;
        private final int myMessageNumber;

        public ReceiveDataEvent(
            ByteBuffer message, String namespace, int msgNum)
        {
            super(message, namespace);
            myMessageNumber = msgNum;
        }

        public int getMessageNumber()
        {
            return myMessageNumber;
        }
    }

    private class ReceiveDataEventHandler implements Worker.Handler
    {
        /**
         * Callback when a message is received on a topic for which the
         * application is subscribed to.
         *
         * <p>First byte of the message represents the type of message.
         * Depending on the type, make appropriate upcall.
         */
        @Override
        public void handle(Object object)
        {
            ReceiveDataEvent receiveEvent = (ReceiveDataEvent) object;
            ByteBuffer data = receiveEvent.getMessage();
            String namespace = receiveEvent.getNamespace();

           // Note that we don't really expect to receive null messages.
           // We always expect to have at least 11 bytes (version, message type,
           // traffic type and ProcessId).
            if ((data == null) || (data.remaining() < DATA_OFFSET)) {
                return;
            }

            // We don't need to process this message if we have unsubscribed
            // from this namespace.
            if (myUnsubscribedSubjects.contains(namespace)) {
                return;
            }

            int processIdStartPos = data.position() + PROCESS_ID_OFFSET;
            int dataStartPos = data.position() + DATA_OFFSET;

            byte hdrVersionByte = data.get();
            byte typeByte = data.get();

            // The first byte should always match the HEADER_VERSION.
            if (hdrVersionByte != HEADER_VERSION) {
                if (hdrVersionByte == SecuritySegment.VERSION_ID) {
                    throw new ApplicationDeath("Secured data received on unsecured namespace: " +
                                               namespace +
                                               " version id " +
                                               hdrVersionByte +
                                               ", dropping the event.");
                }
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "Ignoring message with invalid version: "
                            + hdrVersionByte + " (expecting " + HEADER_VERSION
                            + ")");
                }
                return;
            }

            data.position(processIdStartPos);
            long processId = data.getLong();

            // If we are supposed to ignore messages that were sent
            // by this process, then check whether the process id matches.
            if (SwiftProperties.isIgnoreSelf() && (processId == PROCESS_ID)) {
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "Ignoring our own data message on topic: "
                            + namespace);
                }

                myTransportUpCallStats.incrReceivedIgnoreSelfReceivedPkts();
                return;
            }

            data.position(dataStartPos);

            switch (typeByte) {

                case TYPE_PUBLISH:
                    myTransportUpCallStats.incrReceivedPublishPkts();
                    onReceivePublish(receiveEvent);
                    break;

                case TYPE_UNPUBLISH:
                    myTransportUpCallStats.incrReceivedUnpublishPkts();
                    onReceiveUnpublish(receiveEvent);
                    break;

                case TYPE_SUBSCRIBE:
                    myTransportUpCallStats.incrReceivedSubscribePkts();
                    onReceiveSubscribe(receiveEvent);
                    break;

                case TYPE_UNSUBSCRIBE:
                    myTransportUpCallStats.incrReceivedUnsubscribePkts();
                    onReceiveUnsubscribe(receiveEvent);
                    break;

                case TYPE_UPDATE:
                    myTransportUpCallStats.incrReceivedUpdatePkts();
                    onReceiveUpdate(receiveEvent, processId);
                    break;

                case TYPE_READ:
                    myTransportUpCallStats.incrReceivedReadPkts();
                    onReceiveRead(receiveEvent);
                    break;

                default:
                    LOG.severe("Received unknown message type on topic: "
                        + namespace);
                    throw new IllegalArgumentException(
                        "Unknown Message Type with topic: "
                        + namespace + " type " + typeByte);
            }
        }

        /**
         * Called when we receive TYPE_PUBLISH.
         *
         * @param msg ReceiveDataEvent object encapsulating the received data
         */
        private void onReceivePublish(ReceiveDataEvent msg)
        {
            LOG.log(Level.FINEST, "Received publish event");
            publishCb(msg.getNamespace());
        }

        /**
         * Called when we receive TYPE_UNPUBLISH.
         *
         * @param msg ReceiveDataEvent object encapsulating the received data
         */
        private void onReceiveUnpublish(ReceiveDataEvent msg)
        {
            LOG.log(Level.FINEST, "Received unpublish event");
            unpublishCb(msg.getNamespace());
        }

        /**
         * Called when we receive TYPE_SUBSCRIBE.
         *
         * @param msg ReceiveDataEvent object encapsulating the received data
         */
        private void onReceiveSubscribe(ReceiveDataEvent msg)
        {
            LOG.log(Level.FINEST, "Received subscribe event");
            subscribeCb(msg.getNamespace());
        }

        /**
         * Called when we receive TYPE_UNSUBSCRIBE.
         *
         * @param msg ReceiveDataEvent object encapsulating the received data
         */
        private void onReceiveUnsubscribe(ReceiveDataEvent msg)
        {
            LOG.log(Level.FINEST, "Received unsubscribe event");
            unsubscribeCb(msg.getNamespace());
        }

        /**
         * Called when we receive TYPE_UPDATE.
         *
         * @param msg ReceiveDataEvent object encapsulating the received data
         * @param processId The ProcessId received in the update.
         */
        private void onReceiveUpdate(ReceiveDataEvent msg, long processId)
        {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Received update event "
                        + msg.getNamespace());
            }

            ByteBuffer buf = msg.getMessage();
            updateCb(msg.getNamespace(),
                     buf.array(),
                     buf.arrayOffset() + buf.position(),
                     msg.getMessageNumber(),
                     processId);
        }

        /**
         * Called when we receive TYPE_READ.
         *
         * @param msg ReceiveDataEvent object encapsulating the received data
         */
        private void onReceiveRead(ReceiveDataEvent msg)
        {
            ByteBuffer buf = msg.getMessage();

            byte[] data = buf.array();

            // offset is rewound back to the beginning of the
            // requester process ID
            int offset = buf.arrayOffset() + buf.position() - 8;

            RequestId requestId = RequestId.fromBytes(data, offset);
            offset += requestId.getSerializedLength();

            readCb(msg.getNamespace(), data, offset, requestId);
        }
    }

    /**
     * A control event class to encapsulate the messages
     * received over the network.
     */
    private static class ReceiveRequestEvent extends ReceiveEvent
    {
        private static final long serialVersionUID = 6900840030897535761L;
        private transient final RequestToken myToken;
        private final int mySessionKey;
        private final String myAuthenticatedUser;

        public ReceiveRequestEvent(ByteBuffer message,
                                   String namespace,
                                   RequestToken token,
                                   int sessionKey,
                                   String authenticatedUser)
        {
            super(message, namespace);
            myToken      = token;
            mySessionKey = sessionKey;
            myAuthenticatedUser = authenticatedUser;
        }

        public RequestToken getToken()
        {
            return myToken;
        }

        public int getSessionKey()
        {
            return mySessionKey;
        }

        public String getAuthenticatedUser()
        {
            return myAuthenticatedUser;
        }
    }

    private class ReceiveRequestEventHandler implements Worker.Handler
    {
        /**
         * Callback when a message is received on a topic for which the
         * application is subscribed to.
         *
         * <p>First byte of the message represents the type of message.
         * Depending on the type, make appropriate upcall.
         */
        @Override
        public void handle(Object object)
        {
            ReceiveRequestEvent receiveEvent = (ReceiveRequestEvent) object;
            ByteBuffer data = receiveEvent.getMessage();
            String namespace = receiveEvent.getNamespace();
            RequestToken token = receiveEvent.getToken();
            int sessionKey     = receiveEvent.getSessionKey();
            String authenticatedUser = receiveEvent.getAuthenticatedUser();

            RequestId requestId = null;
            //
            // If the RequestToken is not null, generate a unique identifier
            // and map it to the token object. This is needed to reply to
            // this request because respond() method should be invoked with the
            // same token.
            //
            if (token != null) {
                requestId = RequestId.generate();
                myRequestIdToTokenMap.put(requestId, token);
            }

            // Note that we don't really expect to receive null messages.
            // We always expect to have at least 11 bytes (version, message type,
            // traffic type and ProcessId).
            if ((data == null) || (data.remaining() < DATA_OFFSET)) {
                return;
            }

            int processIdStartPos = data.position() + PROCESS_ID_OFFSET;
            int dataStartPos = data.position() + DATA_OFFSET;

            byte hdrVersionByte = data.get();
            byte typeByte = data.get();

            // The first byte should always match the HEADER_VERSION.
            if (hdrVersionByte != HEADER_VERSION) {
                if (hdrVersionByte == SecuritySegment.VERSION_ID) {
                    throw new ApplicationDeath("Secured data received on unsecured namespace: " +
                                               namespace +
                                               " version id " +
                                               hdrVersionByte +
                                               ", stopping the application.");
                }
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "Ignoring message with invalid version: "
                            + hdrVersionByte + " (expecting " + HEADER_VERSION
                            + ")");
                }
                return;
            }

            // Position the data to the start of ProcessId.
            data.position(processIdStartPos);
            long processId = data.getLong();

            // If it is a write/command message and if we are supposed to
            // ignore messages that were sent by this process, then check
            // whether the process id matches.
            if ((typeByte == TYPE_WRITE) || (typeByte == TYPE_COMMAND)) {

                if (SwiftProperties.isIgnoreSelf() && (processId == PROCESS_ID)) {
                    if (LOG.isLoggable(Level.FINEST)) {
                        LOG.log(Level.FINEST,
                                "Ignoring our own request on topic: "
                                + namespace);
                    }

                    myTransportUpCallStats.incrReceivedIgnoreSelfReceivedPkts();
                    return;
                }
            }

            data.position(dataStartPos);

            switch (typeByte) {

            // Pass the id to the subclasses. Subclasses implementing
            // command with reply maintain a hash map from the request
            // event to the id. When the application sends reply
            // (which encapsulates the request event), subclasses gives
            // the request id. Using this request id, get the
            // SwiftMessage.Message object and call respond().
            case TYPE_COMMAND_WITH_REPLY:
                myTransportUpCallStats.incrReceivedCommandWithReplyPkts();
                commandWithReplyCb(namespace,
                                   data.array(),
                                   data.arrayOffset() + data.position(),
                                   sessionKey,
                                   processId,
                                   requestId);
                break;

            case TYPE_WRITE:
                myTransportUpCallStats.incrReceivedWritePkts();
                writeCb(namespace, data.array(),
                        data.arrayOffset() + data.position(),
                        sessionKey,
                        processId,
                        authenticatedUser);
                break;

            case TYPE_COMMAND:
                myTransportUpCallStats.incrReceivedCommandPkts();
                commandCb(namespace, data.array(),
                          data.arrayOffset() + data.position(),
                          sessionKey,
                          processId);
                break;

            case TYPE_COMMAND_INFO:
                myTransportUpCallStats.incrReceivedCommandInfoPkts();
                infoCb(namespace, requestId);

                break;

            case TYPE_WRITE_WITH_REPLY:
                myTransportUpCallStats.incrReceivedWriteWithReplyPkts();
                writeWithReplyCb(namespace,
                                 data.array(),
                                 data.arrayOffset() + data.position(),
                                 sessionKey,
                                 processId,
                                 requestId,
                                 authenticatedUser);
                break;

            default:
                LOG.severe("Invalid request type:"
                    + typeByte + " received on subject "
                    + namespace
                    + "Ignoring.");
                break;
            }
        }
    }

    /**
     * A internal event class to encapsulate the response information.
     */
    private static class ReceiveResponseEvent implements Event
    {
        private static final long serialVersionUID = -4326725637818157849L;
        private transient final RequestToken myRequestToken;
        private final int mySessionKey;
        private transient final ByteBuffer myMessage;

        /**
         * Constructor.
         */
        public ReceiveResponseEvent(
            ByteBuffer msg, RequestToken req, int sessionKey)
        {
            myMessage      = msg;
            myRequestToken = req;
            mySessionKey   = sessionKey;
        }

        /**
         * Returns the message.
         */
        public ByteBuffer getMessage()
        {
            return myMessage;
        }

        /**
         * Returns the request.
         */
        public RequestToken getToken()
        {
            return myRequestToken;
        }

        /**
         * Returns the session key.
         */
        public int getSessionKey()
        {
            return mySessionKey;
        }
    }

    /**
     * Processes the <code>ResponseEvent</code>. This mechanism is
     * currently used for implementing command with reply protocol.
     */
    private class ReceiveResponseEventHandler implements Worker.Handler
    {
        @Override
        public void handle(Object obj)
        {
            LOG.log(Level.FINEST, "Received response event");

            ReceiveResponseEvent event = (ReceiveResponseEvent) obj;
            ByteBuffer data = event.getMessage();
            RequestToken token = event.getToken();
            int sessionKey     = event.getSessionKey();

            RequestId requestId =
                myRequestTokenToRequestIdMap.remove(token);

            // The following can happen if the client responded more than
            // once or if our request timed out and we no longer care
            // about it. In such cases, we drop the message.
            if (requestId == null) {
                if (LOG.isLoggable(Level.WARNING)) {
                    LOG.log(Level.WARNING,
                            "Received response for requestId "
                            + token.getId()
                            + ", for which there is no associated "
                            + "request; dropping response."
                    );
                }
            }
            else {
                String subject = myRequestIdToSubjectMap.remove(requestId);

                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "Received response for request with id "
                            + token.getId()
                            + " on " + subject);
                }

                byte reqType =
                    myRequestIdToRequestTypeMap.remove(requestId).byteValue();

                // We may receive null messages when the publisher flushes
                // the source.  We can just ignore them.  We always expect
                // to have at least 2 bytes (version and message type).
                if ((data == null) || (data.remaining() < 1)) {
                    return;
                }

                byte hdrByte = data.get();

                // The first byte should always match the HEADER_VERSION.
                if (hdrByte != HEADER_VERSION) {
                    if (hdrByte == SecuritySegment.VERSION_ID) {
                        throw new ApplicationDeath("Secured data received on unsecured namespace: " +
                                                   subject +
                                                   " version id " +
                                                   hdrByte +
                                                   ", stopping the application.");
                    }
                    if (LOG.isLoggable(Level.FINEST)) {
                        LOG.log(Level.FINEST,
                                "Ignoring message with invalid version: "
                                + hdrByte + " (expecting " + HEADER_VERSION
                                + ")");
                    }
                    return;
                }

                long processId = data.getLong();

                // We use request ids to track replies for commands and
                // request events to to track replies for write events.
                //
                switch (reqType) {
                case TYPE_COMMAND_WITH_REPLY:
                    myTransportUpCallStats.incrReceivedReplyToCommandPkts();
                    replyToCommandCb(subject,
                                     data.array(),
                                     data.arrayOffset() + data.position(),
                                     sessionKey,
                                     processId,
                                     requestId);

                    break;

                case TYPE_WRITE_WITH_REPLY:
                    myTransportUpCallStats.incrReceivedReplyToWritePkts();
                    replyToWriteCb(subject,
                                   data.array(),
                                   data.arrayOffset() + data.position(),
                                   sessionKey,
                                   processId,
                                   requestId);
                    break;

                default:
                    LOG.severe("Invalid reply type: "
                        + reqType + " received on subject " + subject
                        + "; Ignoring.");
                    break;
                }
            }
        }
    }

    /**
     * Constructor with no argument
     */
    public AbstractSwiftTransport()
    {
        registerMBean();
    }

    /**
     * Starts the transport.
     */
    @Override
    public void start()
    {
        LOG.info("SwiftTransport starting...");

        mySwiftClient = SwiftClientInstance.getInstance();

        // Setup the required listeners.
        mySwiftClient.setSwiftEventQueueCallback(
            new SwiftEventQueueCallbackHandler());

        mySwiftClient.setSwiftReceiveCallback(new SwiftReceiveCallbackHandler());
        mySwiftClient.setSwiftFlushCallback(new SwiftFlushCallbackHandler());

        mySwiftClient.setSwiftNamespaceStatusCallback(
            new SwiftNamespaceStatusHandler());

        mySwiftClient.setResolverSharpServerInfoCallback(
            new ResolverSharpServerInfoHandler());

        mySwiftClient.start();

        final DefaultWorkerMetrics workerMetrics =
            new DefaultWorkerMetrics(
                getWorker(),
                Map.of(WorkerMonitor.State.WARNING,
                       getWorkerSizeWarnThreshold())
            );
        startSwiftStatsCollector(workerMetrics);

        myDurableSwiftAdapter = mySwiftClient.getDurableSwiftAdapter();

        myIsSendEnabled = true;

        long delayMs = SwiftProperties.getDelayBeforeLimitingMiddlewareQueueSizeMs();

        if (delayMs > 0) {

            // Do not impose any limit on the worker queue size until the
            // given delay elapses.
            myShouldLimitMiddlewareQueueSize = false;

            // Schedule a task to set myShouldBoundWorkerQueue
            // after the given delay.
            schedule(() -> {
                    myShouldLimitMiddlewareQueueSize = true;
                    if (SwiftProperties.isExposeMBeansToSonar()) {
                        mySonarWorkerMonitor =
                            new SonarWorkerMonitor(workerMetrics);
                    }
                },
                delayMs,
                null
            );
        }
        else {
            if (SwiftProperties.isExposeMBeansToSonar()) {
                mySonarWorkerMonitor = new SonarWorkerMonitor(workerMetrics);
            }
        }
    }

    /**
     * The SWIFT version is used while generating events that bypass the
     * regular MWC stack for efficiency reasons - hence it needs to be exposed
     * to the outside world.
     */
    public static byte getVersion()
    {
        return HEADER_VERSION;
    }

    /**
     * Stops the transport and releases associated resources.
     */
    @Override
    public void stop()
    {
        LOG.info("Shutting down SwiftTransport...");

        // Unregister MWC worker monitor from MBean server.
        if (SwiftProperties.isExposeMBeansToSonar() &&
            mySonarWorkerMonitor != null)
        {
            mySonarWorkerMonitor.unregister();
        }

        mySwiftClient.stop();
        myIsSendEnabled = false;
    }

    /**
     * Start the SwiftStatsCollector to collect and log SWIFT stats.
     *
     * @param workerMetrics The MWC worker queue metrics.
     */
    private void startSwiftStatsCollector(DefaultWorkerMetrics workerMetrics)
    {
        mySwiftStatsCollector =
            new SwiftStatsCollector(mySwiftClient.getSwiftStatsComputer(),
                                    List.of(workerMetrics));

        myTransportUpCallStats =
            mySwiftStatsCollector.getTransportUpCallStats();

        myTransportDownCallStats =
            mySwiftStatsCollector.getTransportDownCallStats();

        mySwiftStatsCollector.start();
    }

    /**
     * Calculate the warning threshold size for the MWC worker.
     *
     * @return The warning threshold size for the MWC worker.
     */
    private int getWorkerSizeWarnThreshold()
    {
        return (int) (
            SwiftProperties.getMiddlewareQueueSizeWarnThresholdRatio() *
                MAX_MWC_QUEUE_SIZE
        );
    }

    /**
     * Schedule a namespace-status related envelope for delivery on the worker
     * thread. This adds a special check which will only deliver the message if
     * we have not unsubscribed from the namespace before the time of receipt.
     */
    protected void scheduleNamespaceEnvelope(final Envelope envelope,
                                             final Priority priority)
    {
        schedule(
            () -> {
                if (!myUnsubscribedSubjects.contains(envelope.getDestination())) {
                    receiveAbove(envelope);
                }
            },
            0L,
            priority
        );
    }

    private void limitQueueSize()
    {
        // If we are configured not to impose any limit on the MWC Worker
        // queue size, simply return.
        if (!myShouldLimitMiddlewareQueueSize) {
            return;
        }

        long numPendingEvents = getWorker().getSizePending();

        // If we are supposed to limit the MWC queue size, we should
        // abort if we aren't clearing the MWC queue fast enough.
        if (numPendingEvents > MAX_MWC_QUEUE_SIZE) {

            throw new RuntimeException(
                "MWC worker queue contains " + numPendingEvents
                + " pending messages, exceeds threshold limit "
                + MAX_MWC_QUEUE_SIZE + "; THIS INDICATES APPLICATION "
                + "IS NOT PROCESSING EVENTS FAST ENOUGH!");
        }
    }

    /**
     * Sets up the underlying SWIFT layer to publish over the given namespace
     * and start receiving any requests/notifications.
     *
     * @param subject The namespace on which application is going to publish.
     */
    @Override
    public void publish(String subject)
    {
        myTransportDownCallStats.incrSentPublishPkts();

        if ((subject != null) && !subject.isEmpty()) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "DownCall: publishing on subject: " + subject);
            }

            myPublishingSubjects.add(subject);
            mySwiftClient.publish(subject);
        }
        else {
            LOG.severe("Attempt to publish invalid subject: '" + subject + "'" +
                       "; ignoring publish().");
        }
    }

    /**
     * Sets up the underlying SWIFT layer to unpublish over the given
     * namespace and stop receive any requests/notifications.
     *
     * @param subject The namespace on which application is going to unpublish.
     */
    @Override
    public void unpublish(String subject)
    {
        myTransportDownCallStats.incrSentPublishPkts();

        if ((subject != null) && !subject.isEmpty()) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST, "DownCall: unpublishing on subject: "
                        + subject);
            }

            if (myPublishingSubjects.remove(subject)) {
                mySwiftClient.unpublish(subject);
            }
        }
        else {
            LOG.severe("Attempt to unpublish invalid subject: '" + subject + "'" +
                       "; ignoring unpublish()");
        }
    }

    /**
     * Sets up the underlying SWIFT layer to subscribe to the given
     * namespace and start sending requests/notifications.
     *
     * @param subject the namespace to which application wants to subscribe.
     */
    @Override
    public void subscribe(final String subject)
    {
        myTransportDownCallStats.incrSentPublishPkts();

        if ((subject != null) && !subject.isEmpty()) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "DownCall: Sending notification to the publisher "
                        + "about the subscription "
                        + subject);
            }

            mySubscribedSubjects.add(subject);
            mySwiftClient.subscribe(subject);

            // Remove this namespace from the set of unsubscribed namespaces.
            myUnsubscribedSubjects.remove(subject);
        }
        else {
            LOG.severe("Attempt to subscribe to invalid subject:" +
                       " '" + subject + "'; ignoring subscribe()");
        }
    }

    /**
     * Sets up the underlying SWIFT layer to unsubscribe the given
     * namespace and stop sending requests/notifications.
     *
     * @param subject The namespace from which application wants to unsubscribe.
     */
    @Override
    public void unsubscribe(final String subject)
    {
        myTransportDownCallStats.incrSentPublishPkts();

        if ((subject != null) && !subject.isEmpty()) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST, "Unsubscribing from: " + subject);
            }

            if (mySubscribedSubjects.remove(subject)) {
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "DownCall: Sending notification to the publisher "
                            + "about the unsubscription "
                            + subject);
                }

                mySwiftClient.unsubscribe(subject);
            }

            myUnsubscribedSubjects.add(subject);
        }
        else {
            LOG.severe("Attempt to unsubscribe from invalid subject:" +
                       " '" + subject + "'; ignoring unsubscribe()");
        }
    }

    /**
     * Sends a downcall based on the envelope type.
     *
     * @param aEnvelope Envelope meant for the downcall.
     */
    @Override
    public void send(Envelope aEnvelope)
    {
        if (myIsSendEnabled) {
            String subject = aEnvelope.getDestination();
            Event event = aEnvelope.getEvent();

            switch (aEnvelope.getType()) {

            case UPDATE:
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "Sending update event: " + subject);
                }
                myTransportDownCallStats.incrSentUpdatePkts();
                update(subject, event);
                break;

            case WRITE:
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "Sending write event: " + subject);
                }
                myTransportDownCallStats.incrSentWritePkts();

                // If we are using durable SWIFT, check for events
                // that upper layers might send as WRITE.
                if (event instanceof TransmissionAckEvent) {
                    myDurableSwiftAdapter.ackTransmission(
                        subject,
                        ((TransmissionAckEvent) event).getLastReceivedMessageNum());
                    break;
                }

                write(subject, event);
                break;

            case WRITE_WITH_REPLY:
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "Sending write with reply event: " + subject);
                }
                myTransportDownCallStats.incrSentWriteWithReplyPkts();
                writeWithReply(subject, event);
                break;

            case REPLY:
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "Sending Reply to write with reply event: "
                            + subject);
                }
                myTransportDownCallStats.incrSentReplyToWritePkts();
                ReplyWrapperEvent replyEvent = (ReplyWrapperEvent) event;
                Event request = replyEvent.getRequest();
                Event reply = replyEvent.getReply();
                replyToWrite(subject, request, reply);
                break;

            case COMMAND:
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "Sending command event: " + subject);
                }
                myTransportDownCallStats.incrSentCommandPkts();
                command(subject, event);
                break;

            case COMMAND_WITH_REPLY:
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "Sending command with reply event: " + subject);
                }
                myTransportDownCallStats.incrSentCommandWithReplyPkts();
                commandWithReply(subject, event);
                break;

            case REPLY_TO_COMMAND:
                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "Sending reply to command with reply event: "
                            + subject);
                }
                myTransportDownCallStats.incrSentReplyToCommandPkts();
                ReplyWrapperEvent commandReplyEvent =
                    (ReplyWrapperEvent) event;
                Event commandRequest = commandReplyEvent.getRequest();
                Event commandReply = commandReplyEvent.getReply();
                replyToCommand(subject, commandRequest, commandReply);
                break;

            default:
                throw new IllegalArgumentException("Unknown Message Type"
                                                   + ", Subject "
                                                   + subject
                                                   + ", Envelope "
                                                   + aEnvelope);
            }
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void send(final TransportEvent event)
        throws IllegalStateException
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST, "DownCall: " + event);
        }

        if (event instanceof FlusherEvent) {
            // Flush all SWIFT channels using "null"
            mySwiftClient.flush(null, event);
        }
        else if (event instanceof ReplayRequestEvent) {
            // Sent by a local subscriber to request a replay from a remote
            // publisher
            final ReplayRequestEvent replayReq = (ReplayRequestEvent)event;

            final int start = MessageNum.sequenceNum(replayReq.getStart());
            final int end   = MessageNum.sequenceNum(replayReq.getEnd());

            if (start == SequenceNum.NULL &&
                end   == SequenceNum.MOST_RECENT)
            {
                myDurableSwiftAdapter.replayAllMessagesFromLogs(
                    replayReq.getNamespace()
                );
            }
            else if (start == SequenceNum.MOST_RECENT &&
                     end   == SequenceNum.MOST_RECENT)
            {
                myDurableSwiftAdapter.replayMostRecentMessage(
                    replayReq.getNamespace()
                );
            }
            else {
                LOG.severe("Dropping unhandled ReplayRequestEvent: " + event);
            }
        }
        else if (event instanceof RetransmissionRequestEvent) {
            // Sent by a local publisher to request that SWIFT retransmit
            // messages to the subscribers
            final RetransmissionRequestEvent retransReq =
                (RetransmissionRequestEvent)event;

            final int start = MessageNum.sequenceNum(retransReq.getStart());
            final int end   = MessageNum.sequenceNum(retransReq.getEnd());

            if (start == SequenceNum.MOST_RECENT &&
                end   == SequenceNum.MOST_RECENT)
            {
                myDurableSwiftAdapter.requestMostRecentMessage(
                    retransReq.getNamespace()
                );
            }
            else {
                LOG.severe("Dropping unhandled RetransmissionRequestEvent: " +
                           event);
            }
        }
        else if (event instanceof AssertAndAckMessageNumEvent) {
            final AssertAndAckMessageNumEvent aaame =
                (AssertAndAckMessageNumEvent)event;
            myDurableSwiftAdapter.assertAndAckMsgNum(aaame.getNamespace(),
                                                     aaame.getMessageNum());
        }
        else {
            super.send(event);
        }
    }

    /**
     * Sends an update event on subject namespace.
     *
     * @param subject the namespace to which update event should be sent.
     * @param payloadWriter Can serialize the payload to a stream.
     */
    protected void update(String subject, PayloadWriter payloadWriter)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "DownCall: Updating on subject: " + subject);
        }

        byte trafficType =
            SwiftConfig.getConfig(subject).getTrafficTypeHeaderByte();

        try {
            myDataOutputStream.flush();
            myByteArrayOutputStream.reset();
            myDataOutputStream.write(HEADER_VERSION);
            myDataOutputStream.write(TYPE_UPDATE);
            myDataOutputStream.write(trafficType);
            myDataOutputStream.write(ourProcessIdBytes);
            payloadWriter.writePayload(myDataOutputStream);
            myDataOutputStream.flush();
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }

        mySwiftClient.send(subject,
                           myByteArrayOutputStream.getBuffer(),
                           0,
                           myByteArrayOutputStream.getCount());
    }

    /**
     * Sends a write event on subject namespace.
     *
     * @param subject the namespace to which write event should be sent.
     * @param payloadWriter Can serialize the payload to a stream.
     */
    protected void write(String subject, PayloadWriter payloadWriter)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "DownCall: writing on subject: " + subject);
        }

        byte trafficType =
            SwiftConfig.getConfig(subject).getTrafficTypeHeaderByte();

        try {
            myDataOutputStream.flush();
            myByteArrayOutputStream.reset();
            myDataOutputStream.write(HEADER_VERSION);
            myDataOutputStream.write(TYPE_WRITE);
            myDataOutputStream.write(trafficType);
            myDataOutputStream.write(ourProcessIdBytes);
            payloadWriter.writePayload(myDataOutputStream);
            myDataOutputStream.flush();
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }

        mySwiftClient.request(subject,
                              myByteArrayOutputStream.getBuffer(),
                              0,
                              myByteArrayOutputStream.getCount(),
                              false);
    }

    /**
     * Sends a write with reply event on source subject namespace.
     * For the subclasses response will be delivered using with this namespace
     * only.
     *
     * @param subject the namespace to which write with reply event
     *                      should be sent.
     * @param payloadWriter Can serialize the payload to a stream.
     * @param requestId Id for the request event.
     */
    protected void writeWithReply(String subject,
                                  PayloadWriter payloadWriter,
                                  RequestId requestId)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "DownCall: writeWithReply on subject: " + subject +
                    " [request id = " + requestId + "]");
        }

        byte trafficType =
            SwiftConfig.getConfig(subject).getTrafficTypeHeaderByte();

        try {
            myDataOutputStream.flush();
            myByteArrayOutputStream.reset();
            myDataOutputStream.write(HEADER_VERSION);
            myDataOutputStream.write(TYPE_WRITE_WITH_REPLY);
            myDataOutputStream.write(trafficType);
            myDataOutputStream.write(ourProcessIdBytes);
            payloadWriter.writePayload(myDataOutputStream);
            myDataOutputStream.flush();
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }

        sendRequest(subject,
                    myByteArrayOutputStream.getBuffer(),
                    myByteArrayOutputStream.getCount(),
                    requestId,
                    TYPE_WRITE_WITH_REPLY);
    }

    /**
     * Sends a read event on source subject namespace. Also, subscribes to
     * receiver subject namespace to receive responses for these read requests.
     *
     * @param sourceSubject the namespace to which read event should be sent.
     * @param receiverSubject the namespace to which application subscribes to,
     *                        to receive reply for this read event
     * @param payloadWriter Can serialize the payload to a stream.
     * @param requestId Id for the request event.
     */
    protected void read(String sourceSubject,
                        String receiverSubject,
                        PayloadWriter payloadWriter,
                        RequestId requestId)
    {
        if ((receiverSubject != null) && !receiverSubject.isEmpty()) {
            mySwiftClient.subscribe(receiverSubject);
        }

        if ((sourceSubject != null) && !sourceSubject.isEmpty()) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "DownCall: reading on subject: "
                        + sourceSubject);
            }

            byte trafficType =
                SwiftConfig.getConfig(sourceSubject).getTrafficTypeHeaderByte();

            try {
                myDataOutputStream.flush();
                myByteArrayOutputStream.reset();
                myDataOutputStream.write(HEADER_VERSION);
                myDataOutputStream.write(TYPE_READ);
                myDataOutputStream.write(trafficType);
                myDataOutputStream.writeLong(requestId.getProcessId());
                myDataOutputStream.writeLong(requestId.getId());
                payloadWriter.writePayload(myDataOutputStream);
                myDataOutputStream.flush();
            }
            catch (IOException e) {
                throw new RuntimeException(e);
            }

            mySwiftClient.send(sourceSubject,
                               myByteArrayOutputStream.getBuffer(),
                               0,
                               myByteArrayOutputStream.getCount());
        }
    }

    /**
     * Sends a command event on subject namespace.
     *
     * @param subject the namespace to which write event should be sent.
     * @param payloadWriter Can serialize the payload to a stream.
     */
    protected void command(String subject,
                           PayloadWriter payloadWriter)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "DownCall: command on subject: " + subject);
        }

        byte trafficType =
            SwiftConfig.getConfig(subject).getTrafficTypeHeaderByte();

        try {
            myDataOutputStream.flush();
            myByteArrayOutputStream.reset();
            myDataOutputStream.write(HEADER_VERSION);
            myDataOutputStream.write(TYPE_COMMAND);
            myDataOutputStream.write(trafficType);
            myDataOutputStream.write(ourProcessIdBytes);
            payloadWriter.writePayload(myDataOutputStream);
            myDataOutputStream.flush();
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }

        mySwiftClient.request(subject,
                              myByteArrayOutputStream.getBuffer(),
                              0,
                              myByteArrayOutputStream.getCount(),
                              false);
    }

    /**
     * Sends a command with reply event on subject namespace using Swift's
     * Request/Response feature. Subclasses implementing command with reply
     * supplies an identifier to which they have mapped the request event.
     * After sending the request, RequestToken is mapped to the same id. This is
     * because, when the response is delivered, it comes with the original
     * RequestToken object. And using the map, the corresponding request can be
     * known.
     *
     * @param subject the namespace to which commandWithReply should be sent
     * @param payloadWriter Can serialize the payload to a stream.
     * @param requestId Id for the request event.
     */
    protected void commandWithReply(String subject,
                                    PayloadWriter payloadWriter,
                                    RequestId requestId)
    {
        if (payloadWriter != null) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "DownCall: commandWithReply on subject: " + subject
                        + " [request id = " + requestId + "]");
            }

            byte trafficType =
                SwiftConfig.getConfig(subject).getTrafficTypeHeaderByte();

            try {
                myDataOutputStream.flush();
                myByteArrayOutputStream.reset();
                myDataOutputStream.write(HEADER_VERSION);
                myDataOutputStream.write(TYPE_COMMAND_WITH_REPLY);
                myDataOutputStream.write(trafficType);
                myDataOutputStream.write(ourProcessIdBytes);
                payloadWriter.writePayload(myDataOutputStream);
                myDataOutputStream.flush();
            }
            catch (IOException e) {
                throw new RuntimeException(e);
            }
            sendRequest(subject,
                        myByteArrayOutputStream.getBuffer(),
                        myByteArrayOutputStream.getCount(),
                        requestId,
                        TYPE_COMMAND_WITH_REPLY);
        }
        else {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "DownCall: commandInfo on subject: " + subject
                        + " [request id = " + requestId + "]");
            }

            sendRequest(subject,
                        COMMAND_INFO_MESSAGE,
                        COMMAND_INFO_MESSAGE.length,
                        requestId,
                        TYPE_COMMAND_WITH_REPLY);
        }
    }

    /**
     * This method will send a response by using Swift request-and-response
     * and record in our map.
     *
     * @param subject     Subject on which we are responding.
     * @param msg         Message.
     * @param length      Message length.
     * @param requestId   Id of the sending event.
     * @param requestType Type of request we are sending(command/write).
     */
    private void sendRequest(String subject,
                             byte[] msg,
                             int length,
                             RequestId requestId,
                             Byte requestType)
    {
        RequestToken requestToken =
            mySwiftClient.request(subject, msg, 0, length, true);

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.finest("sent request with token " + requestToken.getId()
                       + " on " + subject);
        }

        // TODO: let's not have so many maps...
        myRequestTokenToRequestIdMap.put(requestToken, requestId);
        myRequestIdToRequestTypeMap.put(requestId, requestType);
        myRequestIdToSubjectMap.put(requestId, subject);
    }

    /**
     * This method will send a response using Swift request-response
     * protocol.
     *
     * @param subject      Subject on which we are responding.
     * @param msg          Message.
     * @param length       Message length.
     * @param messageId    Id of the event for which we are responding.
     */
    private void sendResponse(String subject,
                              byte[] msg,
                              int length,
                              RequestId messageId)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Downcall: replying on subject: " + subject);
        }

        RequestToken requestToken = myRequestIdToTokenMap.remove(messageId);

        mySwiftClient.respond(requestToken, msg, 0, length);

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Sent response with token " + requestToken.getId()
                    + " on " + subject);
        }
    }

    /**
     * Sends a reply to write request.
     *
     * @param subject the namespace to which reply event should be sent.
     * @param payloadWriter Can serialize the payload to a stream.
     * @param requestId Identifier for reply event.
     */
    protected void replyToWrite(String subject,
                                PayloadWriter payloadWriter,
                                RequestId requestId)
    {
        try {
            myDataOutputStream.flush();
            myByteArrayOutputStream.reset();
            myDataOutputStream.write(HEADER_VERSION);
            myDataOutputStream.write(ourProcessIdBytes);
            payloadWriter.writePayload(myDataOutputStream);
            myDataOutputStream.flush();
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }

        sendResponse(subject,
                     myByteArrayOutputStream.getBuffer(),
                     myByteArrayOutputStream.getCount(),
                     requestId);
    }

    /**
     * Sends a reply to command request using Swift Request/Response
     * feature.
     *
     * @param subject   Subject to which we're replying (for logging use only).
     * @param payloadWriter Can serialize the payload to a stream.
     * @param messageId Identifier for reply event.
     */
    protected void replyToCommand(String subject,
                                  PayloadWriter payloadWriter,
                                  RequestId messageId)
    {
        try {
            myDataOutputStream.flush();
            myByteArrayOutputStream.reset();
            myDataOutputStream.write(HEADER_VERSION);
            myDataOutputStream.write(ourProcessIdBytes);
            payloadWriter.writePayload(myDataOutputStream);
            myDataOutputStream.flush();
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }

        sendResponse(subject,
                     myByteArrayOutputStream.getBuffer(),
                     myByteArrayOutputStream.getCount(),
                     messageId);
    }

    /********************** Upcalls ****************************/

    /**
     * Notifies the application that a namespace has been published.
     *
     * @param subject The namespace that has been published.
     * @param evt The publish event.
     */
    protected void publishCb(String subject, Event evt)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "UpCall: publishing on subject: " + subject);
        }

        // Explcitly not sent back up the stack
    }

    /**
     * Notifies the application that a namespace has been unpublished.
     *
     * @param subject The namespace that has been unpublished.
     * @param evt The unpublish event.
     */
    protected void unpublishCb(String subject, Event evt)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "UpCall: unpublishing on subject: " + subject);
        }

        // Explcitly not sent back up the stack
    }

    /**
     * Notifies the application about a process subscribed to a namespace.
     *
     * @param subject The namespace to which an application is subscribed.
     * @param evt The subscribe event.
     */
    protected void subscribeCb(String subject, Event evt)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "UpCall: subscribing on subject: " + subject);
        }

        // Explcitly not sent back up the stack
    }

    /**
     * Notifies the application about a process unsubscribed from a namespace.
     *
     * @param subject The namespace from which an application is unsubscribed.
     * @param evt The unsubscribe event.
     */
    protected void unsubscribeCb(String subject, Event evt)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Delivering UNSUBSCRIBE status event to the upper layers"
                    + " on subject: " + subject);
        }

        // Explcitly not sent back up the stack
    }

    /**
     * Delivers an update event.
     *
     * @param subject the namespace to which updateEvent has come.
     * @param updateEvent the update event.
     */
    protected void updateCb(String subject, Event updateEvent)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "UpCall: updating on subject: " + subject);
        }

        receive(subject, Envelope.Type.UPDATE, updateEvent);
    }

    /**
     * Delivers a write event.
     *
     * @param subject the namespace to which writeEvent has come.
     * @param writeEvent the write event.
     */
    protected void writeCb(String subject, Event writeEvent)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "UpCall: writing on subject: " + subject);
        }

        receive(subject, Envelope.Type.WRITE, writeEvent);
    }

    /**
     * Delivers a write with reply event.
     *
     * @param subject the namespace to which write with reply event has come.
     * @param requestEvent the write with reply request event.
     */
    protected void writeWithReplyCb(String subject, Event requestEvent)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "UpCall: write with reply on subject: "
                    + subject);
        }

        receive(subject, Envelope.Type.WRITE_WITH_REPLY, requestEvent);
    }

    /**
     * Delivers a command event.
     *
     * @param subject the namespace to which command event has come.
     * @param commandEvent the command event.
     */
    protected void commandCb(String subject, Event commandEvent)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "UpCall: commandCb on subject: " + subject);
        }

        receive(subject, Envelope.Type.COMMAND, commandEvent);
    }

    /**
     * Delivers a command with reply event.
     *
     * @param subject the namespace to which command with reply event has come.
     * @param requestEvent the command with reply request event.
     */
    protected void commandWithReplyCb(String subject, Event requestEvent)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "UpCall: commandWithReplyCb on subject: " + subject);
        }

        receive(subject, Envelope.Type.COMMAND_WITH_REPLY, requestEvent);
    }

    /**
     * Delivers a command info event.
     *
     * @param subject the namespace to which command with reply event has come.
     * @param requestEvent the commandInfo request event.
     */
    protected void infoCb(String subject, Event requestEvent)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "UpCall: infoCb on subject: " + subject);
        }

        receive(subject, Envelope.Type.COMMAND_INFO, requestEvent);
    }

    /**
     * Delivers a reply event.
     *
     * @param subject the namespace to which replyEvent has come.
     * @param requestEvent the original request event.
     * @param responseEvent response event to the request event.
     */
    protected void replyCb(String subject, Event requestEvent,
                           Event responseEvent)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Received reply to write on: " + subject);
        }

        receive(subject, Envelope.Type.REPLY, requestEvent, responseEvent);
    }

    /**
     * Delivers a reply event.
     *
     * @param subject       The namespace to which replyEvent has come.
     * @param requestEvent  The original request event.
     * @param responseEvent The response to the request.
     */
    protected void replyToCommandCb(String subject,
                                    Event requestEvent,
                                    Event responseEvent)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Received reply to command on: " + subject);
        }

        receive(subject,
                Envelope.Type.REPLY_TO_COMMAND,
                requestEvent,
                responseEvent);
    }

    /**
     * Handles the DomainStatus change notification.
     *
     * <p>Note that this method should be overridden by the sub-classes to
     * deliver the DomainStatus if needed. Currently we do not deliver
     * the DomainStatus in this dummy implementation.</p>
     *
     * @param domainName The multicast domain name whose status is changed.
     * @param isUp   True if the domain status changed to up, false otherwise.
     */
    protected void handleDomainStatus(String domainName, boolean isUp)
    {
        // Dummy implementation.
    }

    /**
     * Receives an envelope meant for an upcall.
     *
     * @param aEnvelope Envelope meant to be sent up.
     */
    @Override
    public void receive(Envelope aEnvelope)
    {
        receiveAbove(aEnvelope);
    }

    /**
     * Invokes the receive of the context with an event.
     *
     * @param aDestination destination for the event.
     * @param aType type of the event.
     * @param aEvent event meant for sending to the upper layers.
     */
    private void receive(String aDestination,
                         Envelope.Type aType,
                         Event aEvent)
    {
        receive(new Envelope(aDestination, aEvent, aType));
    }

    /**
     * Invokes the receive of the context with a wrapper event.
     *
     * @param aDestination destination for the event.
     * @param aType type of the event.
     * @param aRequest the original request event.
     * @param aResponse response event to the request event.
     */
    private void receive(String aDestination,
                         Envelope.Type aType,
                         Event aRequest,
                         Event aResponse)
    {
        ReplyWrapperEvent event = new ReplyWrapperEvent(aRequest, aResponse);
        receive(new Envelope(aDestination, event, aType));
    }

    /**
     * Checks whether we have already subscribed to the namespace or not.
     *
     * @param subject the namespace
     * @return true if there is have subscribed to this namespace.
     */
    protected boolean isSubscribedToNamespace(String subject)
    {
        return mySubscribedSubjects.contains(subject);
    }

    /**
     * Checks if the namespace contains wildcard character or not.
     *
     * @param subject the namespace
     * @return true if the namespace contains wildcard.
     */
    protected boolean isWildCardSubscription(String subject)
    {
        return subject.endsWith(WILD_CARD_STRING);
    }

    /* *************** Publication/Subscription MBean ************* */

    /**
     * Register an MBean for this instance with our JVM's MBeanServer.
     *
     * <p>We register an MBean for every AbstractSwiftTransport instance.
     */
    private void registerMBean()
    {
        try {
            DPlatformMBeanServer.registerMBean(new DMBeanImpl());
        }
        catch (NotCompliantMBeanException e) {
            throw new RuntimeException("DMBean can't be created.", e);
        }
    }

    /**
     * Helper class to flatten our publication &amp; subscription info
     * into a table.
     */
    public static class PublicationSubscriptionInfo implements Serializable
    {
        private static final long serialVersionUID = 1L;
        public static final List<String> COLUMNS =
            Collections.unmodifiableList(
                Arrays.asList("Namespace", "Published", "Subscribed")
            );

        private final String myNamespace;
        private final boolean myIsPublished;
        private final boolean myIsSubscribed;

        public PublicationSubscriptionInfo(String namespace,
                                           boolean isPublished,
                                           boolean isSubscribed)
        {
            myNamespace    = namespace;
            myIsPublished  = isPublished;
            myIsSubscribed = isSubscribed;
        }

        public String getNamespace()
        {
            return myNamespace;
        }

        public boolean isPublished()
        {
            return myIsPublished;
        }

        public boolean isSubscribed()
        {
            return myIsSubscribed;
        }
    }

    /**
     * DMBean interface to expose publication and subscription information
     * directly from the transport via JMX.
     */
    public interface DMBean
    {
        /**
         * Get the table of all namespaces that this transport is currently
         * publishing and subscribing to.
         */
        Set<PublicationSubscriptionInfo> getPublicationSubscriptionTable();

        /**
         * Get the columns to display from the PublicationSubscription table.
         */
        List<String> getPublicationSubscriptionTableColumnNames();
    }

    /**
     * DMBean implementation for this NamespaceStatusManager.
     */
    public class DMBeanImpl extends StandardMBean implements DMBean
    {
        /**
         * CTOR.
         */
        public DMBeanImpl() throws NotCompliantMBeanException
        {
            super(DMBean.class);
        }

        /**
         * Collect the namespace status information.  Note that
         * all the collections support concurrent access, so this
         * method is thread-safe (though it does not guarantee a
         * consistent picture, since the NamespaceStatusManager
         * does not make such a guarantee in its interface).
         *
         * {@inheritDoc}
         */
        @Override
        public Set<PublicationSubscriptionInfo> getPublicationSubscriptionTable()
        {
            // First, get the set of all namespaces to include.
            // We need to go through all our maps and take the union.
            Set<String> namespaces = new HashSet<>();
            namespaces.addAll(myPublishingSubjects);
            namespaces.addAll(mySubscribedSubjects);

            Set<PublicationSubscriptionInfo> table =
                new HashSet<>(namespaces.size());

            for (String ns : namespaces) {
                PublicationSubscriptionInfo info =
                    new PublicationSubscriptionInfo(
                        ns,
                        myPublishingSubjects.contains(ns),
                        mySubscribedSubjects.contains(ns)
                    );

                table.add(info);
            }

            return table;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public List<String> getPublicationSubscriptionTableColumnNames()
        {
            return PublicationSubscriptionInfo.COLUMNS;
        }
    }
}
