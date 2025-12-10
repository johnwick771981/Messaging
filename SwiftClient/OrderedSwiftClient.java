
package johnwick771981.smart.swift;

import johnwick771981.common.util.ApplicationDeath;
import johnwick771981.common.util.LogFactory;

import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * The use case of OrderedSwiftClient originated from OptTech#13753 where
 * the requirement was to support message ordering guarantees over non-durable
 * namespace. In the world of SWIFT, the message ordering guarantees are only
 * provided for durable namespace but the constraint is that a durable
 * namespace can only have a single publisher.
 *
 * <p>
 * The OrderedSwiftClient provides the support for message ordering guarantees
 * on namespaces with MULTIPLE PUBLISHERS if the config
 * {@code johnwick771981.smart.swift.IsOrdered} and {@code johnwick771981.smart.swift.IsDurable}
 * are set for that namespace.
 * </p>
 *
 * <p>
 * The {@code publish} method of this class modifies the name of ordered
 * namespace on which data is published by appending the SWIFT application id
 * {@code johnwick771981.smart.swift.applicationId} to it, thus providing the capability
 * to clients to have multiple publishers for a single namespace with durability
 * features. The obvious condition here is that each publisher process should
 * have a unique application id so that the encoded namespace is unique
 * as Durable namespaces only support single publisher.
 * For example, if two client applications with SWIFT app id
 * {@code <app_id1>} and {@code app_id2} are publishing data on the ordered
 * namespace {@code /guas/jpeqtrd/ordersys}, then the actual data will be
 * published on 2 different durable namespaces
 * {@code /guas/jpeqtrd/ordersys/<app_id1>} and
 * {@code /guas/jpeqtrd/ordersys/<app_id2>} by those 2 publishers respectively.
 * </p>
 *
 * <p>
 * The {@code subscribe} method of this class always subscribes to the wildcard
 * namespace for ordered namespaces. For example, if client application is
 * subscribing to namespace {@code /guas/jpeqtrd/ordersys}, the actual
 * subscription will happen on {@code /guas/jpeqtrd/ordersys/*}.
 * These modified namespaces are not visible to client apps as the
 * encoding and decoding of namespaces are internal to this class.
 * </p>
 *
 * <p>If the {@code johnwick771981.smart.swift.IsOrdered} config is not set for a
 * particular namespace then that namespace is treated in the same way as its
 * parent class {@link SwiftClient} would have treated it.</p>
 */
public class OrderedSwiftClient extends SwiftClient
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(OrderedSwiftClient.class);

    /**
     * Maximum bytes to buffer for the messages sent across all namespaces
     * for which we have not received the namespace UP notification.
     */
    private static final long MAX_BUFFERED_BYTES =
        SwiftProperties.getMaxOrderedNamespaceBufferedBytes();

    /**
     * The total number of bytes of data currently buffered for transmission,
     * across all namespaces which are awaiting the namespace UP notification.
     */
    private final AtomicLong myBufferedMsgBytes = new AtomicLong(0);

    /**
     * Mapping of namespace to its UP/DOWN status.
     */
    private final Map<String, Boolean> myUpNamespaces = new ConcurrentHashMap<>();

    /**
     * Mapping of ordered namespace to encoded namespace. The encoded namespace
     * has SWIFT application id appended in it.
     */
    private final Map<String, String> myOrderedToEncodedNamespace =
        new ConcurrentHashMap<>();

    /**
     * Mapping of encoded namespace to actual namespace. The encoded namespace
     * for an ordered namespace is a namespace with SWIFT application id appended
     * in it. The encoded namespace for an unordered namespace is same.
     */
    private final Map<String, String> myEncodedToActualNamespace =
        new ConcurrentHashMap<>();

    /**
     * Mapping of namespace to queue of buffered messages to be sent when we
     * receive namespace UP notification. This is used to buffer the messages
     * for cases where clients start sending messages before the namespace is UP.
     */
    private final Map<String, ConcurrentLinkedQueue<ByteBuffer>>
        myNamespaceToBufferedMsgs = new ConcurrentHashMap<>();

    /**
     * Mapping of namespace to the Swift application id of the process,
     * publishing on that namespace. This map will only have publisher id
     * for ordered namespaces as the encoded namespace contains the application
     * id of the publisher. The publisher id for unordered namespaces will be
     * empty string.
     */
    private final Map<String, String> myNamespaceToPublisherAppId =
        new ConcurrentHashMap<>();

    /**
     * Interface which defines the contract for message gap notifications
     * received on Ordered namespace.
     *
     */
    public interface MessageGapListener
    {
        /**
         * Callback to indicate that a gap has been detected on the ordered
         * namespace for the given publisher id.
         *
         * @param namespace      The ordered namespace on which gap was detected.
         * @param publisherAppId The SWIFT application id of the publisher for
         *                       which gap has been detected.
         * @param startMsgNum    Starting message number in the detected gap.
         * @param endMsgNum      Ending message number in the detected gap.
         */
        void gapDetected(String namespace,
                         String publisherAppId,
                         int startMsgNum,
                         int endMsgNum);

        /**
         * Callback to indicate that a gap has been recovered on the
         * ordered namespace for the given publisher id.
         *
         * @param namespace      The ordered namespace for which gap has been
         *                       recovered.
         * @param publisherAppId The SWIFT application id of the publisher for which
         *                       gap has been recovered.
         * @param messageNum     The next expected message number on the given
         *                       namespace.
         */
        void gapRecovered(String namespace,
                          String publisherAppId,
                          int messageNum);

        /**
         * Callback to indicate that an unrecoverable gap has been observed
         * on the ordered namespace for the given publisher id.
         *
         * @param namespace      The namespace on which unrecoverable gap is
         *                       detected.
         * @param publisherAppId The SWIFT application id of the publisher for which
         *                       gap has been recovered.
         * @param startMsgNum    The starting message number in the unrecoverable
         *                       gap.
         * @param endMsgNum      The ending message number in the unrecoverable gap.
         */
        void unrecoverableGap(String namespace,
                              String publisherAppId,
                              int startMsgNum,
                              int endMsgNum);
    }

    /**
     * A wrapper over the {@link SwiftReceiveCallback} to decode the name of
     * ordered namespace before notifying the client's callback.
     */
    private class OrderedSwiftReceiveCallback implements SwiftReceiveCallback
    {

        /**
         * Wrapped callback for notifying the received
         * data event/request/response events.
         */
        private final SwiftReceiveCallback myReceiveCallback;

        /**
         * CTOR.
         *
         * @param receiveCallback The callback to wrap for notifying the
         *                        received data event/request/response events.
         */
        OrderedSwiftReceiveCallback(SwiftReceiveCallback receiveCallback)
        {
            myReceiveCallback = receiveCallback;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveData(String namespace,
                                  ByteBuffer message)
        {
            if (myReceiveCallback == null ||
                shouldIgnoreSelfPublishedMsgs(namespace))
            {
                return;
            }

            myReceiveCallback.onReceiveData(decodeNamespace(namespace),
                                            message);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveRequest(String namespace,
                                     RequestToken token,
                                     ByteBuffer request)
        {
            String decodedNs = decodeNamespace(namespace);
            if (SwiftConfig.getConfig(decodedNs).isOrdered()) {
                LOG.warning("Receiving request is not supported for ordered namespace " +
                            namespace);
                return;
            }

            if (myReceiveCallback != null &&
                !shouldIgnoreSelfPublishedMsgs(namespace))
            {
                myReceiveCallback.onReceiveRequest(decodedNs, token, request);
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveResponse(RequestToken token,
                                      ByteBuffer response)
        {
            if (myReceiveCallback != null) {
                myReceiveCallback.onReceiveResponse(token, response);
            }
        }
    }

    /**
     * A wrapper over the {@link SwiftEventQueueCallback} to decode the name of
     * ordered namespace before notifying the client's callback.
     */
    private class OrderedSwiftEventQueueCallback
        implements SwiftEventQueueCallback
    {

        /**
         * Wrapped callback for notifying the received
         * data event/request/response events.
         */
        private final SwiftEventQueueCallback myEventQueueCallback;

        /**
         * CTOR.
         *
         * @param eventQueueCallback The callback to wrap for notifying the
         *                           received data event/request/response eve
         */
        OrderedSwiftEventQueueCallback(SwiftEventQueueCallback eventQueueCallback)
        {
            myEventQueueCallback = eventQueueCallback;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveData(String namespace,
                                  ByteBuffer message,
                                  int messageNum)
        {
            if (myEventQueueCallback == null ||
                shouldIgnoreSelfPublishedMsgs(namespace))
            {
                return;
            }

            myEventQueueCallback.onReceiveData(decodeNamespace(namespace),
                                               message,
                                               messageNum);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveRequest(String namespace,
                                     RequestToken token,
                                     int sessionKey,
                                     ByteBuffer request,
                                     String authenticatedUser)
        {
            if (myEventQueueCallback == null ||
                shouldIgnoreSelfPublishedMsgs(namespace))
            {
                return;
            }

            myEventQueueCallback.onReceiveRequest(decodeNamespace(namespace),
                                                  token,
                                                  sessionKey,
                                                  request,
                                                  authenticatedUser);

        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveResponse(RequestToken token,
                                      int sessionKey,
                                      ByteBuffer response)
        {
            if (myEventQueueCallback != null) {
                myEventQueueCallback.onReceiveResponse(token,
                                                       sessionKey,
                                                       response);
            }
        }

    }

    /**
     * The callback class to handle namespace status notifications.
     */
    private class OrderedSwiftNamespaceStatusCallback
        implements SwiftNamespaceStatusCallback
    {
        /**
         * Listener instance to which message gap notifications for ordered
         * namespaces will be sent. This can be {@code null}.
         */
        private MessageGapListener myMsgGapListener;

        /**
         * CTOR.
         *
         * @param msgGapListener The listener instance to which message gap
         *                       notifications are sent. This can be set to
         *                       null if clients are not interested in receiving
         *                       such notifications.
         */
        public OrderedSwiftNamespaceStatusCallback(
            MessageGapListener msgGapListener)
        {
            myMsgGapListener = msgGapListener;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void namespaceUp(String namespace, int messageNum)
        {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Received namespace UP for " + namespace);
            }

            myUpNamespaces.put(namespace, true);
            flushIfHasBufferedMsgs(namespace);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void namespaceDown(String namespace, int messageNum)
        {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Received namespace DOWN for " + namespace);
            }
            myUpNamespaces.remove(namespace);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void domainUp(String domain)
        {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Received domain UP for " + domain);
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void domainDown(String domain)
        {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Received domain DOWN for " + domain);
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void gapDetected(String namespace,
                                int startMsgNum,
                                int endMsgNum)
        {
            if (shouldIgnoreSelfPublishedMsgs(namespace)) {
                return;
            }

            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Gap detected on namespace: " + namespace +
                         ", startMsgNum: " + startMsgNum +
                         ", endMsgNum: " + endMsgNum);
            }

            if (myMsgGapListener != null) {
                myMsgGapListener.gapDetected(
                    decodeNamespace(namespace),
                    getPublisherAppId(namespace),
                    startMsgNum,
                    endMsgNum
                );
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void gapRecovered(String namespace, int messageNum)
        {
            if (shouldIgnoreSelfPublishedMsgs(namespace)) {
                return;
            }

            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Gap recovered on namespace: " +
                         namespace +
                         " till messageNum: " + messageNum);
            }

            if (myMsgGapListener != null) {
                myMsgGapListener.gapRecovered(
                    decodeNamespace(namespace),
                    getPublisherAppId(namespace),
                    messageNum
                );
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void unrecoverableGap(String namespace,
                                     int startMsgNum,
                                     int endMsgNum)
        {
            if (shouldIgnoreSelfPublishedMsgs(namespace)) {
                return;
            }

            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Unrecoverable gap on namespace: " +
                         namespace +
                         ", startMsgNum: " + startMsgNum +
                         ", endMsgNum: " + endMsgNum);
            }

            if (myMsgGapListener != null) {
                myMsgGapListener.unrecoverableGap(
                    decodeNamespace(namespace),
                    getPublisherAppId(namespace),
                    startMsgNum,
                    endMsgNum
                );
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void messageNumUpdated(String namespace,
                                      int messageNum)
        {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Message num updated on namespace: " +
                         namespace +
                         ", messageNum: " + messageNum);
            }
        }
    }

    /**
     * A wrapper over the {@link SwiftFlushCallback} to decode the name of
     * ordered namespace before notifying the client's callback.
     */
    private class OrderedSwiftFlushCallback implements SwiftFlushCallback
    {
        /**
         * Wrapped callback to be notified after namespace has been flushed.
         */
        private final SwiftFlushCallback myFlushCallback;

        /**
         * CTOR.
         *
         * @param flushCallback The flush callback to wrap. This will be invoked
         *                      after namespace has been flushed.
         */
        public OrderedSwiftFlushCallback(SwiftFlushCallback flushCallback)
        {
            myFlushCallback = flushCallback;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onFlushDone(String namespace,
                                boolean succeeded,
                                Object event)
        {
            if (myFlushCallback != null) {
                myFlushCallback.onFlushDone(decodeNamespace(namespace),
                                            succeeded,
                                            event);
            }
        }
    }

    /**
     * CTOR.
     */
    public OrderedSwiftClient()
    {
        super.setSwiftNamespaceStatusCallback(
            new OrderedSwiftNamespaceStatusCallback(null)
        );
    }

    /**
     * Set the callback for handling received messages directly in
     * the SWIFT I/O threads. Only data, request and response messages
     * received over non-durable channels are dispatched to this
     * callback. The given callback is wrapped in
     * {@link OrderedSwiftReceiveCallback} so that the details of ordered
     * namespace can be decoded before its invocation.
     *
     * @param callback The callback instance for receiving messages.
     */
    @Override
    public void setSwiftReceiveCallback(SwiftReceiveCallback callback)
    {
        super.setSwiftReceiveCallback(
            new OrderedSwiftReceiveCallback(callback)
        );
    }

    /**
     * Set the callback that should process received messages in the
     * SWIFT EventDispatcher thread. Currently, messages received
     * over durable channels are dispatched to this callback since
     * they are processed in the EventQueue thread.
     * The given callback is wrapped in {@link OrderedSwiftEventQueueCallback}
     * so that the details of ordered namespace can be decoded before its
     * invocation.
     */
    @Override
    public void setSwiftEventQueueCallback(SwiftEventQueueCallback callback)
    {
        super.setSwiftEventQueueCallback(
            new OrderedSwiftEventQueueCallback(callback)
        );
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void setSwiftNamespaceStatusCallback(
        SwiftNamespaceStatusCallback callback)
    {
        throw new UnsupportedOperationException(
            "Clients cannot set NamespaceStatusCallback.");
    }

    /**
     * Set the listener for message gap notifications on ordered namespace.
     *
     * @param messageGapListener The message gap listener instance.
     */
    public void setMessageGapListener(
        MessageGapListener messageGapListener)
    {
        super.setSwiftNamespaceStatusCallback(
            new OrderedSwiftNamespaceStatusCallback(messageGapListener)
        );
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void setSwiftFlushCallback(SwiftFlushCallback callback)
    {
        super.setSwiftFlushCallback(
            new OrderedSwiftFlushCallback(callback)
        );
    }

    /**
     * Publish the given namespace.
     *
     * <p>This method is an instruction to the underlying layer to
     * resolve this namespace and set up the required channels to publish
     * on this namespace. Refer the class docs for details around
     * how the publishing of ordered namespaces is handled.</p>
     *
     * @param namespace The namespace to be published.
     */
    @Override
    public void publish(String namespace)
    {
        if ((namespace == null) || namespace.isEmpty()) {
            throw new IllegalArgumentException(
                "Cannot publish on an invalid namespace: " + namespace);
        }

        final String encodedNs = encodeNamespace(namespace);
        super.publish(encodedNs);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void send(final String namespace,
                     byte[] message,
                     int offset,
                     int length)
    {
        if ((namespace == null) || namespace.isEmpty()) {
            throw new IllegalArgumentException(
                "Attempt to send a message over null/empty namespace.");
        }

        final String encodedNamespace = encodeNamespace(namespace);
        final PublisherChannel publisherChannel =
            getPublisherChannel(encodedNamespace);
        final boolean isDurable = publisherChannel.isDurable();

        if (!isDurable) {
            super.send(encodedNamespace,
                       message,
                       offset,
                       length);
            return;
        }

        if (isNamespaceUp(encodedNamespace)) {
            // We also attempt to flush messages here because, between the
            // isNamespaceUp check above and queuing the message in the buffer
            // (in the else block below), this thread could be interleaved by
            // the EventDispatcher thread. In such cases, the namespace may
            // become UP, and all previous messages could be flushed in
            // OrderedSwiftNamespaceStatusCallback.namespaceUp().
            // As a result, new messages might be added to the buffer after it
            // has already been flushed. We flush those messages here to ensure
            // none are left behind.
            flushIfHasBufferedMsgs(encodedNamespace);

            super.send(encodedNamespace,
                       message,
                       offset,
                       length);
        }
        else {
            // Buffer the messages until we have received namespace UP event
            // for this durable namespace.
            ByteBuffer buf = copyData(message,
                                      offset,
                                      length,
                                      isDurable,
                                      null);
            ConcurrentLinkedQueue<ByteBuffer> bufferedMsgs =
                myNamespaceToBufferedMsgs.computeIfAbsent(
                    encodedNamespace,
                    k -> new ConcurrentLinkedQueue<>()
                );

            if (exceededBufferThreshold()) {
                throw new IllegalStateException(
                    "Message buffer overflow!" +
                    "Max allowed bytes: " + MAX_BUFFERED_BYTES +
                    ", Current buffered bytes: " + myBufferedMsgBytes.get() +
                    ". This might happen because namespace UP event was not" +
                    " received leading to message buffer getting full.");
            }

            bufferedMsgs.add(buf);
            myBufferedMsgBytes.addAndGet(buf.remaining());
        }
    }

    /**
     * Check if the given namespace is UP.
     *
     * @param namespace The namespace for which we have to check UP status.
     * @return True if the namespace is UP, false otherwise.
     */
    private boolean isNamespaceUp(final String namespace)
    {
        return myUpNamespaces.containsKey(namespace);
    }

    /**
     * Flush all the buffered messages on the given namespace.
     *
     * @param namespace The namespace for which messages have to be flushed.
     */
    private void flushIfHasBufferedMsgs(final String namespace)
    {
        ConcurrentLinkedQueue<ByteBuffer> bufferedMsgs =
            myNamespaceToBufferedMsgs.get(namespace);
        if (bufferedMsgs == null || bufferedMsgs.isEmpty())
        {
            return;
        }

        final PublisherChannel publisherChannel =
            getPublisherChannel(namespace);
        if (SwiftProperties.isSendInEventQueueThreadEnabled()) {
            // When multiple threads call this flush method concurrently,
            // it's possible for this Runnable to be enqueued multiple
            // times on the EventDispatcher queue. However, this won't
            // cause race conditions or out-of-order message delivery.
            // The first Runnable executed by the EventDispatcher thread
            // will send all buffered messages, and any subsequent
            // executions will find the buffer empty for this namespace.
            getDispatcher().putRunnable(
                () -> flushBufferedMsgs(bufferedMsgs, publisherChannel)
            );
        }
        else {
            synchronized (getDispatcher()) {
                flushBufferedMsgs(bufferedMsgs, publisherChannel);
            }
        }
    }

    /**
     * Flush the buffered messages by sending them on the given publisher
     * channel.
     *
     * @param bufferedMsgs     The messages which are to be flushed.
     * @param publisherChannel The publisher channel on which messages will be
     *                         sent.
     */
    private void flushBufferedMsgs(
        final ConcurrentLinkedQueue<ByteBuffer> bufferedMsgs,
        final PublisherChannel publisherChannel)
    {
        ByteBuffer buf;
        while ((buf = bufferedMsgs.poll()) != null) {
            myBufferedMsgBytes.addAndGet(-buf.remaining());
            if (publisherChannel != null) {
                publisherChannel.sendData(buf);
            }
        }
    }

    /**
     * Check if the size of buffered messages have breached the max allowed
     * message buffering size.
     *
     * @return True if size of currently buffered messages is greater than or
     *         equal to the max allowed buffered size.
     */
    private boolean exceededBufferThreshold()
    {
        return myBufferedMsgBytes.get() >= MAX_BUFFERED_BYTES;
    }

    /**
     * {@inheritDoc}
     */
    public RequestToken request(final String namespace,
                                byte[] request,
                                int offset,
                                int length,
                                final boolean isExpectingResponse)
    {
        // We do not support sending requests for ordered namespace at the moment
        // as the subscriber does not know the SWIFT application id of the
        // publisher process and hence it cannot determine the namespace on which
        // it needs to send the request.
        // In the future, we can think about maybe sending request on wildcard
        // namespace for such cases, but that will make the request to go to
        // all the publishers publishing on that ordered namespace.
        if (SwiftConfig.getConfig(namespace).isOrdered()) {
            LOG.warning("Sending request is not supported for ordered namespace " +
                        namespace);
            return null;
        }

        return super.request(namespace,
                             request,
                             offset,
                             length,
                             isExpectingResponse);
    }

    /**
     * Subscribe to the given namespace.
     *
     * <p>As a result of this subscription, any messages sent by
     * publishers on the given namespace are delivered to the
     * {@link SwiftReceiveCallback} for unordered namespace and to
     * {@link SwiftEventQueueCallback} for ordered namespaces.
     *
     * @param namespace The namespace to which user wants to subscribe.
     */
    @Override
    public void subscribe(final String namespace)
    {
        if ((namespace == null) || namespace.isEmpty()) {
            throw new IllegalArgumentException(
                "Cannot subscribe to an invalid namespace: " + namespace);
        }

        String namespaceToSub = namespace;
        SwiftConfig swiftConfig = SwiftConfig.getConfig(namespace);
        if (swiftConfig.isOrdered()) {
            if (!namespace.endsWith("/*")) {
                namespaceToSub = namespace + "/*";
            }
        }

        super.subscribe(namespaceToSub);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void flush(final String namespace, final Object reply)
    {
        super.flush(encodeNamespace(namespace), reply);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void unpublish(final String namespace)
    {
        if ((namespace == null) || namespace.isEmpty()) {
            throw new IllegalArgumentException(
                "Cannot unpublish an invalid namespace: " + namespace);
        }

        String encodedNs = encodeNamespace(namespace);

        myOrderedToEncodedNamespace.remove(namespace);
        myEncodedToActualNamespace.remove(encodedNs);

        final ConcurrentLinkedQueue<ByteBuffer> bufferedMsgs =
            myNamespaceToBufferedMsgs.get(encodedNs);
        if (bufferedMsgs != null) {
            while (!bufferedMsgs.isEmpty()) {
                final ByteBuffer buf = bufferedMsgs.poll();
                myBufferedMsgBytes.addAndGet(-buf.remaining());
            }
        }
        myNamespaceToBufferedMsgs.remove(encodedNs);
        super.unpublish(encodedNs);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void unsubscribe(final String namespace)
    {
        if ((namespace == null) || namespace.isEmpty()) {
            throw new IllegalArgumentException(
                "Cannot unsubscribe an invalid namespace: " + namespace);
        }

        String namespaceToUnsub = namespace;
        SwiftConfig swiftConfig = SwiftConfig.getConfig(namespace);
        if (swiftConfig.isOrdered()) {
            if (!namespace.endsWith("/*")) {
                namespaceToUnsub = namespace + "/*";
            }
        }

        super.unsubscribe(namespaceToUnsub);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void stop()
    {
        super.stop();

        myUpNamespaces.clear();
        myEncodedToActualNamespace.clear();
        myOrderedToEncodedNamespace.clear();
        myNamespaceToPublisherAppId.clear();
        myNamespaceToBufferedMsgs.clear();
        myBufferedMsgBytes.set(0);
    }

    /**
     * Check if we should ignore messages received on the given namespace if
     * they were published by us.
     *
     * @param namespace The namespace on which the message was received.
     * @return True if we should ignore self-published messages, false otherwise.
     */
    private boolean shouldIgnoreSelfPublishedMsgs(final String namespace)
    {
        return SwiftProperties.isIgnoreSelf() && isPublishing(namespace);
    }

    /**
     * Encode the ordered namespace by appending the application id
     * {@code johnwick771981.smart.swift.applicationId} in its name.
     *
     * @param namespace The namespace to be encoded namespace.
     * @return The encoded namespace if the given namespace is an ordered
     *         namespace.
     */
    private String encodeNamespace(String namespace)
    {
        SwiftConfig swiftConfig = SwiftConfig.getConfig(namespace);
        if (swiftConfig.isOrdered()) {
            String encodedNs = myOrderedToEncodedNamespace.get(namespace);
            if (encodedNs == null) {
                String applicationId = SwiftProperties.getApplicationId();
                if (applicationId.contains("/")) {
                    throw new ApplicationDeath(
                        "SWIFT application id cannot contain '/'."
                    );
                }
                encodedNs = namespace + "/" + applicationId;
                myOrderedToEncodedNamespace.put(namespace, encodedNs);
            }
            return encodedNs;
        }
        return namespace;
    }

    /**
     * Decode the given namespace by removing the application id
     * {@code johnwick771981.smart.swift.applicationId} from its name.
     *
     * @param namespace The namespace to be decoded.
     * @return The decoded namespace if the base namespace is an ordered
     *         namespace.
     */
    private String decodeNamespace(String namespace)
    {
        String decodedNs = myEncodedToActualNamespace.get(namespace);
        if (decodedNs != null) {
            return decodedNs;
        }

        int index = namespace.lastIndexOf("/");
        if (index == -1) {
            decodedNs = namespace;
        }
        else {
            String baseNamespace = namespace.substring(0, index);
            decodedNs = SwiftConfig.getConfig(baseNamespace).isOrdered() ?
                baseNamespace :
                namespace;
        }

        myEncodedToActualNamespace.put(namespace, decodedNs);
        return decodedNs;
    }

    /**
     * Get the SWIFT application id of the process publishing on the given
     * namespace. This method is only able to infer the publisher id for ordered
     * namespaces. It will return empty string non-ordered namespaces.
     *
     * @param namespace The namespace for which publisher id is required.
     * @return The SWIFT application id of the process publishing on the given
     *         namespace.
     */
    private String getPublisherAppId(final String namespace)
    {
        String appId = myNamespaceToPublisherAppId.get(namespace);
        if (appId != null) {
            return appId;
        }

        int index = namespace.lastIndexOf("/");
        if (index == -1) {
            appId = "";
        }
        else {
            String baseNamespace = namespace.substring(0, index);
            appId = SwiftConfig.getConfig(baseNamespace).isOrdered() ?
                namespace.substring(index + 1) :
                "";
        }

        myNamespaceToPublisherAppId.put(namespace, appId);
        return appId;
    }

}

