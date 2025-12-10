

package johnwick771981.smart.swift;

import johnwick771981.common.util.LogFactory;

import johnwick771981.smart.registry.NamespaceRegistrationStatus;
import johnwick771981.smart.swift.event.CheckDurableRegistrationEvent;
import johnwick771981.smart.swift.event.NamespaceRegistrationAction;
import johnwick771981.smart.swift.event.NamespaceStatus;
import johnwick771981.smart.swift.event.SelfAckEvent;
import johnwick771981.smart.swift.heartbeats.SendHeartbeatEvent;
import johnwick771981.smart.swift.stats.SwiftPublisherStats;
import johnwick771981.smart.swift.stats.SwiftStatistics;
import johnwick771981.smart.swift.storage.PublisherLog;

import java.nio.ByteBuffer;

import java.util.ArrayList;
import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * This class implements the features of a "durable" namespace publisher
 * for a given namespace.
 
 * For publishers, durable namespace features include:
 * <ul>
 * <li>Message session and sequence numbering
 * <li>Message logging and retransmission on request
 * <li>Heartbeats
 * <li>Namespace status.
 * </ul>
 */
public class DurablePublisherChannel extends PublisherChannel
{
    /* ************************ Constants *********************** */

    /** The logger. */
    private static final Logger LOG = LogFactory.getLogger(
        DurablePublisherChannel.class
    );

    /* ************************** Members ************************* */

    /**
     * The Registration information for the namespace on which this
     * this durable publisher is publishing.
     */
    private final Registration myRegistration;

    /**
     * The persistent store of our session key and (possibly) messages.
     */
    private final PublisherLog myMessageLog;

    /**
     * The current Status of this namespace (UP, DOWN).
     */
    private NamespaceStatus myStatus;

    /**
     * An instance of SendHeartbeatEvent, since it contains
     * no actual state so we can re-use the same one all the time.
     */
    private final SendHeartbeatEvent mySendHeartbeatEvent =
        new SendHeartbeatEvent(getNamespace());

    /**
     * The ClientId of the SwiftClient using this Channel.
     */
    private final ClientId myClientId;

    /**
     * Callback that processes requests received over this channel.
     */
    private final SwiftEventQueueCallback mySwiftEventQueueCallback;

    // --- Retransmission Services ---

    /**
     * Whether we are storing messages for retransmission.
     */
    private final boolean myIsStoreMessages;

    /**
     * True if this publisher should cleanly transition to new
     * sessions, which means the subscribers should not treat
     * session changes as unrecoverable message gaps.
     */
    private final boolean myIsSessionChangeClean;

    /**
     * The number of milliseconds to wait between callbacks to
     * self-acknowledge transmission of messages that have
     * moved out of our retransmission window.  If this value
     * is non-zero, the publisher will periodically purge the
     * message logs by acknowledging transmitted messages.
     */
    private final long mySelfAckPeriodMs;

    /**
     * When self-acknowledging transmissions, leave a window
     * including the given number of messages.  For example,
     * if this value is 10, then we self-acknowledge receipt
     * of all messages except the last 10 whenever our
     * callback fires.
     */
    private final int mySelfAckWindowNumMsgs;

    /**
     * Put a cap on retransmitted messages to be sent for single
     * retransmission request. Subscriber may request retransmission
     * of more messages in which case publisher will only retransmit
     * the messages as per its capacity and subscribers should
     * re-request the remaining messages.
     */
    private final int myRetransmissionCapacity;

    /**
     * Our SelfAckEvent callback, which we can cancel.
     */
    private SelfAckEvent mySelfAckCallback = null;

    // --- Heartbeats ---

    /**
     * True if we are supposed to send heartbeats on this namespace.
     */
    private final boolean myIsSendHeartbeats;

    /**
     * The heartbeat rate, in milliseconds.
     */
    private final long myHeartRateMs;

    /**
     * Callback that processes the namespace status changes.
     */
    private final SwiftNamespaceStatusCallback myNamespaceStatusCallback;

    /**
     * SwiftStatistics instance to collect SWIFT related stats.
     */
    private final SwiftStatistics mySwiftStatistics;

    /**
     * SwiftPublisherStats instance to count the stats for all the
     * SWIFT publishers.
     */
    private final SwiftPublisherStats mySwiftPublisherStats;

    /**
     * Flag indicating if the most recent DurableData message from this
     * channel was sent over TCP. We include this information in the next
     * outgoing message.
     *
     * <p>Note that if this channel is configured to use multicast transport,
     * we may still send larger messages over TCP. Sometimes, this larger
     * message sent over TCP may reach subscribers after the subsequent smaller
     * messages sent over multicast. Due to this out-of-ordering between TCP
     * and multicast messages sent over the same channel, subscriber may see
     * GAP and request for retransmissions. We include this flag in the
     * message so that subscriber can use this as a hint to avoid unnecessary
     * retransmission request in this case.</p>
     */
    private boolean myIsRecentDurableDataMsgSentOverTcp;

    /* ************************** Constructor *************************** */

    /**
     * Constructor.
     */
    public DurablePublisherChannel(
        String namespace,
        TCPNetworkChannel tcpNetworkChannel,
        MulticastNetworkChannel mcastNetworkChannel,
        EventDispatcher eventDispatcher,
        NamedChannelDatabase.TransportType defaultTransport,
        ClientId clientId,
        SwiftEventQueueCallback queueCallback,
        SwiftNamespaceStatusCallback namespaceStatusCallback,
        ReceivingChannelRegistry receivingChannelRegistry)
    {
        super(namespace, tcpNetworkChannel, mcastNetworkChannel,
              eventDispatcher, defaultTransport, receivingChannelRegistry,
              clientId);

        myClientId = clientId;

        mySwiftEventQueueCallback = queueCallback;
        myNamespaceStatusCallback = namespaceStatusCallback;

        myRegistration = new Registration();
        myMessageLog = PublisherLog.getLog(namespace);

        mySelfAckPeriodMs      = determineSelfAckPeriodMs(namespace);
        mySelfAckWindowNumMsgs = determineSelfAckWindowNumMsgs(namespace);

        myIsStoreMessages        = shouldSupportRetransmission(namespace);
        myIsSessionChangeClean   = shouldSessionChangeBeClean(namespace);
        myIsSendHeartbeats       = shouldSendHeartbeats(namespace);
        myHeartRateMs            = determineHeartRateMs(namespace);
        myRetransmissionCapacity = determineRetransmissionCapacity(namespace);

        mySwiftStatistics = SwiftStatistics.getInstance(myClientId);
        mySwiftPublisherStats =
            mySwiftStatistics.getTotalSwiftPublisherStats();

        // Open our log. If we are recovering, this will open all publisher
        // logs with messages unacknowledged before the crash. Note that
        // we open publisher logs here rather than opening when we publish.
        // This is because we could register() a namespace again if we
        // replay requests.
        myMessageLog.open();
    }

    /* ******************** Publishing Methods ******************* */

    /**
     * {@inheritDoc}
     */
    @Override
    public void register(ResolverClient client)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.finest("Publishing durable namespace: " + getNamespace());
        }

        myRegistration.tryToActivate(client);

        // If we are configured to send heartbeats on this namespace,
        // start the timer callback to send them.  Note that we won't
        // actually send heartbeats while we're not registered.
        if (myIsSendHeartbeats) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.finest("Publishing heartbeats on " + getNamespace());
            }

            receiveHeartbeatCallback();
        }

        // If we are configured to self-acknowledge our own transmissions,
        // then schedule a callback to do so periodically.
        if (mySelfAckPeriodMs > 0) {
            scheduleSelfAckCallback();
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void unregister(ResolverClient client)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.finest("Unpublishing durable namespace: " + getNamespace());
        }

        myRegistration.deactivate(client);

        // Set the flag to its default value so that we do not use
        // the stale value for subsequent messages in case the
        // channel is reused.
        myIsRecentDurableDataMsgSentOverTcp = false;

        // Close all open resources, and cancel our callbacks.
        close();
    }

    /**
     * Close this DurablePublisherChannel.
     *
     * <p>This method closes all the open resources held by this
     * DurablePublisher but unlike {@link #unregister(ResolverClient)},
     * it does not attempt to send any messages (e.g. it does not deactivate
     * the namespace registration).  This version is preferred when we're
     * shutting down.
     */
    public void close()
    {
        // Close our message logs.
        myMessageLog.close();

        // Note that we don't need to do anything to stop our heartbeat
        // callback (if we have one) since SwiftClient and ResolverClient
        // will pull this DurablePublisherChannel out of their state, so the
        // callback will not make it to this object and thus we won't
        // schedule any more.

        // If we have a self-acknowledgement callback scheduled, cancel it.
        if (mySelfAckCallback != null) {
            mySelfAckCallback.cancel();
        }
    }

    /**
     * Sends the given ByteBuffer as a durable message over this channel.
     *
     * <p>Note that the ByteBuffer position should be set to the start of
     * serialized data currently. We should improve this in future.
     *
     * @param buf The buffer containing the data to be sent.
     */
    @Override
    public void sendData(ByteBuffer buf)
    {
        // Do not send data on a durable namespace before the namespace
        // is registered.
        if (!isRegistered()) {

            if (SwiftProperties.isSendInEventQueueThreadEnabled()) {

                //
                // If we are sending messages from the SWIFT EventQueue thread,
                // it's possible that the channel was registered when the
                // send request was enqueued but the registration got lost
                // before this send request is executed. In that case, we
                // just drop the enqueued message. Note that SwiftClient
                // rejects new send requests from the user. We should improve
                // this.
                //
                LOG.info("Dropping queued send request on '" + getNamespace()
                         + "' since this namespace is not UP.");
                return;
            }
            throw new IllegalStateException(
                "Attempt to send on '" + getNamespace() + "'"
                + " before namespace registration is complete; we must"
                + " wait for a NamespaceStatus indicating status UP before"
                + " sending updates.");
        }

        send(buf, false);
    }

    /**
     * Sends the given ByteBuffer as a durable message.
     *
     * @param  buf The buffer containing the data to be sent.
     * @param  isCleanSessionChange  True if this is a clean transition to
     *         a new session that clients should not treat as a sequence gap.
     */
    private void send(ByteBuffer buf, boolean isCleanSessionChange)
    {
        // Assign a message number to this event.
        int sessionKey  = getSessionKey();
        int sequenceNum = nextSequenceNum();
        int messageNum  = MessageNum.create(sessionKey, sequenceNum);

        // Note that these individual fields will be written into buffer
        // in NetworkLayer along with other NetworkLayer headers
        final SwiftMessage.DurableData dataMsg =
            SwiftMessage.DurableData.getInstance(
                buf, buf.remaining(),
                sessionKey, sequenceNum,
                isCleanSessionChange,
                myIsRecentDurableDataMsgSentOverTcp);

        // Store the message, if we're supposed to.
        if (myIsStoreMessages) {
            myMessageLog.store(messageNum, dataMsg);
        }

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.finest("Sending DurableData message " + dataMsg
                       + " on the namespace " + getNamespace());
        }

        // Ok, ship it.
        super.send(dataMsg);

        //
        // Check whether this message was sent over TCP since we may
        // want to include that information in the next message.
        //
        myIsRecentDurableDataMsgSentOverTcp = shouldSendOverTcp(dataMsg);

        mySwiftPublisherStats.incrementDurableDataMsgsSent();
    }

    /**
     * Get the next sequence number to use.
     *
     * <p>Note that if we are not storing each message, then
     * we should not use sequence numbers at all since we cannot
     * recover them.
     */
    private int nextSequenceNum()
    {
        if (!myIsStoreMessages) {
            return SequenceNum.NULL;
        }

        return SequenceNum.next(myMessageLog.getSequenceNum());
    }

    /* ******************** Control Message Handling ******************* */

    /**
     * Handle a control message.
     *
     * @param message The control message to process.
     */
    public void handleControlMessage(SwiftMessage message)
    {
        // If this channel has been stopped, we don't need to process
        // this message further.
        if (!isStarted()) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE, "Ignoring message " + message
                        + " received on namespace " + getNamespace()
                        + " since this channel has been stopped.");
            }

            return;
        }

        if (message instanceof SwiftMessage.TransmissionAck) {
            SwiftMessage.TransmissionAck ack =
                (SwiftMessage.TransmissionAck) message;

            ackTransmission(ack.getLastReceivedMessageNum());
        }
        else if (message instanceof SwiftMessage.RetransmissionRequest) {
            SwiftMessage.RetransmissionRequest request =
                (SwiftMessage.RetransmissionRequest) message;

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Received retransmission request " + request + " on " +
                        getNamespace());
            }

            // If we receive a RetransmissionRequest, we construct a reply
            // and send a single RetransmissionResponse via unicast.
            handleRetransmissionRequest(request, false);
        }
        else {
            // We don't support any other control events, so just drop it.
            LOG.warning("Unsupported control event on " + getNamespace() +
                        "; dropping: " + message);
        }
    }

    /**
     * Handle a request to retransmit messages.
     *
     * @param request The retransmission request.
     * @param retransmitSeparately true if we are to retransmit messages
     *        separately, false if we are to retransmit them as a single
     *        message.
     * @return the number of messages that are retransmitted.
     */
    private int handleRetransmissionRequest(
        SwiftMessage.RetransmissionRequest request,
        boolean retransmitSeparately)
    {
        updateRetransmissionRequestReceivedStats(request);

        // If this message is for a session other than our session, ignore it.
        // Note that if the header has the null session, then the sender
        // didn't know what session the request was for so we assume it is us.
        if ((request.getSessionKey() != SessionKey.NULL) &&
            (request.getSessionKey() != getSessionKey()))
        {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Dropping request for different session" +
                         " (got " + request.getSessionKey() +
                         ", have " + getSessionKey() +
                         ": " + request);
            }
            return 0;
        }

        // Get messages to retransmit. Note that this can include the
        // actual DurableData messages and also RetransmissionFailedResponse
        // messages.
        ArrayList<SwiftMessage> messagesToRetransmit =
            getMessagesToRetransmit(
                request.getStartMsgNum(),
                request.getEndMsgNum()
            );

        int size = messagesToRetransmit.size();
        if (retransmitSeparately) {

            for (int i = 0; i < size; i++) {
                SwiftMessage event = messagesToRetransmit.get(i);

                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.log(Level.FINEST,
                            "Retransmitting " + event + " on " +
                            getNamespace());
                }

                send(event);
            }

            mySwiftPublisherStats.incrementRetransmissionsSent(size);
        }
        else {

            // We retransmit all messages in one RetransmissionResponse.
            SwiftMessage.RetransmissionResponse retransmissionResponse =
                SwiftMessage.RetransmissionResponse.getInstance(
                    messagesToRetransmit,
                    getSessionKey()
                );

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Retransmitting " + retransmissionResponse +
                        " as a response to " + request +
                        " on " + getNamespace());
            }

            // Pass to super class when we add capability to NamedChannels
            // to send response messages directly.
            getTcpNetworkChannel().send(request.getRequestingClient(),
                                        retransmissionResponse);

            mySwiftPublisherStats.incrementRetransmissionRespMsgsSent();
            mySwiftPublisherStats.incrementRetransmissionsSent(size);
        }

        return messagesToRetransmit.size();
    }

    /**
     * Updates the stats for the given RetransmissionRequest received
     * from the subscriber.
     *
     * @param request RetransmissionRequest received from the subscriber.
     */
    private void updateRetransmissionRequestReceivedStats(
        SwiftMessage.RetransmissionRequest request)
    {
        final int startMsgNum = request.getStartMsgNum();
        final int endMsgNum = request.getEndMsgNum();

        mySwiftPublisherStats.incrementRetransmissionRequestMsgsReceived();
        mySwiftPublisherStats.incrementRetransmissionsRequested(
            endMsgNum - startMsgNum + 1);

        //
        // Currently only recovery protocols request retransmission of the
        // most recent message during startup. We use a separate counter for
        // such requests to be able to determine retransmission requests due
        // to actual loss -- for example when triggering sonar alerts.
        //
        if ((MessageNum.sequenceNum(startMsgNum) == SequenceNum.MOST_RECENT)
            && (MessageNum.sequenceNum(endMsgNum) == SequenceNum.MOST_RECENT))
        {
            mySwiftPublisherStats
                .incrementRetransmissionsRequestedForMostRecentMsg();
        }
    }

    /**
     * Replays the requested message sequence from our publisher logs.
     *
     * @param startMsgNum The starting MessageNum in the requested messages.
     * @param endMsgNum   The ending MessageNum in the requested messages.
     */
    public void replayMessages(int startMsgNum, int endMsgNum)
    {
        int startSession = MessageNum.sessionKey(startMsgNum);
        int endSession   = MessageNum.sessionKey(endMsgNum);

        // If this request is for a session other than our session, ignore it.
        // Note that if the message number has null session, then the sender
        // didn't know what session the request was for so we assume it is us.
        if (((startSession != SessionKey.NULL)
            && (startSession != getSessionKey()))
            || ((endSession != SessionKey.NULL)
                && (endSession != getSessionKey())))
        {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Dropping request to replay messages for"
                         + " different session (got " + startSession
                         + ", have " + getSessionKey() + ")");
            }
        }

        // Get messages to retransmit. Note that this can include the
        // actual DurableData messages and also RetransmissionFailedResponse
        // messages.
        ArrayList<SwiftMessage> msgsToReplay =
            getMessagesToRetransmit(startMsgNum, endMsgNum);

        int size = msgsToReplay.size();
        for (int i = 0; i < size; i++) {
            SwiftMessage msg = msgsToReplay.get(i);

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Retransmitting " + msg + " on " + getNamespace());
            }

            send(msg);
        }

        mySwiftPublisherStats.incrementRetransmissionsSent(size);
    }

    /**
     * Returns a list of all messages from [start, end].
     */
    private ArrayList<SwiftMessage> getMessagesToRetransmit(int start, int end)
    {
        ArrayList<SwiftMessage> messages = new ArrayList<>();

        // Make sure that the start and end match our session or are NULL.
        // If not, then this request wasn't meant for us!
        int sessionKey   = getSessionKey();
        int startSession = MessageNum.sessionKey(start);
        int endSession   = MessageNum.sessionKey(end);

        if (((startSession != SessionKey.NULL)
            && (startSession != sessionKey))
            || ((endSession   != SessionKey.NULL)
                && (endSession   != sessionKey)))
        {
            // This should never happen, since we should have a valid header
            // on all RetransmissionRequests with our session key.
            LOG.warning("Invalid session requested: " + start + " => " + end);
            return messages;
        }

        int startSeq = MessageNum.sequenceNum(start);
        int endSeq   = MessageNum.sequenceNum(end);

        // If the starting sequence number is NULL and the end is MOST_RECENT,
        // then the client is asking that we replay the entire log.
        if ((startSeq == SequenceNum.NULL) && (endSeq == SequenceNum.MOST_RECENT)) {
            addEntireMessageLog(messages);
            return messages;
        }

        // If either one is the "last sequence number", replace it with
        // the actual last sequence number we published.
        if (startSeq == SequenceNum.MOST_RECENT) {
            startSeq = myMessageLog.getSequenceNum();
        }
        if (endSeq == SequenceNum.MOST_RECENT) {
            endSeq = myMessageLog.getSequenceNum();
        }

        if (LOG.isLoggable(Level.FINE)) {
            LOG.log(Level.FINE,
                    "Getting events from sequence " + startSeq + " to " +
                    endSeq + ", session " + sessionKey +
                    " on " + getNamespace());
        }

        // If either one is null, or we don't support retransmission,
        // the whole set fails.
        if ((startSeq == SequenceNum.NULL) || (endSeq == SequenceNum.NULL) ||
            !myIsStoreMessages)
        {
            addRetransmissionGap(
                startSeq,
                endSeq,
                messages
            );
            return messages;
        }

        // If we come across a gap, this is set to the non-zero
        // sequence number where the gap begins.  It is cleared
        // once the gap ends.
        int gap = SequenceNum.NULL;

        // Count all the messages which are to be retransmitted to make sure
        // that this number is under the publisher's capacity. It doesn't
        // count retransmission gap events, because it should be very less in
        // number.
        int numMsgsRetransmitted = 0;

        // Now go through each message in the sequence and attempt
        // to retransmit it.
        for (int seqNum = startSeq;
             SequenceNum.LTE(seqNum, endSeq);
             seqNum = SequenceNum.next(seqNum))
        {
            if ((myRetransmissionCapacity > 0) &&
                (numMsgsRetransmitted > myRetransmissionCapacity))
            {
                // Transmit the messages which is under the capacity of
                // publisher.
                break;
            }

            int msgNum = MessageNum.create(sessionKey, seqNum);
            SwiftMessage.DurableData message = myMessageLog.retrieve(msgNum);

            // If we can't find the event, we have a gap.
            if (message == null) {
                if (gap == SequenceNum.NULL) {
                    gap = seqNum;
                }
            }
            else {
                // If we are at the end of a gap, indicate the gap.
                if (gap != SequenceNum.NULL) {
                    int lastSeq  = SequenceNum.previous(seqNum);
                    addRetransmissionGap(
                        gap,
                        lastSeq,
                        messages
                    );
                    gap = SequenceNum.NULL;
                }

                // Since these messages will have headers attached already,
                // we do not do anything more about them.
                ++numMsgsRetransmitted;
                messages.add(getMessageToResend(message));
            }
        }

        // If we get done iterating and we still have a gap, indicate that.
        if (gap != SequenceNum.NULL) {
            addRetransmissionGap(
                gap,
                endSeq,
                messages
            );
        }

        return messages;
    }

    /**
     * Adds events from the entire message log to specified List.
     */
    private void addEntireMessageLog(List<SwiftMessage> list)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.finest("Replaying entire message log for " + getNamespace() +
                       ": lowest msg = " + myMessageLog.getLowestSequenceNum() +
                       ", highest msg = " + myMessageLog.getHighestSequenceNum() +
                       ", total msgs = " + myMessageLog.getNumMessages());
        }

        int numNullMessages  = 0;
        int numMsgsRetransmitted = 0;

        // here also we need to reset the position

        for (SwiftMessage.DurableData msg : myMessageLog.retrieveAll()) {
            if (numMsgsRetransmitted > myRetransmissionCapacity) {
                // Transmit the messages which is under the capacity of
                // publisher.
                break;
            }

            // If for some reason we have a gap in our message logs,
            // we may receive nulls back during iteration.  We should
            // simply ignore them, and only deliver the real messages.
            if (msg == null) {
                ++numNullMessages;
                continue;
            }

            ++numMsgsRetransmitted;
            list.add(getMessageToResend(msg));
        }

        // If we had null messages in the log, warn the user about it.
        if (numNullMessages != 0) {
            LOG.warning("Skipped " + numNullMessages + " null messages" +
                        " while replaying entire message log for" +
                        "namespace '" + getNamespace() + "'" +
                        ": lowest msg = " + myMessageLog.getLowestSequenceNum() +
                        ", highest msg = " + myMessageLog.getHighestSequenceNum() +
                        ", total msgs = " + myMessageLog.getNumMessages() +
                        "; THIS MAY INDICATE CORRUPT PUBLISHER LOGS!");
        }
    }

    /**
     * Returns a DurableData message which can be safely sent to lower
     * layers when we are replaying or retransmitting.
     *
     * <p>This method would return duplicate of the given message in case
     * the message is not safe to retransmit directly.</p>
     *
     * @param message The message which as to be retransmitted.
     */
    private SwiftMessage.DurableData getMessageToResend(
        SwiftMessage.DurableData message)
    {
        final SwiftMessage.DurableData data;

        //
        // If this channel is buffering, we might put the same message
        // multiple times in the NamedChannel's buffer -- for example, when
        // replaying messages. NetworkLayer may change the position of the
        // buffer in a message back and forth. Subsequently when same message
        // is to be resent, its position would be messed up.
        //
        // To avoid this issue, we pass a duplicate copy of the buffer
        // while retransmitting or replaying so that message contents are
        // same but the position, limit and mark values are independent.
        //
        if (isBuffering()) {
            //
            // Get a new DurableData message whose ByteBuffer shares the
            // same contents as the original ByteBuffer but has independent
            // position, limit and mark values.
            //
            data = message.duplicate();
        }
        else {
            data = message;
        }

        //
        // After retrieving the DurableData message that can be
        // retransmitted, set the position to the start of serialized
        // data. We need this because lower NetworkLayers would have
        // changed the position of the original ByteBuffer.
        //
        data.resetToDataStartPosition();

        return data;
    }

    /**
     * Adds a message indicating a gap in the retransmission to
     * the specified List.
     */
    private void addRetransmissionGap(int beginSeqNum,
                                      int endSeqNum,
                                      List<SwiftMessage> list)
    {
        if (LOG.isLoggable(Level.INFO)) {
            LOG.info("Unable to retransmit sequence " + beginSeqNum +
                     " to " + endSeqNum + ", session " + getSessionKey() +
                     ", lowest seqnum in cache " +
                     myMessageLog.getLowestSequenceNum() +
                     " on " + getNamespace() + "; sending GAP.");
        }

        int gapStartMsgNum = MessageNum.create(getSessionKey(), beginSeqNum);
        int gapEndMsgNum   = MessageNum.create(getSessionKey(), endSeqNum);

        SwiftMessage.RetransmissionFailedResponse msg =
            SwiftMessage.RetransmissionFailedResponse.getInstance(
                gapStartMsgNum, gapEndMsgNum);

        list.add(msg);

        mySwiftPublisherStats.incrementRetransmissionFailedMsgsSent();
        mySwiftPublisherStats.incrementRetransmissionsFailed(
            endSeqNum - beginSeqNum + 1);
    }

    /**
     * Handle an acknowledgment of receipt of message.
     */
    private void ackTransmission(int lastReceivedMessageNum)
    {
        mySwiftPublisherStats.incrementTransmissionAcksRcvd();

        int sessionKey = MessageNum.sessionKey(lastReceivedMessageNum);

        if ((sessionKey != SessionKey.NULL) && (sessionKey != getSessionKey())) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Dropping TransmissionAck for different session "
                        + sessionKey + " on " + getNamespace()
                        + " since our session key is "
                        + getSessionKey());
            }
            return;
        }

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.finest("Received transmission acknowledgment up to message" +
                       MessageNum.toString(lastReceivedMessageNum) +
                       " on " + getNamespace());
        }

        //
        // We can safely release the ByteBuffer to pool when we purge
        // the DurableData message.
        // For now we pass the releaseBufferToPool flag as true always
        // and we may want to eliminate the flag in future.
        //
        myMessageLog.acknowledge(lastReceivedMessageNum, true);
    }

    /**
     * Send a Hello message on the namespace.
     *
     * <p>Hello messages are sent in the normal message stream.
     * They consume sequence numbers even though they are control
     * messages. We use these messages to provide a guarantee that
     * at least one message has always been published on a namespace
     * session. This guarantee allows clients to always received
     * a response to a request for the "last published message".
     */
    private void sendHelloMessage(boolean isCleanSessionChange)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.finest("Sending Hello message on " + getNamespace());
        }

        // The Hello messages needs to have header information applied,
        // including a real sequence number, etc.  We just send it
        // like any other DurableData.
        final int hdrSize =
            SwiftMessage.DurableData.getSerializedLengthWithoutBuffer()
            + NetworkLayer.MAX_NETWORK_LAYER_HEADER_LENGTH;

        ByteBuffer buf = SwiftByteBufferPool.shared().getInstance(hdrSize);

        buf.limit(hdrSize);
        buf.position(hdrSize);

        send(buf, isCleanSessionChange);
    }

    /**
     * Self-acknowledge messages that have moved outside our
     * present retransmission window.  This mechanism should
     * normally only be used if we don't care about state on
     * this namespace.
     */
    public void selfAckCallback()
    {
        //
        // Acknowledge transmission of all messages up to the
        // current message number minus our cache size.  We only
        // bother with this if we have stored sequence numbers.
        //
        // Also note that we should not process this callback if this
        // channel is buffering, since that may cause us to purge a message
        // which is still sitting in the NamedChannel's buffer.
        //
        if (myIsStoreMessages && !isBuffering()) {
            int sessionKey = getSessionKey();
            int ackSeqNum  = myMessageLog.getSequenceNum();

            if ((sessionKey != SessionKey.NULL) &&
                (ackSeqNum != SequenceNum.NULL))
            {
                // Leave our retransmission window of message un-acked.
                ackSeqNum = SequenceNum.subtract(ackSeqNum, mySelfAckWindowNumMsgs);
                ackTransmission(MessageNum.create(sessionKey, ackSeqNum));
            }
        }

        // Reschedule our callback.
        scheduleSelfAckCallback();
    }


    /**
     * Schedule a self-acknowledgment callback in the appropriate
     * number of milliseconds.
     */
    private void scheduleSelfAckCallback()
    {
        if (mySelfAckCallback != null) {
            mySelfAckCallback.cancel();
        }

        mySelfAckCallback = SelfAckEvent.getInstance(getNamespace());

        getDispatcher().schedule(mySelfAckCallback,
                                 mySelfAckPeriodMs,
                                 false);
    }

    /**
     * Assert that our publisher logs contain at least the given
     * message number, and acknowledge messages up to this number.
     * If our publisher logs are not up to the given message, then
     * force them forward to that message, send a Hello message to
     * guarantee that we commit at least one message, and self-ack.
     */
    public void assertAndAckMessageNum(int messageNum)
    {
        if (LOG.isLoggable(Level.FINER)) {
            LOG.log(Level.FINER,
                    "Asserting namespace '" + getNamespace() + "' has sent" +
                    " message " + MessageNum.toString(messageNum) + ".");
        }

        int sessionKey  = MessageNum.sessionKey(messageNum);
        int sequenceNum = MessageNum.sequenceNum(messageNum);

        // If the session key is non-null, make sure it matches our
        // session key (assuming we're still registered).  If not,
        // then something is seriously messed up.
        if ((sessionKey != SessionKey.NULL) && isStarted() &&
            (sessionKey != getSessionKey()))
        {
            throw new IllegalStateException(
                "Asserting message num " + MessageNum.toString(messageNum) +
                " for namespace '" + getNamespace() + "'" +
                " but current session key is " + getSessionKey() +
                "; THIS MAY INDICATE CORRUPTION IN THE PUBLISHER LOGS!"
            );
        }

        // If the client didn't specify a valid sequence number, then
        // ignore this request entirely.
        if (!SequenceNum.isValid(sequenceNum)) {
            if (LOG.isLoggable(Level.FINER)) {
                LOG.log(Level.FINER,
                        "Ignoring assertion with invalid sequence num " +
                        sequenceNum + " on '" + getNamespace() + "'.");
            }
            return;
        }

        // Check that our message log contains at least this sequence num.
        int currentSeqNum = myMessageLog.getSequenceNum();
        if ((currentSeqNum == SequenceNum.NULL) ||
            SequenceNum.LT(currentSeqNum, sequenceNum))
        {
            if (LOG.isLoggable(Level.WARNING)) {
                LOG.log(Level.WARNING,
                        "Asserting namespace '" + getNamespace() + "' has sent" +
                        " message " + MessageNum.toString(messageNum) +
                        " but message log only contains sequence num " +
                        currentSeqNum + "; resetting sequence number" +
                        " to " + sequenceNum + "." +
                        "  THIS MAY INDICATE THAT WE LOST DATA FROM OUR" +
                        " PUBLISHER LOGS -- A SERIOUS ERROR FOR ORDER DATA" +
                        " (BUT NOT SO SERIOUS FOR QUOTES)!");
            }

            myMessageLog.forceSetSequenceNum(sequenceNum);
            sendHelloMessage(false);  // definitely not a clean session change

            // Do not acknowledge if this channel is buffering, since
            // that may cause us to purge a message which is still sitting
            // in the NamedChannel's buffer.
            if (!isBuffering()) {
                ackTransmission(messageNum);
            }
        }
    }

    /* ************************** Heartbeats ************************* */

    /**
     * Receive a callback requesting that a heartbeat be sent.
     */
    public void receiveHeartbeatCallback()
    {
        // Send a heartbeat.
        sendHeartbeat();

        // Request another callback to send the next heartbeat after
        // the appropriate amount of time has elapsed.

        // We re-schedule the heartbeat reminder each time since we
        // want to be able to stop it if this namespace is unpublished
        // or we decide to change our heart rate, etc.

        // Note that we currently don't schedule heartbeats with higher
        // priority, we may want to add this support since it is important
        // to send heartbeats even when we're busy so that clients
        // don't think we're down and trigger expensive protocol events.
        //
        getDispatcher().schedule(mySendHeartbeatEvent, myHeartRateMs, false);
    }

    /**
     * Send a heartbeat on this namespace.
     */
    private void sendHeartbeat()
    {
        // Don't send heartbeats until we're registered.  If we lose
        // our registration, we need to stop also.
        if (!isStarted()) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.finest("Not sending heartbeat on " + getNamespace()
                           + "; namespace is not registered.");
            }
            return;
        }

        SwiftMessage.Heartbeat hbMessage =
            new SwiftMessage.Heartbeat(
                myHeartRateMs,
                myMessageLog.getMessageNum(),
                System.currentTimeMillis());

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.finest("Sending heartbeat on " + getNamespace());
        }

        send(hbMessage);
        mySwiftPublisherStats.incrementHeartbeatsSent();
    }

    /* ********************** Registration ************************ */

    /**
     * Returns the registration action that we need to perform.
     */
    public NamespaceRegistrationAction determineRegistrationAction()
    {
        return myRegistration.determineRegistrationAction(getSessionKey());
    }

    /**
     * Updates the registration status with the given
     * NamespaceRegistrationStatus and the SessionKey.
     *
     * @param clientId   The ClientId received from the resolver.
     * @param sessionKey The session key received from the resolver.
     * @param status     The NamespaceRegistrationStatus received from resolver.
     * @return True if this DurablePublisherChannel is successfully
     *         registered, false otherwise.
     */
    public boolean updateRegistration(
        ClientId clientId, int sessionKey, NamespaceRegistrationStatus status)
    {
        return myRegistration.updateRegistrationStatus(clientId,
                                                       sessionKey,
                                                       status);
    }

    /**
     * Disable registration of this durable channel.
     *
     * <p>This method is called if we permanently lose our registration
     * and do not expect it to ever be restored.  This happens if we
     * exhaust all our attempts to register, or the Resolver gives
     * away our registration to another process.
     *
     * @param client The ResolverClient instance with which this
     *               channel was registered.
     */
    public void disableRegistration(ResolverClient client)
    {
        myRegistration.deactivate(client);

        handleRegistrationInactive();
    }

    /**
     * Handle a CheckDurableRegistrationEvent scheduled previously.
     *
     * @param event  The CheckDurableRegistrationEvent to be handled.
     * @param client The ResolverClient using which the namespace has to
     *               be registered.
     */
    public void checkDurableRegistration(
        CheckDurableRegistrationEvent event, ResolverClient client)
    {
        myRegistration.checkDurableRegistration(event, client);
    }

    /**
     * Handles the DurableRequest message received from subscribers
     * on this namespace.
     *
     * @param request The DurableRequest message received.
     */
    public void handleRequestMessage(SwiftMessage.DurableRequest request)
    {
        // If this channel has been stopped, we don't need to process
        // this message further.
        if (!isStarted()) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE, "Ignoring message " + request
                        + " received on namepace " + getNamespace()
                        + " since the channel has been stopped.");
            }

            return;
        }

        mySwiftPublisherStats.incrementDurableRequestMsgsReceived();

        int sessionKey = request.getSessionKey();
        RequestToken token = request.getRequestToken();

        //
        // If this message is for a session other than our session,
        // ignore it. Note that if the session key is null, then the
        // sender did not know what session the request was for so
        // we assume it is us.
        //
        if ((sessionKey != SessionKey.NULL) && (sessionKey != getSessionKey())) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Dropping request received with different session key "
                        + sessionKey + " on " + getNamespace()
                        + ", current session key is "
                        + getSessionKey());
            }
            return;
        }

        mySwiftEventQueueCallback.onReceiveRequest(getNamespace(),
                                                   token,
                                                   sessionKey,
                                                   request.getBuffer(),
                                                   request.getAuthenticatedUser());
    }

    /**
     * Handles the DurableWrite message received from the subscribers
     * on this namespace.
     *
     * @param request The DurableWrite message received.
     */
    public void handleWriteMessage(SwiftMessage.DurableWrite request)
    {
        // If this channel has been stopped, we don't need to process
        // this message further.
        if (!isStarted()) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE, "Ignoring message " + request
                        + " received on namespace " + getNamespace()
                        + " since the channel has been stopped.");
            }

            return;
        }

        mySwiftPublisherStats.incrementDurableWriteMsgsReceived();

        int sessionKey = request.getSessionKey();

        //
        // If this message is for a session other than our session,
        // ignore it. Note that if the session key is null, then the
        // sender did not know what session the request was for so
        // we assume it is us.
        //
        if ((sessionKey != SessionKey.NULL) && (sessionKey != getSessionKey())) {
            if (LOG.isLoggable(Level.WARNING)) {
                LOG.warning("Dropping the request for different session key "
                            + sessionKey + " on " + getNamespace()
                            + " since current session key is "
                            + getSessionKey());
            }
            return;
        }

        mySwiftEventQueueCallback.onReceiveRequest(getNamespace(),
                                                   null,
                                                   sessionKey,
                                                   request.getBuffer(),
                                                   request.getAuthenticatedUser());
    }

    /**
     * Handle the notification that we have successfully registered this
     * durable namespace and received the given session key.
     *
     * @param sessionKey The SessionKey assigned to this publisher channel.
     */
    private void handleRegistrationActive(int sessionKey)
    {
        // If this is a new session, tell our logs.
        if (sessionKey != getSessionKey()) {
            myMessageLog.setSessionKey(sessionKey);
        }

        // The first message on a durable namespace is always a
        // HelloMessage, so that clients can always retrieve at least
        // one message. If this client is using clean session changes,
        // then this message should be treated as a clean change.
        sendHelloMessage(myIsSessionChangeClean);

        // Inform the upper layers that the namespace is up now.
        myStatus = NamespaceStatus.UP;
        deliverNamespaceStatus();
    }

    /**
     * Handle the notification that we have lost registration for
     * this durable namespace.
     */
    private void handleRegistrationInactive()
    {
        myStatus = NamespaceStatus.DOWN;
        deliverNamespaceStatus();
    }

    /**
     * Deliver a NamespaceStatus to the application indicating our status.
     */
    private void deliverNamespaceStatus()
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.finest("Received NamespaceStaus " + myStatus
                       + " on " + getNamespace()
                       + " with latest received message number "
                       + MessageNum.toString(myMessageLog.getMessageNum()));
        }

        if (myStatus == NamespaceStatus.UP) {
            myNamespaceStatusCallback.namespaceUp(
                getNamespace(), myMessageLog.getMessageNum());
        }
        else if (myStatus == NamespaceStatus.DOWN) {
            myNamespaceStatusCallback.namespaceDown(
                getNamespace(), myMessageLog.getMessageNum());
        }
        else {
            LOG.warning("DurablePublisher is not expected to deliver the"
                        + " NamespaceStatus of type " + myStatus);
        }
    }

    /* ******************** Accessors ******************* */

    /**
     * Get the current session key.
     */
    public int getSessionKey()
    {
        return myMessageLog.getSessionKey();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public boolean isDurable()
    {
        return true;
    }

    /**
     * Returns true if this namespace has been successfully registered,
     * false if it is not yet registered.
     */
    public boolean isRegistered()
    {
        return myRegistration.isRegistered();
    }

    /**
     * Returns the client request key of this publisher.
     */
    public long getClientRequestKey()
    {
        return myMessageLog.getClientRequestKey();
    }

    /**
     * Get the current status of this publisher (either UP or DOWN).
     */
    public NamespaceStatus getStatus()
    {
        return myStatus;
    }

    /* *********************** Configuration ********************* */

    /**
     * True if this namespace should support message retransmission.
     */
    private boolean shouldSupportRetransmission(String namespace)
    {
        return SwiftConfig.getConfig(namespace).isRetransmitMessages();
    }

    /**
     * True if this namespace should support "clean" transitions from
     * one session to another.  When this is true, changing to a new
     * session does not trigger an unrecoverable gap in clients.  This
     * setting is normally used in conjunction with non-persistent
     * durable publishers.
     */
    private boolean shouldSessionChangeBeClean(String namespace)
    {
        return SwiftConfig.getConfig(namespace).isMakeCleanSessionChanges();
    }

    /**
     * Determine the desired heartbeat type for the given namespace.
     */
    private boolean shouldSendHeartbeats(String namespace)
    {
        return SwiftConfig.getConfig(namespace).isSendHeartbeats();
    }

    /**
     * Determine the retransmission capacity for the given namespace.
     */
    private int determineRetransmissionCapacity(String namespace)
    {
        return SwiftConfig.getConfig(namespace).getRetransmissionCapacity();
    }

    /**
     * Determine the desired heartbeat rate for the given namespace,
     * if it is using in-channel heartbeats.
     */
    private long determineHeartRateMs(String namespace)
    {
        return SwiftConfig.getConfig(namespace).getHeartRateMs();
    }

    /**
     * Determine the period, in milliseconds, between self-acknowledgments
     * of our transmissions.  If this value is non-positive, then no
     * self-acknowledgment is done.
     */
    private long determineSelfAckPeriodMs(String namespace)
    {
        return SwiftConfig.getConfig(namespace).getSelfAckPeriodMs();
    }

    /**
     * Get the number of milliseconds to wait before considering a
     * registration request to have timed out.
     */
    private long registrationTimeoutMs(String namespace)
    {
        return SwiftConfig.getConfig(namespace).getRegistrationTimeoutMs();
    }

    /**
     * Get the number of attempts to register the given namespace that
     * should be made before considering the registration to have failed.
     */
    private int maxRegistrationAttempts(String namespace)
    {
        return SwiftConfig.getConfig(namespace).getMaxRegistrationAttempts();
    }

    /**
     * True if we should force a new session when registering.
     */
    private boolean isForceNewSession(String namespace)
    {
        // We force a new session if we are configured to explicitly,
        // or if we are set not to use persistent publisher logs.
        SwiftConfig config = SwiftConfig.getConfig(namespace);

        return config.isForceNewSession() || !config.isPersistMessages();
    }

    /**
     * Get the number of messages to retain un-acked in our retransmission
     * logs when using self-acknowledgment of transmissions.
     */
    private int determineSelfAckWindowNumMsgs(String namespace)
    {
        return SwiftConfig.getConfig(namespace).getSelfAckWindowNumMsgs();
    }

    /* ************************* Inner classes ********************** */

    /**
     * Contains the state information associated with the registration
     * of the namespace of this DurablePublisherChannel.
     */
    private final class Registration
    {
        /**
         * True if we have (ever) successfully registered with the Resolver.
         */
        private boolean myIsRegistered;

        /**
         * Flag to indicate if we should force a new session on to
         * this namespace.
         */
        private final boolean myIsForceNewSession;

        /**
         * The maximum number of times we can try to register with the resolver
         * in case the registration is not successful.
         */
        private final int myMaxAttempts;

        /**
         * The number of attempts to register made so far.
         */
        private int myNumAttempts = 0;

        /**
         * The timeout in milliseconds between registration attempts.
         */
        private final long myTimeoutMs;

        /**
         * A reference to the last scheduled CheckDurableRegistrationEvent.
         */
        private CheckDurableRegistrationEvent myLastTimeoutEvent = null;

        /**
         * Constructor.
         */
        public Registration()
        {
            myIsForceNewSession = isForceNewSession(getNamespace());
            myMaxAttempts       = maxRegistrationAttempts(getNamespace());
            myTimeoutMs         = registrationTimeoutMs(getNamespace());

            // Need to set this once we've registered.
            myIsRegistered = false;
        }

        /**
         * Returns true if this namespace is registered, false otherwise.
         */
        private boolean isRegistered()
        {
            return myIsRegistered;
        }

        /**
         * Returns the registration action that we need to perform.
         */
        private NamespaceRegistrationAction determineRegistrationAction(
            int sessionKey)
        {
            if (sessionKey != SessionKey.NULL) {
                return NamespaceRegistrationAction.UPDATE;
            }
            else if (myIsForceNewSession) {
                return NamespaceRegistrationAction.FORCE;
            }
            else {
                return NamespaceRegistrationAction.IF_OPEN;
            }
        }

        /**
         * Updates the registration information with the given
         * NamespaceRegistrationStatus and the SessionKey if the given
         * process id matches that of ours.
         *
         * @param clientId   The ClientId received from the resolver.
         * @param sessionKey The session key received from the resolver.
         * @param status     The NamespaceRegistrationStatus received from
         *                   resolver.
         * @return True if this DurablePublisherChannel is registered,
         *         false otherwise.
         */
        private boolean updateRegistrationStatus(
            ClientId clientId, int sessionKey, NamespaceRegistrationStatus status)
        {
            // If we have not successfully registered yet, then we're
            // waiting for an ACTIVE registration for our process.
            if (!myIsRegistered) {

                // We consider ourselves registered if the namespace is
                // registered to this process and is ACTIVE.
                myIsRegistered =
                    clientId.equals(myClientId)
                    && (status == NamespaceRegistrationStatus.ACTIVE);

                // However, if we have a non-null session key and the
                // received session key is different from what we have,
                // then in fact we don't have an active registration either.
                // Note that this is a very unusual case, and probably
                // represents some kind of error.
                if (myIsRegistered
                    && (getSessionKey() != SessionKey.NULL)
                    && (getSessionKey() != sessionKey))
                {
                    myIsRegistered = false;
                    LOG.warning("Registration for " + getNamespace()
                                + " wants session " + getSessionKey()
                                + ", but Resolver has registered session "
                                + sessionKey);
                }

                // Also, if the resolver assigns a NULL session key, something
                // is wrong and we should not consider ourselves registered.
                if (myIsRegistered && (sessionKey == SessionKey.NULL)) {
                    myIsRegistered = false;
                    LOG.warning("Received NULL session key when registering "
                                + "for " + getNamespace()
                                + "; programmer error?");
                }

                // If our registration was successful, notify the
                // SwiftReceiveCallback.
                if (myIsRegistered) {
                    handleRegistrationActive(sessionKey);
                    return true;
                }
                else {
                    // Otherwise, we want to retry our request.  However, we
                    // don't want to keep retrying immediately, so we simply
                    // schedule a callback to retry.  Note that the callback
                    // method will eventually give up if we exhaust our maximum
                    // number of retries.
                    scheduleCallback();
                }
            }

            return myIsRegistered;
        }

        /**
         * Handle a CheckDurableRegistrationEvent scheduled previously.
         *
         * @param event  The CheckDurableRegistrationEvent received.
         * @param client The ResolverClient using which this durable
         *               namespace is registered with the resolver.
         */
        private void checkDurableRegistration(
            CheckDurableRegistrationEvent event, ResolverClient client)
        {
            if (event == myLastTimeoutEvent) {
                myLastTimeoutEvent = null;
            }

            // If we still don't have an active registration, try
            // our request again.
            if (!myIsRegistered) {

                if (LOG.isLoggable(Level.INFO)) {
                    LOG.log(Level.INFO,
                            "Registration request for " + getNamespace()
                            + " timed out; retrying registration"
                            + " (timeout = " + myTimeoutMs + "ms"
                            + ", attempt = " + myNumAttempts
                            + ", max = " + myMaxAttempts + ")");
                }

                retryRegistration(client);
            }
        }

        /**
         * Trying to register this namespace.
         */
        private void tryToActivate(ResolverClient client)
        {
            // We shouldn't ever try to re-activate if we already established
            // our registration.  Note that we might "retry" if we failed in
            // our initial attempts to register though.
            if (myIsRegistered && !client.isReplayingRequests()) {
                LOG.warning("Attempt to activate " + getNamespace()
                            + " even though it was already registered.");
                return;
            }

            // Reset our counters -- we're retrying our registration
            // from the scratch.
            myNumAttempts = 0;
            cancelCallback();

            retryRegistration(client);
        }

        /**
         * If this registration has not been successfully activated, then
         * retry our registration attempt.  Otherwise, do nothing.
         *
         * @param client The ResolverClient which is used to register with the
         *               resolver.
         */
        private void retryRegistration(ResolverClient client)
        {
            // If we have exhausted our allowed number of attempts to
            // register, then registration has failed and we should let
            // the application know.
            if (myNumAttempts++ >= myMaxAttempts) {

                disableRegistration(client);
            }
            else {
                client.publish(DurablePublisherChannel.this);

                scheduleCallback();
            }
        }

        /**
         * Deactivate the registration for this namespace.
         */
        private void deactivate(ResolverClient client)
        {
            cancelCallback();
            myIsRegistered = false;

            // Note that we need to tell the ResolverClient to unpublish
            // this namespace before notifying the SwiftReceiveCallback,
            // in case the application wants to re-register.
            client.unpublish(DurablePublisherChannel.this);
        }

        /**
         * Schedule a callback to check our registration and resend our
         * request if necessary.
         */
        private void scheduleCallback()
        {
            // If we have an existing callback, be sure to cancel it first.
            cancelCallback();

            myLastTimeoutEvent =
                new CheckDurableRegistrationEvent(getNamespace());
            getDispatcher().schedule(myLastTimeoutEvent, myTimeoutMs, false);
        }

        /**
         * Clear any existing callback to check our registration, if we
         * have one.
         */
        private void cancelCallback()
        {
            if (myLastTimeoutEvent != null) {
                myLastTimeoutEvent.cancel();
                myLastTimeoutEvent = null;
            }
        }
    }
}
