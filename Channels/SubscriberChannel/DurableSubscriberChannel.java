

package johnwick771981.smart.swift;

import johnwick771981.common.util.LogFactory;

import johnwick771981.smart.swift.NamedChannelDatabase.TransportType;
import johnwick771981.smart.swift.event.CheckRetransmissionEvent;
import johnwick771981.smart.swift.heartbeats.CheckHeartbeatEvent;
import johnwick771981.smart.swift.heartbeats.HeartbeatListener;
import johnwick771981.smart.swift.heartbeats.HeartbeatMonitor;
import johnwick771981.smart.swift.heartbeats.HeartbeatMonitorType;
import johnwick771981.smart.swift.stats.SwiftStatistics;
import johnwick771981.smart.swift.stats.SwiftSubscriberStats;

import java.nio.ByteBuffer;

import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * This class implements the features of a "durable" namespace subscriber
 * for a given namespace.
 *
 * For subscribers, durable namespace features include:
 * <ul>
 * <li>Message session and sequence number ordering.
 * <li>Message retransmission requests, if required.
 * <li>Heartbeat monitoring service.
 * </ul>
 *
 * <h2>Initialization</h2>
 *
 * The subscriber is initialized in one of two ways: normally it is
 * initialized based on the first UPDATE message it receives.  This
 * message indicates the session in use and the first sequence number in
 * the message sequence.  Alternatively, an initial message number may
 * be specified explicitly in the namespace configuration.  In this case,
 * the transport considers itself to have received the given message
 * number, and proceeds from that message forward.
 *
 * <h2>Session Management</h2>
 *
 * Messages with a stale session key are dropped.  If the subscriber is
 * configured to allow session changes, receipt of a non-control message
 * with a higher session key will cause the session to change.  When this
 * occurs, we deliver a GAP_UNRECOVERABLE status followed immediately by
 * an UP status and then new message.  Control messages for other sessions
 * are ignored, even for higher sessions.
 *
 * <h2>Namespace UP/DOWN Status</h2>
 *
 * Clients subscribing to durable namespaces receive NamespaceStatusEvents
 * indicating the status of the namespace.  When the namespace is initialized,
 * we deliver an UP status to the client.  If heartbeat service is requested,
 * then the namespace will go DOWN when heartbeats are not received within
 * the expected period.  Once a heartbeat is received again, the namespace
 * comes back UP.  Note that non-heartbeat messages (other than the first
 * message) do not affect the UP/DOWN state.
 *
 * <h2>Message Sequencing</h2>
 *
 * When the subscriber detects a gap in the message sequence, it delivers
 * a GAP_DETECTED status.  Messages following a GAP_DETECTED sequence may
 * not necessarily be delivered in real-time.  Once the subscriber has
 * caught up to real-time, a GAP_RECOVERED status is delivered.
 *
 * If the subscriber is unable to recover a missing message, a
 * GAP_UNRECOVERABLE status is delivered. It is possible to receive
 * multiple GAP_UNRECOVERABLE statuses before a GAP_RECOVERED status.
 */
public class DurableSubscriberChannel extends SubscriberChannel
{
    /* ************************ Constants *********************** */

    /** The logger. */
    private static final Logger LOG = LogFactory.getLogger(
        DurableSubscriberChannel.class
    );

    /**
     * Flag indicating whether the loss simulation is enabled.
     */
    private static final boolean LOSS_SIMULATION_ENABLED =
        SwiftProperties.isLossSimulationEnabled();

    /* *********************** Helper Classes ********************** */

    /**
     * A placeholder indicating a dummy message in the sequence.
     */
    public static final ByteBuffer HELLO = ByteBuffer.allocate(0);

    /**
     * A HeartbeatListener adapter that simply delivers
     * NamespaceStatusEvents when heartbeats start and stop.
     */
    private class HeartbeatListenerAdapter implements HeartbeatListener
    {
        /**
         * Deliver an DOWN NamespaceStatusEvent when heartbeats stop.
         */
        @Override
        public void heartbeatsStopped()
        {
            deliverNamespaceDown();
        }

        /**
         * Deliver an UP NamespaceStatusEvent when heartbeats start.
         */
        @Override
        public void heartbeatsStarted()
        {
            deliverNamespaceUp();
        }
    }

    /**
     * A helper class used when simulating loss to determine if a message
     * is to be dropped or delivered.
     */
    private static class LossSimulator
    {
        /**
         * The size of the message window used for loss simulation.
         * We drop {@code LOSS_SIZE_PER_MSG_WINDOW} messages in every
         * message window of this size.
         */
        private static final int MSG_WINDOW_SIZE =
            SwiftProperties.getLossSimulationMsgWindowSize();

        /**
         * The number of messages to be dropped in every message window.
         */
        private static final int LOSS_SIZE_PER_MSG_WINDOW =
            SwiftProperties.getLossSizePerMsgWindow();

        /**
         * The sequence number of the message most recently dropped.
         *
         * <p>This is used to ensure that if a message has already been
         * dropped once, we do not drop it again. This also helps to
         * avoid dropping the first few messages on a namespace.</p>
         */
        private int myLastDroppedSeqNum = 10;

        /**
         * Constructor.
         */
        LossSimulator()
        {
            assert LOSS_SIZE_PER_MSG_WINDOW <= MSG_WINDOW_SIZE;
            assert MSG_WINDOW_SIZE < SequenceNum.MAX_VALUE;
        }

        /**
         * Returns true if we should drop the message having
         * the given sequence number.
         *
         * @param seqNum The sequence number of the message.
         * @return true if the message should be dropped,
         *         false otherwise.
         */
        boolean shouldDropMessage(int seqNum)
        {
            // Drop this message if it falls in the window to be dropped
            // and if it has not been dropped earlier.
            if (seqNum % MSG_WINDOW_SIZE < LOSS_SIZE_PER_MSG_WINDOW
                && SequenceNum.GT(seqNum, myLastDroppedSeqNum))
            {
                myLastDroppedSeqNum = seqNum;
                return true;
            }

            return false;
        }
    }

    /* ************************** Members ************************* */

    /**
     * The ClientId of the SwiftClient using this Channel.
     */
    private final ClientId myClientId;

    /**
     * Callback that processes messages received over this channel.
     */
    private final SwiftEventQueueCallback mySwiftEventQueueCallback;

    /**
     * True if we allow session changes.
     */
    private final boolean myIsAllowSessionChange;

    /**
     * True if we require sequence numbers on messages.
     */
    private final boolean myIsRequireSequenceNum;

    /**
     * True if we should report when gaps in the sequence are
     * encountered and recovered.
     */
    private final boolean myIsReportRecoveredGaps;

    /**
     * The message number to initialize to when we receive our first
     * message, or MessageNum.NULL if we should initialize to whatever
     * we first received.
     */
    private final int myInitToMessageNum;

    // --- Session/Sequence Numbering ---

    /**
     * True if we have been initialized (session and sequence are valid).
     */
    private boolean myIsInitialized;

    /**
     * The current session key.
     */
    private int mySessionKey = SessionKey.NULL;

    // --- Gap Reconstruction ---

    /**
     * The MessageSequence class ensures an in-order stream of
     * messages to the application.  It handles re-ordering
     * messages and requesting retransmissions (via our adapters).
     */
    private MessageSequence myMessageSequence;

    // --- Heartbeats ---

    /**
     * The type of heartbeat monitoring in use by this subscriber.
     * Currently, we only support in-channel heartbeats here.
     */
    private final HeartbeatMonitorType myHeartbeatMonitorType;

    /**
     * The HeartbeatMonitor for our subscribed namespace.
     */
    private HeartbeatMonitor myNamespaceMonitor;

    /**
     * Our HeartbeatListener instance that we've registered with the
     * HeartMonitor, if we are listening to heartbeats.
     */
    private final HeartbeatListener myHeartbeatListener;

    /**
     * Callback that processes the namespace status changes.
     */
    private final SwiftNamespaceStatusCallback myNamespaceStatusCallback;

    /**
     * SwiftStatistics instance to collect Swift related stats.
     */
    private final SwiftStatistics mySwiftStatistics;

    /**
     * SwiftSubscriberStats instance for collecting all the swift
     * subscriber stats.
     */
    private final SwiftSubscriberStats mySwiftSubscriberStats;

    /**
     * LossSimulator instance used to simulate loss.
     */
    private LossSimulator myLossSimulator;

    /**
     * Constructor.
     */
    public DurableSubscriberChannel(
        String namespace,
        TransportType transportType,
        TCPNetworkChannel tcpNetworkChannel,
        MulticastNetworkChannel mcastNetworkChannel,
        EventDispatcher eventDispatcher,
        SwiftReceiveCallback receiveCb,
        SwiftEventQueueCallback queueCallback,
        SwiftNamespaceStatusCallback namespaceStatusCallback,
        ClientId clientId,
        ReceivingChannelRegistry receivingChannelRegistry)
    {
        super(namespace, transportType, tcpNetworkChannel, mcastNetworkChannel,
              eventDispatcher, receiveCb, receivingChannelRegistry, clientId);

        mySwiftEventQueueCallback = queueCallback;
        myNamespaceStatusCallback = namespaceStatusCallback;
        myClientId       = clientId;
        myIsInitialized  = false;

        myInitToMessageNum         = initToMessageNum(namespace);
        myIsAllowSessionChange     = shouldAllowSessionChange(namespace);
        myIsRequireSequenceNum     = shouldRequireSequenceNum(namespace);
        myIsReportRecoveredGaps    = shouldReportRecoveredGaps(namespace);
        myHeartbeatMonitorType     = heartbeatMonitorType(namespace);

        mySwiftStatistics = SwiftStatistics.getInstance(myClientId);
        mySwiftSubscriberStats =
            mySwiftStatistics.getTotalSwiftSubscriberStats();

        // If we're supposed monitor heartbeats, we'll need a listener.
        if (myHeartbeatMonitorType == HeartbeatMonitorType.NONE) {
            myHeartbeatListener = null;
        }
        else {
            myHeartbeatListener = new HeartbeatListenerAdapter();

            // If we're supposed to monitor heartbeats on this namespace
            // itself, then we should start the monitor immediately.
            if (myHeartbeatMonitorType == HeartbeatMonitorType.NAMESPACE) {
                startListeningToHeartbeats();
            }
        }

        if (LOSS_SIMULATION_ENABLED) {
            myLossSimulator = new LossSimulator();
        }
    }

    /* ************************* Public Accessors ********************** */

    /**
     * Get the current session key for this namespace.
     *
     * <p>Note that if the subscriber has not yet been initialized
     * with a session, this method returns SessionKey.NULL.
     */
    public int getSessionKey()
    {
        return mySessionKey;
    }

    /* ************************* Public Methods ********************** */

    /**
     * Stops this channel.
     */
    @Override
    public void stop()
    {
        close();
        super.stop();
    }

    /**
     * Receive an message coming from lower layers.
     */
    public void receive(SwiftMessage message)
    {
        // If this channel has been stopped, we don't need to process
        // this message further.
        if (!isStarted()) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE, "Ignoring message " + message
                        + " received on namespace " + getNamespace()
                        + " since the channel has been stopped.");
            }

            return;
        }

        if (message instanceof SwiftMessage.DurableData) {
            SwiftMessage.DurableData data =
                (SwiftMessage.DurableData) message;

            handleDataMessage(data);
            data.releaseInstanceToPool();

            mySwiftSubscriberStats.incrementDurableDataMsgsReceived();
        }
        else if (message instanceof SwiftMessage.DurableResponse) {
            handleResponseMessage((SwiftMessage.DurableResponse) message);
        }
        else if (message instanceof SwiftMessage.Heartbeat) {
            handleHeartbeat((SwiftMessage.Heartbeat) message);
        }
        else if (message instanceof SwiftMessage.RetransmissionFailedResponse) {
            SwiftMessage.RetransmissionFailedResponse response =
                (SwiftMessage.RetransmissionFailedResponse) message;

            retransmissionFailed(response);
        }
        else if (message instanceof SwiftMessage.RetransmissionResponse) {
            handleRetransmission((SwiftMessage.RetransmissionResponse) message);
        }
        else {
            if (LOG.isLoggable(Level.INFO)) {
                LOG.log(Level.INFO, "Ignoring control event: " + message);
            }
        }
    }

    /**
     * Receive a CheckRetransmissionEvent callback.
     */
    public void receiveCheckRetransmissionEvent(CheckRetransmissionEvent event)
    {
        // This was actually scheduled by our MessageSequence.
        if (myMessageSequence != null) {
            myMessageSequence.checkRetransmission(event);
        }
    }

    /**
     * Receive a CheckHeartbeatEvent callback.
     */
    public void receiveCheckHeartbeatEvent(CheckHeartbeatEvent event)
    {
        // This was actually scheduled by our message sequence.
        if (myNamespaceMonitor != null) {
            myNamespaceMonitor.checkHeartbeats(event);
        }
    }

    /* ******************** Subscribing Methods ******************* */

    /**
     * Close this DurableSubscriber instance.
     *
     * <p>This method cleans up our buffers and unsubscribes
     * from heartbeat monitoring, etc.
     */
    public void close()
    {
        // If we are buffering awaiting retransmission, should we deliver
        // the messages that we have to the client?  For now, no.
        if (myMessageSequence != null) {
            myMessageSequence.close(false);
        }

        if (myNamespaceMonitor != null) {
            myNamespaceMonitor.stopMonitoring();
        }
    }

    /* ************************* Initialization *************************** */

    /**
     * Initialize this subscriber based on the given session key and
     * sequence number.
     */
    private boolean initialize(int sessionKey, int sequenceNum)
    {
        // If the user specified a particular message number to init to,
        // then we should always initialize to that message number.
        // However, we only want to do this the first time we initialize;
        // if we're re-initializing because the session has changed, we
        // should always transition to the first message on the new session.
        // Note that most subscribers that use the subscribe-from feature
        // won't get here at all because they disable session changes.
        if (myInitToMessageNum != MessageNum.NULL) {
            if (!myIsInitialized) {
                // Not yet initialized, so start at specified message.
                sessionKey  = MessageNum.sessionKey(myInitToMessageNum);
                sequenceNum = MessageNum.sequenceNum(myInitToMessageNum);
            }
            else {
                // Already initialized, so start at first message on the
                // session (note: sessionKey already set).
                sequenceNum = 1;
            }
        }

        // Initializing to the given session and sequence will set
        // the myIsInitialized flag, so we save it since we want to
        // look at it to determine what status we deliver later.
        boolean wasInitializedAlready = myIsInitialized;

        // We can't initialize based on a null session key.
        if (sessionKey == SessionKey.NULL) {
            String msg = "Cannot init '" + getNamespace()
            + "' with null session key.";
            throw new IllegalArgumentException(msg);
        }

        // It may be ok to initialize with a null sequence number,
        // since it's possible that the publisher isn't sequencing
        // messages (in which case, we don't either).  But if we aren't
        // supposed to allow that, we shouldn't.
        if (myIsRequireSequenceNum && sequenceNum == SequenceNum.NULL) {
            String msg = "Cannot init '" + getNamespace()
            + "' with null sequence number.";
            throw new IllegalArgumentException(msg);
        }

        LOG.info("Initializing " + getNamespace() + ": " +
                 "session = "      + sessionKey + ", " +
                 "sequence num = " + sequenceNum);

        // Ok, initialize the session and sequence.
        myIsInitialized   = true;
        mySessionKey      = sessionKey;
        MessageSequenceAdapter adapter = new MessageSequenceAdapter();
        myMessageSequence = new MessageSequence(getNamespace(),
                                                adapter,
                                                adapter,
                                                sequenceNum,
                                                myClientId);

        // If we are configured to deliver GAP_DETECTED/GAP_RECOVERED
        // notifications and we were previously initialized, then we need
        // to deliver a GAP_RECOVERED notification (with our new session key
        // and sequence number).  Note that we need to do this even if we
        // are making a clean session change, since we may have been
        // in the middle of recovering a GAP when the session changed.
        if (myIsReportRecoveredGaps && wasInitializedAlready) {
            myNamespaceStatusCallback.gapRecovered(
                getNamespace(),
                MessageNum.create(mySessionKey,
                                  myMessageSequence.nextExpectedSeqNum()));
        }

        // Let the client know that this namespace has come up.
        deliverNamespaceUp();
        return true;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void disableSubscription()
    {
        super.disableSubscription();

        // Mark ourselves uninitialized, so that we re-initialize
        // when the subscription is enabled again.
        myIsInitialized = false;
    }

    /* ******************** Message Callbacks ******************* */

    /**
     * Receive an update.
     */
    private void handleDataMessage(SwiftMessage.DurableData data)
    {
        int sessionKey = data.getSessionKey();
        int sequenceNum = data.getSequenceNum();

        boolean isSessionChangeClean = data.isSessionChangeClean();

        // If we haven't been initialized yet, then we should initialize
        // based on this message's headers.
        if (!myIsInitialized) {
            if (!initialize(sessionKey, sequenceNum)) {

                if (LOG.isLoggable(Level.FINEST)) {
                    LOG.finest("Dropping sequence-less control message" +
                               " prior to initialization: " + data);
                }
                return;
            }
        }

        // Make sure that the message is for the proper session.
        if (sessionKey == SessionKey.NULL) {

            if (LOG.isLoggable(Level.WARNING)) {
                LOG.warning("Dropping message with NULL session" +
                            " (current = " + getSessionKey() +
                            ": " + data);
            }
            return;
        }
        else if (SessionKey.LT(sessionKey, getSessionKey())) {

            mySwiftSubscriberStats.incrementMsgsReceivedWithStaleSession();

            // If this message is from an earlier session, drop it.
            if (LOG.isLoggable(Level.FINER)) {
                LOG.finer("Dropping message with stale session" +
                          " (current = " + getSessionKey() +
                          ", msg = " + sessionKey +
                          ": " + data);
            }
            return;
        }
        else if (SessionKey.GT(sessionKey, getSessionKey())) {
            // If the message is for a later session, we should either
            // change sessions or drop the message (depends on configuration).
            if (myIsAllowSessionChange) {
                dropSession(isSessionChangeClean);
                if (!initialize(sessionKey, sequenceNum)) {
                    if (LOG.isLoggable(Level.FINEST)) {
                        LOG.finest("Dropping sequence-less control message" +
                                   " prior to initialization: " + data);
                    }
                    return;
                }
            }
            else {
                if (LOG.isLoggable(Level.FINER)) {
                    LOG.log(Level.FINER,
                            "Dropping message from new session" +
                            " (current = " + getSessionKey() +
                            ", msg = " + sessionKey +
                            "): " + data);
                }
                return;
            }
        }

        if (data.getBuffer().remaining() == 0) {

            // If there are no more bytes in the Buffer received, then
            // this message was meant to be a Hello message
            helloMessage(data);
            return;  // we're done after the hello event handler runs
        }

        // Check if we want to introduce loss here and drop this message
        // if required.
        if (LOSS_SIMULATION_ENABLED
            && myLossSimulator.shouldDropMessage(sequenceNum))
        {
            return;
        }

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.finest("Received message {" + sessionKey + ","
                       + sequenceNum + "} on " + getNamespace());
        }

        //
        // At this point, we know the message is for our session, so
        // deliver it to the application via the MessageSequence (which
        // will drop it or generate a retransmission request if necessary.)
        //
        // We also need to tell the MessageSequence whether it should suppress
        // the first retransmission request in case of a gap detection.
        // By default, we don't want to suppress any retransmission requests.
        //
        if (!isDefaultTransportTCP()) {
            //
            // If this channel is using multicast as the default transport
            // type but the previous message was sent over TCP (likely
            // because it was a large size message), it's possible that we
            // may detect a gap due to out-of-ordering. In this case, the
            // TCP message may not be lost, it just arrives out-of-order.
            // So, we delay the first retransmission request and wait for
            // this gap to be filled by the message coming in over TCP.
            // See Prop#46861 for details.
            //
            boolean suppressFirstRetransReq = data.isPrevMsgSentOverTCP();

            myMessageSequence.deliver(sequenceNum, data.getBuffer(),
                                      suppressFirstRetransReq);
            return;
        }

        myMessageSequence.deliver(sequenceNum, data.getBuffer());
    }

    /**
     * Handles a response message coming over this durable channel.
     */
    private void handleResponseMessage(SwiftMessage.DurableResponse response)
    {
        mySwiftSubscriberStats.incrementDurableResponseMsgsReceived();

        int sessionKey = response.getSessionKey();

        //
        // If we have a valid session key that doesn't match the
        // session key for this response, then drop the response.
        //
        if (getSessionKey() != SessionKey.NULL && sessionKey != getSessionKey()) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Dropping DurableResponse for different session "
                        + sessionKey + " on " + getNamespace()
                        + " since our session key is "
                        + getSessionKey());
            }
            return;
        }

        mySwiftEventQueueCallback.onReceiveResponse(
            response.getRequestToken(), sessionKey, response.getBuffer());
    }

    /**
     * Drop the current session.
     *
     * <p>When we switch to a new session, we indicate an unrecoverable
     * message gap to the application and drop any buffered messages.
     */
    private void dropSession(boolean isSessionChangeClean)
    {
        if (LOG.isLoggable(Level.FINER)) {
            LOG.finer("Dropping session " + getSessionKey() +
                      " on " + getNamespace() + ", isSessionChangeClean="
                      + isSessionChangeClean);
        }

        myMessageSequence.close(false);  // false = drop pending messages

        if (!isSessionChangeClean) {

            // TODO: Check if we need to callback with old session key here.
            myNamespaceStatusCallback.unrecoverableGap(
                getNamespace(),
                MessageNum.NULL,
                MessageNum.create(mySessionKey,
                                  myMessageSequence.nextExpectedSeqNum())
            );
        }
    }

    /* ***************************** Controls **************************** */

    /**
     * Handle delivery of a RetransmissionResponse message.
     */
    private void handleRetransmission(
        SwiftMessage.RetransmissionResponse response)
    {
        if (LOG.isLoggable(Level.FINER)) {
            LOG.log(Level.FINER,
                    "Handling retransmission event " + response);
        }

        mySwiftSubscriberStats.incrementRetransmissionMsgsReceived();

        //
        // If this message is for a session other than our session, we
        // ignore it. Note that we always process the response in case
        // we haven't yet initialized our session key.
        //
        if (getSessionKey() != SessionKey.NULL &&
            response.getSessionKey() != getSessionKey())
        {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Dropping response for different session" +
                         " (got " + response.getSessionKey() +
                         ", have " + getSessionKey() +
                         ": " + response);
            }
        }

        final List<SwiftMessage> messages = response.getMessages();
        for (int i = 0; i < messages.size(); i++) {

            SwiftMessage message = messages.get(i);

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Handling retransmitted event " + message);
            }

            if (message instanceof SwiftMessage.DurableData) {

                SwiftMessage.DurableData data =
                    (SwiftMessage.DurableData) message;

                handleDataMessage(data);
                data.releaseInstanceToPool();

                mySwiftSubscriberStats.incrementRetransmissionsReceived(1);
            }
            else if (message instanceof SwiftMessage.RetransmissionFailedResponse)
            {
                retransmissionFailed(
                    (SwiftMessage.RetransmissionFailedResponse) message);
            }
            else {
                LOG.warning("Unexpected message in the retransmission bundle");
            }
        }
    }

    /**
     * Handle delivery of a HeartbeatMessage.
     */
    private void handleHeartbeat(SwiftMessage.Heartbeat message)
    {
        mySwiftSubscriberStats.incrementHeartbeatsReceived();

        // For certain types of control events, we won't have a
        // valid sequence number since they aren't retransmittable.
        // However, we might want to use these events for
        // initialization, if they provide sufficient information.

        // First, if the heartbeat includes the latest message number
        // published on the namespace, and we've initialized the
        // namespace already, make sure we have seen this message number.
        int lastPublishedMsgNum = message.getLastPublishedMessageNum();

        if (lastPublishedMsgNum != MessageNum.NULL) {
            int sessionKey  = MessageNum.sessionKey(lastPublishedMsgNum);
            int sequenceNum = MessageNum.sequenceNum(lastPublishedMsgNum);

            // If we haven't been initialized yet, then we should initialize
            // based on this message's headers.
            if (!myIsInitialized) {
                if (!initialize(sessionKey, sequenceNum)) {
                    if (LOG.isLoggable(Level.FINEST)) {
                        LOG.finest("Dropping sequence-less control message" +
                                   " prior to initialization: " );
                    }
                    return;
                }
            }

            // Make sure that the message is for the proper session.
            if (sessionKey == SessionKey.NULL) {
                // We shouldn't ever receive updates on a durable
                // namespace without a valid session key.  However,
                // if we do, we just want to ignore them.

                if (LOG.isLoggable(Level.WARNING)) {
                    LOG.warning("Dropping message with NULL session" +
                                " (current = " + getSessionKey() +
                                ": " + message);
                }
                return;
            }
            else if (SessionKey.LT(sessionKey, getSessionKey())) {

                mySwiftSubscriberStats.incrementMsgsReceivedWithStaleSession();

                // If this message is from an earlier session, drop it.
                if (LOG.isLoggable(Level.FINER)) {
                    LOG.finer("Dropping message with stale session" +
                              " (current = " + getSessionKey() +
                              ", msg = " + sessionKey +
                              ": " + message);
                }
                return;
            }
            else if (SessionKey.GT(sessionKey, getSessionKey())) {
                // If the message is for a later session, we should either
                // change sessions or drop the message (depends on configuration).
                if (myIsAllowSessionChange) {
                    dropSession(false);
                    if (!initialize(sessionKey, sequenceNum)) {
                        if (LOG.isLoggable(Level.FINEST)) {
                            LOG.finest("Dropping sequence-less control message" +
                                       " prior to initialization.");
                        }
                        return;
                    }
                }
                else {
                    if (LOG.isLoggable(Level.FINER)) {
                        LOG.log(Level.FINER,
                                "Dropping message from new session" +
                                " (current = " + getSessionKey() +
                                ", msg = " + sessionKey + ")");
                    }
                    return;
                }
            }

            // It would be really weird to get a heartbeat
            // that indicate our own session but a last published
            // message number on a different session.
            if (sessionKey != mySessionKey) {
                if (LOG.isLoggable(Level.WARNING)) {
                    LOG.log(Level.WARNING,
                            "Received heartbeat on " + getNamespace() +
                            " subscribed to session " + sessionKey +
                            " but last published session is " + sessionKey +
                            ": " + message + "; dropping heartbeat.");
                }
                return;
            }

            // If the sequence number is null, then we can't use this
            // heartbeat to verify the message sequence.
            if (sequenceNum == SequenceNum.NULL) {
                if (LOG.isLoggable(Level.FINER)) {
                    LOG.log(Level.FINER,
                            "Received heartbeat on " + getNamespace() +
                            " with NULL last published sequence num" +
                            ": " + message +
                            "; cannot use it to verify sequence.");
                }
            }
            else {
                // If we we haven't yet seen the sequence number, then
                // this call will cause us to request retransmission or
                // indicate that we have an unrecoverable gap (as configured).
                myMessageSequence.verify(sequenceNum);
            }
        }

        if (myNamespaceMonitor != null) {
            myNamespaceMonitor.receiveHeartbeat(message);
        }
    }

    /**
     * Handle delivery of a RetransmissionFailedEvent.
     */
    private void retransmissionFailed(
        SwiftMessage.RetransmissionFailedResponse message)
    {
        // If we aren't yet initialized, just ignore this event.
        if (!myIsInitialized) {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.finest(getNamespace() + " not initialized, dropping: "
                           + message);
            }
            return;
        }

        // Make sure the session matches our session.
        if (MessageNum.sessionKey(message.getStartMsgNum()) != mySessionKey ||
            MessageNum.sessionKey(message.getEndMsgNum()) != mySessionKey)
        {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.finest(getNamespace() + " using session " + mySessionKey +
                           "; dropping retransmission failed: " + message);
            }
            return;
        }

        int startSeqNum = MessageNum.sequenceNum(message.getStartMsgNum());
        int endSeqNum   = MessageNum.sequenceNum(message.getEndMsgNum());

        if (LOG.isLoggable(Level.FINE)) {
            LOG.log(Level.FINE,
                    "Retransmission failed for messages " +
                    startSeqNum + " to " + endSeqNum +
                    " on " + getNamespace() +
                    ", session " + getSessionKey());
        }

        myMessageSequence.retransmissionFailed(startSeqNum, endSeqNum);
        mySwiftSubscriberStats.incrementRetransmissionFailedMsgsReceived();
    }

    /**
     * Handle delivery of a Hello message.
     */
    private void helloMessage(SwiftMessage.DurableData data)
    {
        int sequenceNum = data.getSequenceNum();
        int sessionKey = data.getSessionKey();

        // We can initialize from Hello messages.
        if (!myIsInitialized) {
            initialize(sessionKey, sequenceNum);
        }

        // Hello messages are sent as DurableData messages and are part
        // of the normal message stream, we need to deliver it to
        // MessageSequence to guarantee proper sequence of messages.
        myMessageSequence.deliver(sequenceNum, HELLO);

        // In all other respects, HelloEvents are basically just ignored.
        if (LOG.isLoggable(Level.FINER)) {
            LOG.finer("Received Hello message on " + getNamespace() +
                      ", session " + getSessionKey());
        }
    }

    /* ******************** Heartbeat Monitoring ******************* */

    /**
     * Start listening to heartbeats on the given namespace.
     * Return true if the HeartbeatMonitor believes the given namespace
     * is currently up, false if it is down.
     */
    private boolean startListeningToHeartbeats()
    {
        if (getNamespace() != null) {

            if (myNamespaceMonitor == null) {
                myNamespaceMonitor =
                    new HeartbeatMonitor(getDispatcher(),
                                         getNamespace(),
                                         myHeartbeatListener);

                myNamespaceMonitor.startMonitoring();
            }

            return myNamespaceMonitor.isHeartBeating();
        }

        return false;
    }

    /* ******************** Namespace Status ******************* */

    /**
     * Deliver a NamespaceStatus UP to the application (upper layer)
     * via {@link SwiftNamespaceStatusCallback} providing the next expected
     * message number.
     */
    private void deliverNamespaceUp()
    {
        int nextSeqNum = SequenceNum.NULL;
        if (myMessageSequence != null) {
            // We may not have initialized our message sequence yet.
            nextSeqNum = myMessageSequence.nextExpectedSeqNum();
        }

        int nextMsgNum = MessageNum.create(mySessionKey, nextSeqNum);

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.finest("Received NamespaceStaus UP "
                       + " on " + getNamespace()
                       + " next expected message num is "
                       + MessageNum.toString(nextMsgNum));
        }

        myNamespaceStatusCallback.namespaceUp(getNamespace(), nextMsgNum);
    }

    /**
     * Deliver a NamespaceStatus DOWN to the application (upper layer)
     * via {@link SwiftNamespaceStatusCallback} providing the next expected
     * message number.
     */
    private void deliverNamespaceDown()
    {
        int nextSeqNum = SequenceNum.NULL;
        if (myMessageSequence != null) {
            // We may not have initialized our message sequence yet.
            nextSeqNum = myMessageSequence.nextExpectedSeqNum();
        }

        int nextMsgNum = MessageNum.create(mySessionKey, nextSeqNum);

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.finest("Received NamespaceStaus DOWN "
                       + " on " + getNamespace()
                       + " next expected message num is "
                       + MessageNum.toString(nextMsgNum));
        }

        myNamespaceStatusCallback.namespaceDown(getNamespace(), nextMsgNum);
    }

    /**
     * Acknowledges the publisher about the receipt of messages up to
     * the given message number.
     */
    public void ackTransmission(int messageNum)
    {
        SwiftMessage.TransmissionAck ack =
            SwiftMessage.TransmissionAck.getInstance(messageNum);

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.finest("Sending acknowledgment for transmissions up to "
                       + MessageNum.toString(messageNum)
                       + " on " + getNamespace());
        }

        sendRequest(ack);
        mySwiftSubscriberStats.incrementTransmissionAcksSent();
    }

    /* ****************** Message Sequence Callbacks ******************** */

    /**
     * An inner class that acts as an adapter to the MessageSequence.
     *
     * <p>This allows DurableSubscriberChannel to act as a
     * MessageSequence.Source and MessageSequence.Listener without
     * polluting our public interface.
     */
    private class MessageSequenceAdapter
        implements MessageSequence.Source, MessageSequence.Receiver
    {
        /**
         * Receive a message from the sequence and deliver it to
         * the application.
         */
        @Override
        public void receive(ByteBuffer buf, int seqNum)
        {
            if (buf == HELLO) {
            	//
                // If this message is a Hello message, we should
                // tell the application about it in order
                // to guarantee the proper sequence of messages.
                //
                myNamespaceStatusCallback.messageNumUpdated(
                    getNamespace(), MessageNum.create(mySessionKey, seqNum));
                return;
            }

            mySwiftEventQueueCallback.onReceiveData(
                getNamespace(), buf, MessageNum.create(mySessionKey, seqNum));
        }

        /**
         * Indicate that the MessageSequence has entered the
         * buffering state and is reconstructing the sequence.
         * We deliver a corresponding status event to the app.
         *
         * <p>Note that the gap ranges [startSeqNum, endSeqNum),
         * excluding the end point.
         */
        @Override
        public void gapDetected(int startSeqNum, int endSeqNum)
        {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "GAP detected in '" + getNamespace() +
                        "', session " + getSessionKey() +
                        ", range [" + startSeqNum + ", " + endSeqNum + ")");
            }

            if (myIsReportRecoveredGaps) {

                myNamespaceStatusCallback.gapDetected(
                    getNamespace(),
                    MessageNum.create(mySessionKey, startSeqNum),
                    MessageNum.create(mySessionKey, endSeqNum));
            }
        }

        /**
         * Indicate that the MessageSequence cannot recover a
         * gap in the sequence and thus is skipping the given
         * sequence number(s).
         */
        @Override
        public void unrecoverableGap(int fromSeqNum, int toSeqNum)
        {
            mySwiftSubscriberStats.incrementUnrecoverableGaps(
                toSeqNum - fromSeqNum + 1);

            // Note: the gap count is calculated as (toSeqNum - fromSeqNum + 1)
            // because the reported gap sequence i.e. fromSeqNum and toSeqNum
            // are inclusive.
            myNamespaceStatusCallback.unrecoverableGap(
                getNamespace(),
                MessageNum.create(mySessionKey, fromSeqNum),
                MessageNum.create(mySessionKey, toSeqNum));
        }

        /**
         * Indicate that the MessageSequence has completed deliver
         * of all "buffered" messages and is now entering the
         * "normal" state again.
         */
        @Override
        public void gapRecovered()
        {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "GAP recovered on '" + getNamespace() +
                        "', session " + getSessionKey() +
                        " up to (but excluding) message: " +
                        (myMessageSequence != null ?
                         myMessageSequence.nextExpectedSeqNum() :
                         SequenceNum.NULL));
            }

            if (myIsReportRecoveredGaps) {
                myNamespaceStatusCallback.gapRecovered(
                    getNamespace(),
                    MessageNum.create(mySessionKey,
                                      myMessageSequence.nextExpectedSeqNum()));
            }
        }

        /**
         * Request retransmission of the given sequence.
         */
        @Override
        public void requestRetransmission(int startSeqNum,
                                          int endSeqNum)
        {
            sendRetransmissionRequest(
                MessageNum.create(getSessionKey(), startSeqNum),
                MessageNum.create(getSessionKey(), endSeqNum));
        }

        /**
         * Request a callback to check retransmission after the given period.
         */
        @Override
        public void schedule(CheckRetransmissionEvent callback, long ms)
        {
            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(
                    Level.FINEST,
                    "Scheduling " + callback + " in " + ms + " ms"
                );
            }

            getDispatcher().schedule(callback, ms, false);
        }
    }

    /**
     * Send retransmission request to the publisher for the given
     * message sequence.
     */
    public void sendRetransmissionRequest(int startMsgNum,
                                          int endMsgNum)
    {
        SwiftMessage.RetransmissionRequest retransmissionRequest =
            SwiftMessage.RetransmissionRequest.getInstance(
                myClientId, getSessionKey(), startMsgNum, endMsgNum);

        if (LOG.isLoggable(Level.FINE)) {
            LOG.log(Level.FINE,
                    "Sending " + retransmissionRequest
                    + " on " + getNamespace());
        }

        // Currently we only support unicast retransmission
        // We may want to support sending retransmitted messages
        // as individual sends in future.
        sendRequest(retransmissionRequest);

        int startSeqNum = MessageNum.sequenceNum(startMsgNum);
        int endSeqNum   = MessageNum.sequenceNum(endMsgNum);

        // Update the stats for number of retransmission requests sent.
        mySwiftSubscriberStats.incrementRetransmissionRequestMsgsSent();

        mySwiftSubscriberStats.incrementRetransmissionsRequested(
            endSeqNum - startSeqNum + 1);

        // If this retransmission request is for the most recent message,
        // update the corresponding stats counter.
        if (startSeqNum == SequenceNum.MOST_RECENT
            && endSeqNum == SequenceNum.MOST_RECENT)
        {
            mySwiftSubscriberStats
                .incrementRetransmissionsRequestedForMostRecentMsg();
        }
    }

    /**
     * Sends a DurableRequest message to the publisher on the
     * given namespace.
     *
     * @param buf The ByteBuffer containing the request message
     *            payload to be sent.
     * @param token The request token associated with this request.
     */
    @Override
    protected void sendRequestMessage(ByteBuffer buf, RequestToken token)
    {
        final SwiftMessage.DurableRequest requestMsg =
            SwiftMessage.DurableRequest.getInstance(buf,
                                                    token,
                                                    getSessionKey());

        sendRequest(requestMsg);
        mySwiftSubscriberStats.incrementDurableRequestMsgsSent();
    }

    /**
     * Sends a DurableWrite request message to the durable publisher on
     * the given namespace.
     *
     * @param buf The ByteBuffer containing the write message
     *            payload to be sent.
     */
    @Override
    protected void sendWriteMessage(ByteBuffer buf)
    {
        final SwiftMessage.DurableWrite writeMsg =
            SwiftMessage.DurableWrite.getInstance(buf, getSessionKey());

        sendRequest(writeMsg);

        mySwiftSubscriberStats.incrementDurableWriteMsgsSent();
    }

    /**
     * Sends a message to the appropriate outbound NetworkChannel.
     *
     * <p>Since we only send requests from DurableSubscriberChannel and
     * requests are always sent over TCP, this method will always send
     * the messages over underlying TCPNetworkChannel.
     *
     * @param msg The message to be sent.
     */
    @Override
    protected void sendToNetworkChannel(SwiftMessage msg)
    {
        if (msg instanceof SwiftMessage.DurableRequest
            || msg instanceof SwiftMessage.DurableWrite
            || msg instanceof SwiftMessage.RetransmissionRequest
            || msg instanceof SwiftMessage.TransmissionAck)
        {
            // We always send requests over TCP for now.
            getTcpNetworkChannel().send(msg);
        }
        else {
            throw new RuntimeException(
                "Cannot send messages of type " + msg.getClass()
                + " over subscriber channel for namespace " + getNamespace());
        }
    }

    /**
     * Returns true if this channel is durable, false otherwise.
     */
    @Override
    public boolean isDurable()
    {
        return true;
    }

    /* ******************** Configuration ******************* */

    /**
     * Get the message number we should initialize to when we receive
     * our first message.  If this method returns MessageNum.NULL,
     * we'll initialize the session and sequence num based on the
     * first message we get, which is the normal case.
     */
    private int initToMessageNum(String namespace)
    {
        return SwiftConfig.getConfig(namespace).getSubscribeFromMessageNum();
    }

    /**
     * True if we are allowed to change sessions when we receive
     * a message with a higher session key.
     */
    private boolean shouldAllowSessionChange(String namespace)
    {
        return SwiftConfig.getConfig(namespace).isAllowSessionChange();
    }

    /**
     * True if we are supposed to require sequence numbers for
     * messages on this namespace.  Publishers may not necessarily
     * add sequence numbers to their messages, so we may allow this
     * sometimes.
     */
    private boolean shouldRequireSequenceNum(String namespace)
    {
        return SwiftConfig.getConfig(namespace).isRequireSequenceNum();
    }

    /**
     * True if we are supposed to monitor heartbeats (regardless
     * of whether the namespace actually supports them).
     */
    private HeartbeatMonitorType heartbeatMonitorType(String namespace)
    {
        return SwiftConfig.getConfig(namespace).getHeartbeatMonitorType();
    }

    /**
     * True if we are supposed to provide messages indicating when
     * we recover a GAP in the sequence.  Note that even if this
     * value is false, we always report UNRECOVERABLE_GAPs.
     */
    private boolean shouldReportRecoveredGaps(String namespace)
    {
        return SwiftConfig.getConfig(namespace).isReportRecoveredGaps();
    }
}
