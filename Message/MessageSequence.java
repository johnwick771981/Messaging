

package johnwick771981.smart.swift;

import johnwick771981.common.util.CircularList;
import johnwick771981.common.util.LogFactory;

import johnwick771981.smart.swift.event.CheckRetransmissionEvent;
import johnwick771981.smart.swift.stats.SwiftStatistics;
import johnwick771981.smart.swift.stats.SwiftSubscriberStats;

import java.nio.ByteBuffer;

import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * The MessageSequence class ensures delivery of a consistent, in-order
 * sequence of messages to the client application.  It is the only part
 * of the DurableSubscriberChannel that actually delivers messages to
 * the application -- all data messages must pass through this class.
 * When a missed message is detected, this class may buffer incoming
 * messages and write RetransmissionRequest to the publisher (unless
 * configured not to).  Once the sequence has been successfully
 * reconstructed, it delivers buffered messages to the application.
 *
 * <p> This class is <i>not</i> thread-safe.
 *
 * <p>This class has two states: in the normal state, it delivers
 * messages to the application immediately.  This state continues
 * as long as messages are received in sequence or retransmission
 * is not supported or its constructor is called with SequenceNum.null
 * as the fourth argument. In this state, the class maintains the invariant
 * that messages of numbers 0..myExpectedSeqNum-1 have been delivered to
 * the Receiver.
 *
 * <p>If a message with a higher-than-expected sequence number arrives, the class
 * enters the "buffering" state and indicates a gap has been detected.
 * In the "buffering" state, the class maintains the message buffer and
 * preserves the following invariant:
 *
 * <ol>
 *     <li>The message buffer contains at least one gap, where gap is a sequence
 *         of nulls.</li>
 *     <li>myLowestNullIndex points to the lowest null in the message buffer.
 *         </li>
 *     <li>Any gap in the message buffer after some time becomes filled. Either
 *         by incoming messages, or by UNRECOVERABLE_GAPs, in case
 *         retransmission failed.
 *         <ul>
 *           <li>In the current implementation, this is guaranteed by
 *               scheduling checkRetransmissionEvents, which inspect
 *               the state of the gap. After they fail a couple of times to
 *               see that the gap has recovered, they declare it unrecoverable
 *               and fill it with UNRECOVERABLE_GAPS.
 *         </ul>
 *       </li>
 *
 *     <li>The buffer is cleared when an element is added at myLowestNullIndex and
 *         <ol>
 *             <li>This filled the gap or,</li>
 *             <li>The element was a full message.</li>
 *         </ol>
 *         In both cases all elements in the buffer up to next null get cleared.
 *         If this clears completely the buffer, MessageSequence transitions
 *         to the normal state.</li>
 *     <li>Any element before myLowestNullIndex in the buffer is
 *         UNRECOVERABLE_GAP.</li>
 *     <li>myExpectedSeqNum is the least sequence number such that
 *         buffer[seqNumToIndex(myExpectedSeqNum)] = null</li>
 * </ol>
 *
 * <p>The message buffer is used when reconstructing the message sequence
 * after a gap is detected.  Each element of the buffer is any of null,
 * a ByteBuffer, and UNRECOVERABLE_GAP (a special instance of ByteBuffer).
 * As the buffer is being filled, the front elements are delivered to the
 * higher layer whenever possible.  Thus, every element, if any, prior to
 * the first null value in the buffer is UNRECOVERABLE_GAP.  The first null
 * value is pointed at by myLowestNullIndex, and when the index reaches the
 * end of the buffer, the reconstruction of the buffer is done.
 *
 * <p>Messages should be delivered in order, including messages re-sent
 * as part of a retransmission.  This means that any new messages arriving
 * out of order indicate a new gap.  For example, imagine we receive
 * messages 1,2,7*,8,9,3,4,10,11,6*,12,14*,5+,15,13+,16...  At the first '*',
 * we detect that we missed messages 3-6, so we request retransmission.  At
 * the second '*', we detect that we have missed <i>the retransmission of</i>
 * message 5 so we request retransmission of this message again.  At the
 * third '*', we detect that we missed message 13 so we request
 * retransmission of that message.  At the first '+', we have completed
 * recovery of the first message gap (3-6), and at the second '+' we have
 * completed recovery of the second gap (13) and have therefore completed
 * our buffer.
 *
 * <p>Note that there is still a pathological case: we have no way to
 * detect if we dropped the retransmission of message 6 (in the example
 * above).  For this reason, we timeout retransmission requests eventually.
 */
public class MessageSequence
{
    /* ***************************** Constants ************************ */

    /**
     * The logger.
     */
    private static final Logger LOG = LogFactory.getLogger(
        MessageSequence.class
    );

    /**
     * The initial size of our message buffer.
     */
    private static final int INIT_BUFFER_SIZE = 128;

    /**
     * The minimum size below which we do not shrink our message buffer.
     */
    private static final int MIN_BUFFER_SIZE = INIT_BUFFER_SIZE;

    /**
     * A place holder representing an unrecoverable gap in the sequence.
     */
    public static final ByteBuffer UNRECOVERABLE_GAP =
    	ByteBuffer.allocate(0);

    /* ************************ Helper Classes ********************** */

    /**
     * An interface for clients that are delivering message in the sequence.
     */
    public interface Source
    {
        /**
         * Request retransmission of the given sequence.
         */
        public void requestRetransmission(int startSeqNum,
                                          int endSeqNum);

        /**
         * Request a callback to check retransmission after the given delay.
         * Beware! The callback must be in the same thread, as the class
         * is not thread-safe.
         */
        public void schedule(CheckRetransmissionEvent event, long ms);
    }


    /**
     * An interface for clients that are receiving message in the sequence.
     */
    public interface Receiver
    {
        /**
         * Receive a message in the sequence.
         */
        public void receive(ByteBuffer envelope, int seqNum);

        /**
         * Indicate that the MessageSequence has entered the
         * buffering state and is reconstructing the sequence.
         *
         * Note that the gap ranges [startSeqNum, endSeqNum),
         * excluding the end point.
         */
        public void gapDetected(int startSeqNum, int endSeqNum);

        /**
         * Indicate that the MessageSequence cannot recover a
         * gap in the sequence and thus is skipping the given
         * sequence number(s).
         */
        public void unrecoverableGap(int fromSeqNum, int toSeqNum);

        /**
         * Indicate that the MessageSequence has completed delivery
         * of all "buffered" messages and is now entering the
         * "normal" state again.
         *
         * Despite the name, this *does not* necessarily imply that
         * the gap has been recovered - this might also be called when
         * the gap is decided to be unrecoverable.
         */
        public void gapRecovered();
    }

    /**
     * A buffer for our messages.
     *
     * <p>The efficiency of this inner class is an important determinant
     * of the performance of the outer class -- ideally, all operations
     * should be constant time.  We use a circular list that dynamically
     * grows and shrinks.
     *
     * <p>It is very important to remember that this buffer is indexed
     * at zero - sequence numbers do not make sense in this context.
     */
    @SuppressWarnings("serial")
    private static class MessageBuffer extends CircularList<ByteBuffer>
    {
        /**
         * Constructor.
         */
        public MessageBuffer()
        {
            super(INIT_BUFFER_SIZE);
        }

        /*
         * These two overriding methods enable the circular list to shrink.
         */
        @Override
        protected boolean canShrink()     { return true; }
        @Override
        protected int     minAutoResize() { return MIN_BUFFER_SIZE; }

        /**
         * This method is invoked when CircularList fails to grow
         * and hence overwrites the front elements of the list.
         *
         * <p>We'd rather drop new messages than overwriting the old messages,
         * but don't want to change the semantics of CircularList for
         * other users.
         *
         * <p>Since we allow the buffer to grow indefinitely, the reason for
         * getting this invoked is most likely insufficient memory.  So we
         * abort rather than handling this situation.
         */
        @Override
        protected void elementOverwritten(ByteBuffer e)
        {
            throw new RuntimeException("Can't grow further: size=" + size());
        }

        /**
         * Add a message to the buffer at the given index.
         * If a message already exists at this index, it is replaced.
         * The buffer automatically grows to accommodate the new index.
         */
        public void put(int index, ByteBuffer message)
        {
            // Fill the buffer with nulls until we reach our index.  Since
            // CircularList doubles its capacity whenever it becomes full,
            // the amortized cost is linear to the number of elements added.
            while (index >= size()) {
                add(null);
            }
            set(index, message);
        }

        /**
         * Retrieve a message from the buffer at the given index.
         * If no message is present at the given index, return null.
         */
        @Override
        public ByteBuffer get(int index)
        {
            // We must check the validity of the index first because
            // CircularList#get throws an exception if it's invalid.
            if (isValidIndex(index)) {
                return super.get(index);
            }
            else {
                return null;
            }
        }
    }

    /* *************************** Members ************************ */

    // --- Configuration ---

    /**
     * The namespace associated with our message source.
     */
    private final String myNamespace;

    /**
     * The Source of messages in our sequence.
     */
    private final Source mySource;

    /**
     * The Receiver we deliver our messages to.
     */
    private final Receiver myReceiver;

    /**
     * Threshold for the maximum gap size that is allowed to be recovered
     * by retransmission requests.  If we observe a gap larger than this
     * threshold, we simply report that gap as unrecoverable and give up
     * the recovery of that gap to avoid overwhelming the publisher.
     */
    private final long myMaxGapSizeToAllowRecovery;

    // --- State ---

    /**
     * The next expected sequence number.
     *
     * <p>When buffering, this contains the sequence number
     * of the first message in the buffer (i.e., at index 0).
     */
    private int myExpectedSeqNum;

    /**
     * True if we are currently buffering.
     */
    private boolean myIsBuffering;

    /**
     * The circular list of buffered messages, which we cache to avoid
     * creating garbage. This should be empty unless we're buffering.
     *
     * <p>Each element in the buffer can be <code>null</code>,
     * ByteBuffer, or UNRECOVERABLE_GAP (a special ByteBuffer instance).
     */
    private MessageBuffer myMessageBuffer = new MessageBuffer();

    /**
     * The lowest index to the buffer that contains a null.
     * Once this reaches the end of the buffer, the sequence is
     * complete.  Keep in mind that nulls ("haven't received") are
     * different from UNRECOVERABLE_GAPs ("have lost").
     *
     * <p>Note that every message prior to this index, if any,
     * must be UNRECOVERABLE_GAP because otherwise it should have
     * been delivered already.
     */
    private int myLowestNullIndex;

    /**
     * SwiftStatistics instance to collect SWIFT related stats.
     */
    private final SwiftStatistics mySwiftStatistics;

    /**
     * SwiftSubscriberStats instance to count the stats
     * for this message sequence.
     */
    private final SwiftSubscriberStats mySwiftSubscriberStats;

    /* ***************************** CTOR ************************ */

    /**
     * Full constructor.
     *
     * <P>If expectSeqNum == NULL, no sequence number tracking is performed -
     * all messages are immediately delivered to the receiver.
     *
     * @param  namespace     The namespace we are buffering for.
     * @param  source        The source of our message sequence.
     * @param  receiver      The receiver of our message sequence.
     * @param  expectSeqNum  The first sequence number to expect.
     * @param clientId The ClientId of the SwiftClient using this
     *                 MessageSequence.
     */
    public MessageSequence(String namespace,
                           Source source,
                           Receiver receiver,
                           int expectSeqNum,
                           ClientId clientId)
    {
        myNamespace      = namespace;
        mySource         = source;
        myReceiver       = receiver;
        myMaxGapSizeToAllowRecovery = getMaxGapSizeToAllowRecovery(namespace);

        myExpectedSeqNum = expectSeqNum;

        // We're not buffering when we start.
        myIsBuffering     = false;
        myLowestNullIndex = 0;

        mySwiftStatistics = SwiftStatistics.getInstance(clientId);
        mySwiftSubscriberStats =
            mySwiftStatistics.getTotalSwiftSubscriberStats();
    }

    /* ************************* Public Accessors ************************ */

    /**
     * Returns the size of the buffer.
     */
    public int bufferSize()
    {
        return myMessageBuffer.size();
    }

    /**
     * Get the next expected sequence number.  During the buffering,
     * it corresponds to the sequence number of the first message in the
     * buffer.
     */
    public int nextExpectedSeqNum()
    {
        return myExpectedSeqNum;
    }

    /* ************************* Public Methods ************************ */

    /**
     * Deliver a message in the sequence.
     *
     * @param seqNum  The sequence number of the message.
     * @param message The message.
     */
    public void deliver(int seqNum, ByteBuffer message)
    {
        // By default, we want to send a retransmission request immediately
        // when a gap is detected in the message sequence.
        deliver(seqNum, message, false);
    }

    /**
     * Deliver a message in the sequence.
     *
     * <p>Note that this method takes a parameter indicating whether we
     * should suppress the first retransmission request in case a gap is
     * detected in the message sequence. If this is true and there is a
     * gap detected, the first retransmission request is sent after the
     * time specified by the configuration
     * {@link SwiftConfig#getFirstRetransmissionAttemptSuppressPeriodMs()}
     * if the gap is not filled by then.</p>
     *
     * @param seqNum                  The sequence number of the message.
     * @param message                 The message.
     * @param suppressFirstRetransReq Flag indicating if MessageSequence should
     *                                suppress the first retransmission request
     *                                incase a gap is detected in the message
     *                                sequence due to this new message.
     */
    public void deliver(int seqNum,
                        ByteBuffer message,
                        boolean suppressFirstRetransReq)
    {
        // The message should never be null!
        if (message == null) {
            throw new IllegalArgumentException(
                "Null message for seqnum " + seqNum + " on " + myNamespace
            );
        }

        addMessage(seqNum, message, suppressFirstRetransReq);
    }

    /**
     * Verify that we have received messages at least up to the
     * given sequence number.  If we have not, then consider these
     * messages to have been missed and take the appropriate action
     * (request retransmission, or deliver an unrecoverable GAP).
     *
     * @param   seqNum    The sequence number of the message.
     */
    public void verify(int seqNum)
    {
        // If this sequence doesn't monitor sequence numbers, then
        // verification doesn't mean anything, so we're done.  If
        // we've already reached this sequence number, then we've
        // successfully verified so we're also done.
        if (myExpectedSeqNum == SequenceNum.NULL ||
            SequenceNum.LT(seqNum, myExpectedSeqNum))
        {
            return;
        }

        // If we get here, then we know that we haven't seen this
        // sequence number yet, so we're missing messages.  If we're
        // already buffering, then we only care about this if it is
        // a higher sequence number than we've ever seen, since this
        // means we've got a new gap.
        if (myIsBuffering) {
            // XXX - for now, we just ignore this case -- it's annoying to
            // implement support for it, and we're going to discover the
            // gap later anyway.
            return;
        }

        // We have a gap but we're not yet buffering...
        addMessageIndicatingNewGap(seqNum, null, false);
    }

    /**
     * Indicate that retransmission has failed for a given sequence.
     *
     * @param   startSeqNum   The first sequence number in the failed sequence.
     * @param   endSeqNum     The last sequence number in the failed sequence.
     */
    public void retransmissionFailed(int startSeqNum, int endSeqNum)
    {
        assert(SequenceNum.LTE(startSeqNum, endSeqNum));

        // If we're not buffering, we don't care about this.
        if (!myIsBuffering) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Ignoring retransmission failure [" +
                        startSeqNum + ", " + endSeqNum +
                        "] on " + myNamespace +
                        " since we are not presently buffering.");
            }
            return;
        }

        // Otherwise, we handle this failure.
        if (LOG.isLoggable(Level.INFO)) {
            LOG.log(Level.INFO,
                    "Retransmission failed for messages [" +
                    startSeqNum + ", " + endSeqNum + "] on " +
                    myNamespace + ". Buffer size : " + myMessageBuffer.size() +
                    ".");
        }

        // The buffer must not be empty because we're buffering.
        assert(!myMessageBuffer.isEmpty());

        // Buffer range [minSeqNum, maxSeqNum).
        int minSeqNum = myExpectedSeqNum;
        int maxSeqNum = indexToSeqNum(myMessageBuffer.size());

        // Drop it if the range [startSeqNum, endSeqNum] falls outside the
        // retransmission buffer [minSeqNum, maxSeqNum).
        if (SequenceNum.LT(endSeqNum, minSeqNum) ||
            SequenceNum.GTE(startSeqNum, maxSeqNum))
        {
            if (LOG.isLoggable(Level.INFO)) {
                LOG.log(Level.INFO,
                        "Ignoring retransmission failure [" +
                        startSeqNum + ", " + endSeqNum + "]" +
                        " on " + myNamespace +
                        " since it is outside our buffer's range [" +
                        minSeqNum + ", " + maxSeqNum + ")");
            }
            return;
        }

        // Trim the left-side failed retransmission range to fit into the
        // buffer range.  We still accept the "newer" failed range, allowing
        // the current buffer to grow.
        if (SequenceNum.LT(startSeqNum, minSeqNum)) {
            startSeqNum = minSeqNum;
        }

        // Increment the gaps received in RetransmissionFailedResponse
        // messages. Note that the gap count is calculated as
        // (endSeqNum - startSeqNum + 1) because endSeqNum and startSeqNum
        // are inclusive.
        mySwiftSubscriberStats.incrementRetransmissionsFailed(
            endSeqNum - startSeqNum + 1);

        // Otherwise, fill in our buffer with unrecoverable gaps.
        fillUnrecoverableGap(startSeqNum, endSeqNum);
    }

    /**
     * Deliver a CheckRetransmissionEvent.
     *
     * <p>This method is a callback scheduled via
     * {@link johnwick771981.smart.swift.MessageSequence.Source#schedule(CheckRetransmissionEvent, long)}.
     */
    public void checkRetransmission(CheckRetransmissionEvent event)
    {
        checkRetransmission(event.getStartSeqNum(),
                            event.getEndSeqNum(),
                            event.getAttemptNum());
    }

    /**
     * Close this message sequence.
     *
     * <p>Note that this does not cancel any scheduled callbacks,
     * but they will be ignored.
     *
     * @param   flushBuffer  True if we should deliver any buffered messages.
     */
    public void close(boolean flushBuffer)
    {
        // If we're not buffering, we don't have to do anything.
        if (!myIsBuffering) {
            return;
        }

        // If we're supposed to flush the buffer, fill in any missing
        // messages with UNRECOVERABLE_GAPs.  This is guaranteed to
        // complete the buffer, so we'll flush messages to our Receiver.
        if (flushBuffer) {
            fillUnrecoverableGap(indexToSeqNum(myLowestNullIndex),
                                 indexToSeqNum(myMessageBuffer.size()));
        }

        // Now make sure to drop anything we've buffered.  Note that
        // we might get callbacks after this which is fine, but they
        // should see that we are no longer buffering.
        myIsBuffering = false;

        myMessageBuffer = null; // don't keep reference so we can GC!
    }

    /* ************************* Implementation ************************ */

    /**
     * Add a message to the sequence.
     *
     * @param seqNum                  The sequence number of the message.
     * @param message                 The message (should not be null).
     * @param suppressFirstRetransReq Flag indicating if MessageSequence should
     *                                suppress the first retransmission request
     *                                incase a gap is detected in the message
     *                                sequence.
     */
    private void addMessage(int seqNum,
                            ByteBuffer message,
                            boolean suppressFirstRetransReq)
    {
        assert(message != null && message != UNRECOVERABLE_GAP);

        // If our expected sequence number is null, then messages just
        // flow through this class uninhibited since we don't track them.
        if (myExpectedSeqNum == SequenceNum.NULL) {
            deliverToReceiver(message, seqNum);
            return;
        }

        // If the sequence number is lower than our expected sequence
        // number, then just quietly drop the message.
        if (SequenceNum.LT(seqNum, myExpectedSeqNum)) {

            // One possible situation where we might receive a message
            // with a lower sequence number than the current expected
            // sequence number is - there might be a delay in arrival
            // of some packets and the retransmission window has been
            // moved after declaring these packets as unrecoverable.
            // This can also happen if duplicate packets are received.
            mySwiftSubscriberStats.incrementMsgsReceivedWithLowSeqNumber();

            if (LOG.isLoggable(Level.FINER)) {
                LOG.log(Level.FINER,
                        "Sequence num " + seqNum + " lower than" +
                        " expected sequence num " + myExpectedSeqNum +
                        " on " + myNamespace +
                        "; dropping: " + message);
            }
            return;
        }


        // If we're not presently buffering, this should be simple.
        if (!myIsBuffering) {

            // If this is the next expected sequence number, just
            // deliver the message (and update our expected seq num).
            if (seqNum == myExpectedSeqNum) {
                myExpectedSeqNum = SequenceNum.next(myExpectedSeqNum);
                deliverToReceiver(message, seqNum);
            }
            else {
                // Otherwise, this message indicates a new gap.
                addMessageIndicatingNewGap(seqNum, message,
                                           suppressFirstRetransReq);
            }
        }
        else {
            // We are buffering, so try filling in the gaps.
            fillGap(seqNum, message);
        }
    }

    /**
     * Add a message indicating a gap in the sequence, when we're
     * not already reconstructing one.  If we are allowed to request
     * retransmission, we do so.  Otherwise, we indicate the unrecoverable
     * gap to the client and roll our expected sequence number forward.
     *
     * <p>Note that the message may be null, indicating that we're
     * missing the message at this sequence number too.
     *
     * @param seqNum                  The sequence number of the message.
     * @param message                 The message(may be null).
     * @param suppressFirstRetransReq Flag indicating if MessageSequence should
     *                                suppress the first retransmission request
     *                                incase a gap is detected in the message
     *                                sequence.
     */
    private void addMessageIndicatingNewGap(int seqNum,
                                            ByteBuffer message,
                                            boolean suppressFirstRetransReq)
    {
        // This method should never be called while we're already
        // in the middle of reconstructing a gap.
        assert(!myIsBuffering);

        // Figure out what is the last sequence number in the gap.
        // If we have a message, then the gap ends at the sequence
        // number *before* this one. Otherwise, it is this one.
        int gapEndSeqNum = seqNum;
        if (message != null) {
            gapEndSeqNum = SequenceNum.previous(seqNum);
        }

        // Declare this gap unrecoverable if retransmissions are not allowed
        // or if this gap is larger than the allowed threshold.
        if (!isRetransmissionAllowed() ||
            isGapExceedingMaxSizeToAllowRecovery(gapEndSeqNum - myExpectedSeqNum))
        {
            // Let the receiver know about the gap and deliver the msg.
            myReceiver.gapDetected(myExpectedSeqNum, seqNum);

            mySwiftSubscriberStats.incrementGapsDetected(
                gapEndSeqNum - myExpectedSeqNum + 1);

            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Delivering GAP_UNRECOVERABLE notification from "
                        + myExpectedSeqNum + " to " + gapEndSeqNum
                        + " on " + myNamespace);
            }

            myReceiver.unrecoverableGap(myExpectedSeqNum, gapEndSeqNum);

            // We've told the receiver about the gap, so move our
            // next expected sequence number up (skipping over the gap)
            // and pass this message (if we have one) to the receiver.
            myExpectedSeqNum = SequenceNum.next(seqNum);

            // Report the gap recovery only after setting myExpectedSeqNum
            // because we use myExpectedSeqNum while reporting the message
            // number up to which we recovered.
            myReceiver.gapRecovered();

            if (message != null) {
                deliverToReceiver(message, seqNum);
            }
        }
        else {
            // This is the start of a gap (and we can try to recover)...
            beginReconstructingGap(seqNum, message, suppressFirstRetransReq);
        }
    }

    /**
     * Begin reconstructing a gap in the sequence.
     * seqNum is the sequence number of the message which just arrived.
     * The gap is [myExpectedSeqNum, seqNum), if the message is not null,
     * or [myExpectedSeqNum, seqNum], if the message is null.
     *
     * <p>Note that the <code>message</code> may be null, in
     * which case it indicates that we need to reconstruct a gap
     * but we don't have the last message yet either.
     */
    private void beginReconstructingGap(int seqNum,
                                        ByteBuffer message,
                                        boolean suppressFirstRetransReq)
    {
        assert(!myIsBuffering);

        assert(SequenceNum.GT(seqNum, myExpectedSeqNum) ||
               (seqNum == myExpectedSeqNum && message == null));

        if (LOG.isLoggable(Level.FINE)) {
            LOG.fine("Gap detected for " + myNamespace + ": expectedSeqNum = " +
                     myExpectedSeqNum + ", receivedSeqNum = " + seqNum);
        }

        // Start buffering.
        myIsBuffering = true;
        myMessageBuffer.clear();
        myLowestNullIndex = 0;   // since we're missing the first message

        // Let the receiver know.
        // XXX - it doesn't really matter, but if the message is null,
        // then seqNum is not the correct end-of-gap value.  This isn't
        // actually used anywhere right now , but it is technically incorrect.

        myReceiver.gapDetected(myExpectedSeqNum, seqNum);

        // Add this message to our buffer.
        int index = seqNumToIndex(seqNum);
        myMessageBuffer.put(index, message);  // note: message may be null

        // Request retransmission for the missing sequence.
        // If we don't have a message, then we're missing the entire
        // sequence.  If we do have a message, then we're missing
        // everything except the last message.
        int lastMissingSeqNum = seqNum;
        if (message != null) {
            lastMissingSeqNum = SequenceNum.previous(seqNum);
        }
        requestRetransmission(myExpectedSeqNum,
                              lastMissingSeqNum,
                              suppressFirstRetransReq);
    }

    /**
     * Complete the reconstruction of the gap in our message sequence.
     * We deliver all of the buffered messages to our Receiver.
     * Note that by the time this method is called, the buffer is either
     * empty or filled with only UNRECOVERABLE_GAPs.
     */
    private void finishReconstructingGap()
    {
        assert(myIsBuffering);

        // Deliver undelivered UNRECOVERABLE_GAPs.  Normally, since the end
        // element of the buffer is occupied by a regular message, the buffer
        // is empty at this point.  However, if the gap was created in
        // verify(), we can have undelivered UNRECOVERABLE_GAPs at the end.
        if (myMessageBuffer.isEmpty()) {
            assert(myLowestNullIndex == 0);
            assert(myExpectedSeqNum == indexToSeqNum(0));
        }
        else {
            int endSeq = indexToSeqNum(myMessageBuffer.size());
            myReceiver.unrecoverableGap(myExpectedSeqNum,
                                        SequenceNum.previous(endSeq));

            // NOTE: we definitely need to do this before we call gapRecovered()
            // since the Receiver may ask for our next expected sequence num.
            myExpectedSeqNum = endSeq;
        }

        // We're done buffering.
        myIsBuffering = false;
        myMessageBuffer.clear();

        myReceiver.gapRecovered();

        if (LOG.isLoggable(Level.FINE)) {
            LOG.fine("Gap reconstructed for " + myNamespace +
                     ": expectedSeqNum = " + myExpectedSeqNum);
        }
    }

    /**
     * Fill in a gap in the sequence with the given message, possibly.
     * The message must not be null.
     *
     * <p>Note that the message may be an UNRECOVERABLE_GAP.  We always
     * prefer real messages to UNRECOVERABLE_GAPs, so we replace the
     * latter with the former, but not vice-versa.
     */
    private void fillGap(int seqNum, ByteBuffer message)
    {
        assert(myIsBuffering);

        assert(message != null); // The message must not be null.

        // This can happen when multiple partially overlapping
        // retransmission requests are made (one request by itself, others
        // by other applications).
        if (SequenceNum.LT(seqNum, myExpectedSeqNum)) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("message " + seqNum + " on " + myNamespace +
                         " is less than the expected sequence " +
                         myExpectedSeqNum + ": skipped.");
            }

            return;
        }

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.finest("Received = " + seqNum + " on " + myNamespace +
                       ", UNRECOVERABLE_GAP? " + (message == UNRECOVERABLE_GAP));
        }

        // Where does this message go?
        int index = seqNumToIndex(seqNum);

        // If we already have a message at this index we probably
        // want to drop this one (unless the old is an UNRECOVERABLE_GAP).
        ByteBuffer existingMsg = myMessageBuffer.get(index);
        if (existingMsg != null) {
            // Overwrite GAPs with non-GAP messages.
            if (existingMsg == UNRECOVERABLE_GAP) {

                if (LOG.isLoggable(Level.FINER)) {
                    LOG.log(Level.FINER,
                            "Overwriting unrecoverable gap on " + myNamespace +
                            " at sequence num " + seqNum + " with: " + message);
                }
                // We can just replace the message -- we don't need to
                // mess with any of the other members since this won't
                // actually change anything.

                myMessageBuffer.put(index, message);
                return;
            }

            // Otherwise, just drop the duplicate.
            else {
                if (LOG.isLoggable(Level.FINER)) {
                    LOG.log(Level.FINER,
                            "Dropping duplicate message with sequence" +
                            " num " + seqNum + ": " + message +
                            ", existing = " + existingMsg +
                            ", namespace = " + myNamespace);
                }
                return;
            }
        }

        // If this sequence number is the next one at the end of the
        // buffer, then the message just goes on the end of the buffer.
        // It doesn't really change anything since we must still have
        // a gap prior to the end of the sequence.
        if (index == myMessageBuffer.size()) {
            myMessageBuffer.put(index, message);
            return;
        }

        // If this sequence number is *higher* than the next one at the
        // end of the buffer, then it indicates a *new* gap in the
        // sequence.  We need to request retransmission of the new gap.
        // Note that this still doesn't change our existing gap.

        if (index > myMessageBuffer.size()) {
            int gapStart = indexToSeqNum(myMessageBuffer.size());
            int gapEnd   = SequenceNum.previous(seqNum);

            // If size of all the gaps together is larger than the
            // maximum GAP size threshold that we can recover, we report
            // the entire gap as unrecoverable though some messages from
            // that gap might have already been received.
            if (isGapExceedingMaxSizeToAllowRecovery(gapEnd - myExpectedSeqNum)) {

                if (LOG.isLoggable(Level.FINE)) {
                    LOG.log(Level.FINE,
                            "Delivering GAP_UNRECOVERABLE notification from "
                            + myExpectedSeqNum + " to " + gapEnd
                            + " on " + myNamespace);
                }
                myReceiver.unrecoverableGap(myExpectedSeqNum, gapEnd);

                // We're done buffering.
                myIsBuffering = false;
                myMessageBuffer.clear();

                // We've told the receiver about the gap, so move our
                // next expected sequence number up and pass this message
                // to the receiver.
                myExpectedSeqNum = SequenceNum.next(seqNum);

                myReceiver.gapRecovered();
                deliverToReceiver(message, seqNum);
            }
            else {
                myMessageBuffer.put(index, message);

                // If we are seeing multiple gaps, we do not want to suppress
                // any retransmission request for now to speed up the recovery.
                // We may want to change this in future.
                requestRetransmission(gapStart, gapEnd, false);
            }
            return;
        }

        // If we got here, then the message fills in an empty location
        // in our sequence.
        myMessageBuffer.put(index, message);

        // If this message was inserted at our lowest null, we can roll
        // our pointer forward to the next null.  Once we hit the end
        // of the buffer, we'll get a null.  Keep in mind that nulls
        // are different from UNRECOVERABLE_GAPs, which are *not* null.
        if (myLowestNullIndex == index) {
            ByteBuffer element;

            // During the loop, we preserve the invariant that
            // myExpectedSeqNum == indexToSeqNum(myLowestNullIndex).
            while ((element = myMessageBuffer.get(myLowestNullIndex)) != null) {
                if (element == UNRECOVERABLE_GAP) {
                    ++myLowestNullIndex;
                }
                else {
                    // Every message prior to myLowestNullIndex is
                    // UNRECOVERABLE_GAP (see the comment where
                    // myLowestNullIndex is defined).
                    // Now that we know the end of the UNRECOVERABLE_GAP
                    // block, we can notify the receiver.
                    if (myLowestNullIndex > 0) {

                        int endSeq = indexToSeqNum(myLowestNullIndex - 1);
                        myReceiver.unrecoverableGap(myExpectedSeqNum, endSeq);

                        if (LOG.isLoggable(Level.FINE)) {
                            LOG.fine("Notified the receiver of the " +
                                     "unrecoverable gap: [" + myExpectedSeqNum +
                                     ", " + endSeq + "] on " + myNamespace + ".");
                        }
                    }

                    // Deliver the message.
                    deliverToReceiver(element, indexToSeqNum(myLowestNullIndex));

                    if (LOG.isLoggable(Level.FINEST)) {
                        LOG.finest("Delivered a message " +
                                 indexToSeqNum(myLowestNullIndex) +
                                 " on " + myNamespace);
                    }

                    // We just delivered buffer[0, myLowestNullIndex],
                    // both ends included.  Remove those messages.
                    myMessageBuffer.removeUpTo(myLowestNullIndex);
                    myExpectedSeqNum = indexToSeqNum(myLowestNullIndex + 1);
                    myLowestNullIndex = 0;
                }
            }
            // After we leave the loop,
            // myMessageBuffer.get(myLowestNullIndex) == null, so
            // myMessageBuffer.get(seqNumToIndex(myExpectedSeqNum)) == null,
            // so the global invariant about myExpectedSeqNum is preserved.

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.finest("myExpectedSeqNum = " + myExpectedSeqNum +
                           ", myLowestNullIndex = " + myLowestNullIndex +
                           ", namespace = " + myNamespace);
            }

            // If this completed the sequence, we're done!
            if (myLowestNullIndex >= myMessageBuffer.size()) {
                finishReconstructingGap();
            }
        }
    }

    /* ****************** Delivery to Receivers ******************** */

    /**
     * Deliver the given message to our receiver.
     *
     * <p>This wraps Receiver.receive() in order to filter out special
     * messages such as IGNORABLE_GAPS.
     */
    private void deliverToReceiver(ByteBuffer message, int seqNum)
    {
        // At present, we never deliver UNRECOVERABLE_GAPs, so this
        // method should never be called with one.
        assert(message != UNRECOVERABLE_GAP);
        myReceiver.receive(message, seqNum);
    }

    /* ****************** Requesting Retransmission ******************** */

    /**
     * Request retransmission of the given sequence, and schedule
     * a callback to make sure that retransmission was successful.
     */
    private void requestRetransmission(int startSeqNum,
                                       int endSeqNum,
                                       boolean suppressFirstRetransReq)
    {
        requestRetransmission(startSeqNum, endSeqNum, 1,   // first attempt
                              suppressFirstRetransReq);

        // Count gaps only during the first retransmission request.
        mySwiftSubscriberStats.incrementGapsDetected(
            endSeqNum - startSeqNum + 1);
    }

    /**
     * Request retransmission of the given sequence for the Nth time, and
     * schedule a callback to make sure that retransmission was successful.
     */
    private void requestRetransmission(final int startSeqNum,
                                       final int endSeqNum,
                                       final int attemptNum,
                                       final boolean suppressFirstRetransReq)
    {
        long timeoutMs = getRetransmissionTimeoutMs();
        long suppressPeriodMs = getFirstRetransmissionAttemptSuppressPeriodMs();

        //
        // If this is our first retransmission attempt and we are configured
        // to suppress requesting retransmission for a period, then we do not
        // generate any retransmission request for the publisher and instead
        // just set a timeout for our next attempt after the appropriate
        // waiting time.
        //
        if (attemptNum == 1 && suppressPeriodMs > 0 && suppressFirstRetransReq) {
            timeoutMs = suppressPeriodMs;

            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Suppressing the first retransmission request for "
                        + suppressPeriodMs + "ms.");
            }
        }
        else {
            mySource.requestRetransmission(startSeqNum, endSeqNum);

            //
            // Each time we request retransmission, increase the timeout
            // so that we "back off" on retransmission requests if they
            // aren't being served, up to a given maximum back off multiple.
            // XXX - Note that if we are configured to delay our first
            // retransmission request, then our backoff multiplier will
            // technically be off-by-one.
            //
            int maxBackOff = getRetransmissionMaxBackOff();
            if (maxBackOff > 0) {
                assert(attemptNum > 0);  // attemptNum starts at 1.
                timeoutMs *= Math.min(maxBackOff, attemptNum);
            }
        }

        mySource.schedule(
            CheckRetransmissionEvent.getInstance(
                myNamespace, startSeqNum, endSeqNum, attemptNum),
            timeoutMs
        );
    }

    /**
     * Check that we succeeded in recovering the message gap.  If not,
     * we may consider the gap unrecoverable or re-request the missing
     * sequence.
     *
     * <p>This method is invoked as callback scheduled when we
     * requested retransmission.
     */
    private void checkRetransmission(int sequenceStartSeqNum,
                                     int sequenceEndSeqNum,
                                     int attemptNum)
    {
        //
        // If we are no longer buffering, then retransmission was successful.
        // XXX - note that it's possible we were successful and then
        // managed to roll around our sequence number and discover
        // a gap at the same location, which would make this fail.
        // Since such a case is very unlikely, we don't worry about it.
        //
        if (!myIsBuffering) {

            checkAndIncrementGapsRecoveredWithoutRetransmission(
                attemptNum, sequenceStartSeqNum, sequenceEndSeqNum);

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.finest("Gap was recovered: " +
                           sequenceStartSeqNum + " to " + sequenceEndSeqNum +
                           " on " + myNamespace);
            }
            return;
        }

        // We are still buffering, but we may be buffering for a new
        // gap detected while we were recovering this one. To see
        // whether we are still recovering this gap, it suffices to check
        // whether this gap still exists, that is whether there is a null
        // inside of the gap.
        // First: was this gap recovered and delivered already?
        if (SequenceNum.LT(sequenceEndSeqNum, myExpectedSeqNum)) {

            checkAndIncrementGapsRecoveredWithoutRetransmission(
                attemptNum, sequenceStartSeqNum, sequenceEndSeqNum);

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.finest("Gap was recovered (but we have a second gap): " +
                           sequenceStartSeqNum + " to " + sequenceEndSeqNum +
                           " on " + myNamespace);
            }
            return;
        }

        // Now myExpectedSeqNum <= sequenceEndSeqNum.
        // Second: It is possible that this gap was recovered but we have a
        // prior gap that isn't recovered yet.  We figure this out by looking
        // for the first null in that range.  If we don't find one, then we
        // completely recovered this gap.
        int firstNullSeqNum =
            findFirstNullMessage(sequenceStartSeqNum, sequenceEndSeqNum);

        if (firstNullSeqNum == SequenceNum.NULL) {

            checkAndIncrementGapsRecoveredWithoutRetransmission(
                attemptNum, sequenceStartSeqNum, sequenceEndSeqNum);

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.finest("Gap was recovered (but we have a prior gap): " +
                           sequenceStartSeqNum + " to " + sequenceEndSeqNum +
                           " on " + myNamespace);
            }
            return;
        }

        // If this was our final allowed attempt to recover the gap,
        // then we consider it unrecoverable and fill in this portion
        // of the buffer with UNRECOVERABLE_GAPs.
        int maxAttempts = getNumRetransmissionAttempts();
        if (attemptNum >= maxAttempts) {
            fillUnrecoverableGap(firstNullSeqNum, sequenceEndSeqNum);
            return;
        }

        // Otherwise, re-request retransmission of missed messages.
        // Note we can skip the portion of the sequence that was
        // successfully recovered already.
        requestRetransmission(firstNullSeqNum,
                              sequenceEndSeqNum,
                              attemptNum + 1,
                              false);
    }

    /**
     * Increment the gaps recovered without any retransmission.
     *
     * @param attemptNum  The retransmission attempt number.
     * @param startSeqNum Starting sequence number.
     * @param endSeqNum   Ending sequence number.
     */
    private void checkAndIncrementGapsRecoveredWithoutRetransmission(
        int attemptNum, int startSeqNum, int endSeqNum)
    {
        // Check if the gap is recovered before first retransmission
        // request was sent.
        if (attemptNum == 1 &&
            getFirstRetransmissionAttemptSuppressPeriodMs() > 0)
        {
            // Note: the gap count is calculated as
            // (endSeqNum - startSeqNum + 1)
            // because the reported gap sequence i.e. endSeqNum and
            // startSeqNum are inclusive.
            mySwiftSubscriberStats
                .incrementGapsRecoveredWithoutRetransmission(
                    endSeqNum - startSeqNum + 1);
        }
    }

    /**
     * Fill the sequence [startSeqNum, endSeqNum] with UNRECOVERABLE_GAPs.
     */
    private void fillUnrecoverableGap(int startSeqNum, int endSeqNum)
    {
        // Note that if we received part of the GAP via retransmission,
        // then we might have filled in the entire buffer in the middle
        // of this loop.  In that case, we must stop filling early, since
        // we'll confuse fillGap() if we call it when we're not buffering.
        for (int seqNum = startSeqNum;
             SequenceNum.LTE(seqNum, endSeqNum) && myIsBuffering;
             seqNum = SequenceNum.next(seqNum))
        {
            fillGap(seqNum, UNRECOVERABLE_GAP);
        }
    }

    /**
     * Finds the sequence number in the given range (inclusive)
     * that is present in our message buffer and contains a null
     * (NOTE: not an UNRECOVERABLE_GAP).
     *
     * <p>This method ignores any sequence numbers outside the range
     * of our buffer, so if we only have seqnums 8-10 in our buffer
     * and you ask for the range 4-12, only 8-10 will be checked.
     */
    private int findFirstNullMessage(int startSeqNum, int endSeqNum)
    {
        assert(myIsBuffering);
        assert(myMessageBuffer.size() > 0);

        // First, figure out where to start and end the loop.
        int startLoopSeqNum = startSeqNum;
        int endLoopSeqNum   = endSeqNum;

        // If the start is before our myExpectedSeqNum, then we
        // need to move it up to myExpectedSeqNum since we've
        // already delivered the earlier messages.
        if (SequenceNum.LT(startLoopSeqNum, myExpectedSeqNum)) {
            startLoopSeqNum = myExpectedSeqNum;
        }

        // If the end is after the last representable seqnum in our
        // buffer, then move it back to the last representable seqnum.
        // Note that it is size-1 since the last message in it should
        // be at index size-1.
        // This condition should never really be triggered, though.
        int maxSeqNum = indexToSeqNum(myMessageBuffer.size() - 1);
        if (SequenceNum.GT(endLoopSeqNum, maxSeqNum)) {
            endLoopSeqNum = maxSeqNum;
        }

        for (int seqNum = startLoopSeqNum;
             SequenceNum.LTE(seqNum, endLoopSeqNum);
             seqNum = SequenceNum.next(seqNum))
        {
            int index = seqNumToIndex(seqNum);
            if (myMessageBuffer.get(index) == null) {
                return seqNum;
            }
        }

        // We didn't find any nulls.
        return SequenceNum.NULL;
    }

    /* ************************ Configuration *********************** */

    /**
     * True if we are allowed to request retransmissions.
     */
    private boolean isRetransmissionAllowed()
    {
        return (getNumRetransmissionAttempts() > 0);
    }

    /**
     * Get the number of retransmission attempts to make.
     */
    private int getNumRetransmissionAttempts()
    {
        return SwiftConfig.getConfig(myNamespace).getNumRetransmissionAttempts();
    }

    /**
     * Get the timeout for retransmission requests, in milliseconds.
     */
    private long getRetransmissionTimeoutMs()
    {
        return SwiftConfig.getConfig(myNamespace).getRetransmissionTimeoutMs();
    }

    /**
     * Get the maximum back off multiple for retransmission requests.
     */
    private int getRetransmissionMaxBackOff()
    {
        return SwiftConfig.getConfig(myNamespace).getRetransmissionMaxBackOff();
    }

    private long getFirstRetransmissionAttemptSuppressPeriodMs()
    {
        return SwiftConfig.getConfig(myNamespace)
            .getFirstRetransmissionAttemptSuppressPeriodMs();
    }

    /**
     * Gets the threshold for the maximum gap size that we allow to be
     * recovered with retransmissions.
     */
    private long getMaxGapSizeToAllowRecovery(String namespace)
    {
        return SwiftConfig.getConfig(namespace)
            .getMaxGapSizeToAllowRecovery();
    }

    /**
     * Returns true if the given gap is larger the maximum gap size
     * that can be recovered with retransmissions. False, otherwise.
     */
    private boolean isGapExceedingMaxSizeToAllowRecovery(int gapCount)
    {
        return (myMaxGapSizeToAllowRecovery != 0
            && gapCount >= myMaxGapSizeToAllowRecovery);
    }

    /* ************************ Helper Methods *********************** */

    /**
     * Get the index into our message buffer corresponding to the given
     * sequence number.  Note that this should only be called when
     * we're currently buffering messages.
     */
    private int seqNumToIndex(int seqNum)
    {
        assert(myIsBuffering);

        // If this sequence number is lower (absolutely) than the
        // starting sequence number, then we need to "unroll" it
        // by adding SequenceNum.MAX_VALUE.
        if (seqNum < myExpectedSeqNum) {
            seqNum += SequenceNum.MAX_VALUE;
        }

        // The index is now simply the offset from the start num.
        int index = (seqNum - myExpectedSeqNum);
        assert(index >= 0);

        return index;
    }

    /**
     * Get the sequence number corresponding to the given index
     * into the message buffer.  Note that this should only be called
     * when we're currently buffering messages.
     */
    private int indexToSeqNum(int index)
    {
        assert(myIsBuffering);

        // Just add the offset to get the sequence number.
        int seqNum = index + myExpectedSeqNum;

        // If this is higher than our maximum sequence number, then
        // we wrapped sequence numbers so we should just subtract.
        if (seqNum > SequenceNum.MAX_VALUE) {
            seqNum -= SequenceNum.MAX_VALUE;
        }

        assert(seqNum > 0);  // SequenceNum.NULL
        assert(seqNum <= SequenceNum.MAX_VALUE);

        return seqNum;
    }
}
