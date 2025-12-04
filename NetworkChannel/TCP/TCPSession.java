

package johnwick771981.smart.swift;

import johnwick771981.common.net.ace.AceChannelFactory.AceChannel;
import johnwick771981.common.util.CircularList;
import johnwick771981.common.util.LogFactory;

import johnwick771981.smart.swift.stats.SwiftStatistics;

import java.io.IOException;

import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.util.Arrays;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * TCPSession represents a single TCP connection with a given peer address.
 * It is created and managed by the TCPNetworkLayer and serves as a helper
 * class to the network layer.
 */
public class TCPSession
{
    /**
     * Information about data in our outbound queue.
     */
    private class WriteInfo
    {
        /**
         * Queue into which clients place buffers to be written.
         */
        private final CircularList<ByteBuffer> myWriteQueue =
            new CircularList<>();

        /**
         * A scratch area we use for outgoing messages when we want to
         * write more than one message at a time.
         */
        private final ByteBuffer myScratch;

        /**
         * True if we partially wrote the contents of the head
         * of {@link #myWriteQueue}.  We need to keep track of this
         * so that {@link #resetPartiallySent()} works properly.
         */
        private boolean myWriteQueueHeadPartiallyWritten = false;

        WriteInfo()
        {
            myScratch = SwiftByteBufferPool.shared().getInstance(
                SwiftProperties.getTcpScratchBufferSize()
            );
            myScratch.limit(0);
        }

        /**
         * Enqueue the message on {@link #myWriteQueue} for writing.
         */
        void enqueue(ByteBuffer buf)
        {
            // If the write queue was previously empty, we update
            // myLastWriteQueueRefillTime.
            synchronized (myWriteQueue) {
                if (myWriteQueue.isEmpty()) {
                    myLastWriteQueueRefillTime = System.currentTimeMillis();
                }

                if (!buf.hasRemaining()) {
                    throw new IllegalArgumentException("Buffer was empty");
                }

                myWriteQueue.add(buf);
                setTcpSourceQueueSizeStat();
            }
        }

        /**
         * Flushes the messages present in the write queue over
         * the specified channel.
         *
         * @param aceCh       the AceChannel over which data is to be written.
         * @param currentTime the current time, in milliseconds since the epoch.
         *
         * @return true when all the messages have been flushed over the wire,
         *         false when there is still some data in the specified write queue
         *         which is yet to be flushed.
         *
         * @throws IOException in case the channel's write operation encounters
         *                     any error.
         */
        synchronized boolean flushQueue(final AceChannel aceCh,
                                        long currentTime) throws IOException
        {
            if (myWriteQueueHeadPartiallyWritten) {
                // Avoid calling flushQueueWithMultipleMessages() since
                // this can cause us to write a partial message into the
                // scratch buffer, which will break
                // resetPartiallySent().
                if (!flushQueueWithSingleMessage(aceCh, currentTime)) {
                    return false;
                }
            }
            assert !myWriteQueueHeadPartiallyWritten;

            if (myScratch.hasRemaining()) {
                // This will accumulate more messages into the scratch
                // space.
                return flushQueueWithMultipleMessages(aceCh, currentTime);
            }
            else {
                final int numMessages;
                synchronized (myWriteQueue) {
                    numMessages = myWriteQueue.size();
                }
                switch (numMessages) {
                case 0:
                    // If we have nothing to write, mark the last time "written"
                    // and return.
                    myLastWriteTime = currentTime;
                    return true;

                case 1:
                    return flushQueueWithSingleMessage(aceCh, currentTime);

                default:
                    return flushQueueWithMultipleMessages(aceCh, currentTime);
                }
            }
        }

        /**
         * Reset any partially-sent messages.
         */
        synchronized void resetPartiallySent()
        {
            synchronized (myWriteQueue) {
                if (myScratch.hasRemaining()) {
                    // Don't call reset() on myScratch, since it
                    // won't have the mark set.
                    myScratch.rewind();
                }
                else {
                    final ByteBuffer buf = myWriteQueue.peek();
                    if (buf != null) {
                        buf.reset();
                    }
                }

                myWriteQueueHeadPartiallyWritten = false;
            }
        }

        /**
         * Clear all pending messages.
         */
        synchronized void clear()
        {
            synchronized (myWriteQueue) {
                // Release all the ByteBuffers to the pool before clearing
                // the write queue.
                for (int i = 0; i < myWriteQueue.size(); i++) {
                    SwiftByteBufferPool.shared().releaseInstance(
                        myWriteQueue.get(i));
                }

                myWriteQueue.clear();
                myWriteQueueHeadPartiallyWritten = false;

                myScratch.position(0);
                myScratch.limit(0);
            }
        }

        long writeQueueMsgCount()
        {
            synchronized (myWriteQueue) {
                return myWriteQueue.size();
            }
        }

        boolean hasWriteMessages()
        {
            return writeQueueMsgCount() > 0 || myScratch.hasRemaining();
        }

        /**
         * If we have multiple messages, accumulate them into the scratch
         * space and write that out.  Keep doing this until we either
         * clear the queue or can't write any more.
         *
         * <p>We also call this when we have data in the scratch
         * space, regardless of the number of messages in the queue.
         *
         * <p>Do NOT call this if we {@link #myWriteQueueHeadPartiallyWritten}
         * is true, since that might cause us to write the tail of a message
         * into the scratch space, thereby breaking
         * {@link #resetPartiallySent()}.
         */
        private synchronized boolean flushQueueWithMultipleMessages(
            final AceChannel aceCh,
            long currentTime) throws IOException
        {
            assert !myWriteQueueHeadPartiallyWritten;

            for ( ; ; ) {

                myScratch.compact();

                ByteBuffer buf;
                synchronized (myWriteQueue) {
                    for ( ; ; )  {
                        buf = myWriteQueue.peek();
                        if (buf == null) {
                            break;
                        }
                        assert buf.hasRemaining();

                        if (buf.remaining() > myScratch.remaining()) {
                            // If the next message is so large that
                            // it couldn't fit into the scratch space,
                            // don't attempt to add it, since we
                            // don't want to accumulate partial
                            // messages in the scratch space, as this
                            // confuses resetPartiallySent().
                            break;
                        }

                        myScratch.put(buf);
                        // Release this ByteBuffer to the pool.
                        SwiftByteBufferPool.shared().releaseInstance(
                            myWriteQueue.remove());
                        setTcpSourceQueueSizeStat();
                    }
                }

                myScratch.flip();

                // At this point, we'll either have data in myScratch,
                // or myScratch will be empty and buf will be pointing
                // to a very large message.
                if (!myScratch.hasRemaining()) {
                    // It should be the case here that buf is the
                    // head of the write queue.
                    if (!writeHeadOfQueue(aceCh, currentTime, buf)) {
                        return false;
                    }
                }
                else {
                    // It's important that we do NOT hold the
                    // myWriteQueue lock here, since if write() is slow,
                    // if will prevent people from enqueueing new data for the
                    // duration.
                    if (write(aceCh, myScratch) > 0) {
                        myLastWriteTime = currentTime;
                    }

                    if (myScratch.hasRemaining()) {
                        // This means we didn't write everything out.
                        // In this case, we should stop the loop and wait for
                        // the channel to become writable again.
                        return false;
                    }
                }

                synchronized (myWriteQueue) {
                    final boolean flushed =
                        !myScratch.hasRemaining() && myWriteQueue.isEmpty();
                    if (flushed) {
                        // We've got nothing left to write, so
                        // break the loop.
                        return true;
                    }
                }
            }
        }

        /**
         * If we have a single message, try to write it out.
         */
        private synchronized boolean flushQueueWithSingleMessage(
            final AceChannel aceCh,
            long currentTime) throws IOException
        {
            final ByteBuffer buf;
            synchronized (myWriteQueue) {
                buf = myWriteQueue.peek();
            }

            return writeHeadOfQueue(aceCh, currentTime, buf);
        }

        /**
         * Write the head of the queue to the socket.
         *
         * @return true if the message was completely written out and
         *         the write queue is now empty.
         */
        private synchronized boolean writeHeadOfQueue(
            final AceChannel aceCh,
            long currentTime,
            ByteBuffer headOfQueue) throws IOException
        {
            assert headOfQueue.hasRemaining();

            // It's important that we do NOT hold the
            // myWriteQueue lock here, since if write() is slow,
            // it will prevent people from enqueueing new data for the
            // duration.
            if (write(aceCh, headOfQueue) > 0) {
                myLastWriteTime = currentTime;

                synchronized (myWriteQueue) {
                    if (headOfQueue.hasRemaining()) {
                        myWriteQueueHeadPartiallyWritten = true;
                        return false;
                    }
                    else {
                        // Release this ByteBuffer to pool.
                        myWriteQueueHeadPartiallyWritten = false;
                        SwiftByteBufferPool.shared().releaseInstance(
                            myWriteQueue.remove());
                        setTcpSourceQueueSizeStat();
                        return myWriteQueue.isEmpty();
                    }
                }
            }
            else {
                return false;
            }
        }

        /**
         * Write data to the given AceChannel.
         *
         * @param aceCh aceChannel to which the data will be written
         * @param buf   data to be written
         *
         * @return number of bytes written
         * @throws IOException
         */
        private synchronized long write(final AceChannel aceCh,
                                        final ByteBuffer buf)
            throws IOException
        {
            final long bytesWritten = aceCh.write(buf);

            if (bytesWritten > 0) {

                // XXX Because we combine messages together, these
                // stats might be misleading.
                mySwiftStatistics.updateTcpSourceStats(
                    myPeerClientId,
                    1,
                    bytesWritten);
            }

            return bytesWritten;
        }
    }

    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(TCPSession.class);

    private static final int MAX_WRITE_QUEUE_MSG_COUNT = 100000;

    private static final byte MSG_TYPE_CONNECT     = 'C';
    private static final byte MSG_TYPE_CONNECT_ACK = 'A';
    private static final byte MSG_TYPE_DATA        = 'D';
    private static final byte MSG_TYPE_HEARTBEAT   = 'H';

    /**
     * Current session state.
     */
    private SessionState mySessionState;

    /**
     * TCPNetworkLayer managing this session.
     */
    private final TCPNetworkLayer myNetworkLayer;

    /**
     * Data messages to be written out.
     */
    private WriteInfo myDataMsgsWriteInfo = new WriteInfo();

    /**
     * Handshake messages to be written out.  This is separate
     * from {@link #myDataMsgsWriteInfo} in order to prioritize differently.
     */
    private final WriteInfo myHandshakeMsgsWriteInfo =
        new WriteInfo();

    /**
     * Most recent time when a message was written on the channel
     * corresponding to this session. We use this to detect write timeouts
     * for this session.
     */
    private long myLastWriteTime;

    /**
     * Most recent time when a message was put in empty write queue.
     */
    private long myLastWriteQueueRefillTime;

    /**
     * Most recent connect attempt time. We use this to check connect
     * timeout for this session.
     */
    private long myLastConnectAttemptTime;

    /**
     * Counter for the number of reconnect attempts made with the remote
     * peer so far. We use this number to linearly scale connect retries
     * in case of a connection failure.
     */
    private int myReconnectAttemptNum = 0;

    /**
     * ByteBuffer for reading the size of a received message.
     */
    private final ByteBuffer mySizeBuffer = ByteBuffer.allocate(4);

    /**
     * ByteBuffer for holding data read from the SocketChannel
     * corresponding to this session.
     */
    private final ByteBuffer myRecvBuffer =
        ByteBuffer.allocateDirect(SwiftProperties.getTcpSessionReceiveBufferSize());

    /**
     * The number of meaningful bytes we desire to accumulate in
     * {@link #myMsgBuffer}.
     */
    private int myMsgBufferLength = 0;

    /**
     * ByteBuffer used to hold one complete message.
     */
    private ByteBuffer myMsgBuffer;

    /**
     * A reusable buffer, often pointed to by {@link #myMsgBuffer}.
     */
    private final ByteBuffer myReusableMsgBuffer =
        ByteBuffer.allocate(SwiftProperties.getTcpSessionReceiveBufferSize());

    /**
     * ClientId of this session's remote peer.
     */
    private ClientId myPeerClientId;

    /**
     * AceChannel attached to this session.
     */
    private AceChannel myAceChannel;

    /**
     * SelectionKey attached to this session.
     */
    private SelectionKey mySelectionKey;

    /**
     * Last time this TCPSession received heartbeat from the remote peer.
     * We use this to detect any heartbeat timeouts with the remote peer
     * and to clear off any bad connection state.
     */
    private long myLastHbReceivedTime;

    /**
     * SwiftStatistics instance to collect Swift related stats.
     */
    private final SwiftStatistics mySwiftStatistics;

    /**
     * Whether we warned when we crossed {@link #MAX_WRITE_QUEUE_MSG_COUNT}.
     */
    private volatile boolean myWarnedAboutMsgCount = false;

    /**
     * Flag indicating whether there are some messages pending to be flushed.
     */
    private volatile boolean myIsFlushPending = false;

    /**
     * Enumeration of the possible states of a TCPSession.
     */
    private enum SessionState
    {
        /**
         * State to indicate that this session is being setup.
         */
        OPEN,

        /**
         * State indicating that this session is in the process
         * of establishing a connection with the remote peer.
         */
        CONNECTING,

        /**
         * State indicating that this session has established
         * a connection with the remote peer and the handshake
         * is now in progress.
         */
        HANDSHAKING,

        /**
         * State indicating that this session has finished its
         * handshake and is now active for communication.
         */
        ACTIVE,

        /**
         * State indicating that this session is being closed.
         */
        CLOSING
    }

    /**
     * Constructor.
     *
     * @param networkImpl TCPNetworkLayer managing this session.
     */
    public TCPSession(TCPNetworkLayer networkImpl)
    {
        myNetworkLayer = networkImpl;

        mySwiftStatistics =
            SwiftStatistics.getInstance(myNetworkLayer.getClientId());

        setOpen();
    }

    /**
     * Constructor.
     *
     * @param networkImpl TCPNetworkLayer managing this session.
     * @param peerClientId The remote peer's ClientId.
     */
    public TCPSession(TCPNetworkLayer networkImpl, ClientId peerClientId)
    {
        this(networkImpl);

        myPeerClientId = peerClientId;
        setConnecting();
    }

    /**
     * Forcefully closes this session.
     */
    public void close()
    {
        setClosing();
        myNetworkLayer.disconnect(this);
    }

    /**
     * Returns the ClientId of this session's remote peer.
     */
    public ClientId getPeerClientId()
    {
        return myPeerClientId;
    }

    /**
     * Gets the SelectionKey corresponding to this session.
     */
    public SelectionKey getSelectionKey()
    {
        return mySelectionKey;
    }

    /**
     * Sets the selectionKey for this session.
     *
     * @param key the specified SelectionKey
     */
    public void setSelectionKey(SelectionKey key)
    {
        assert key != null;
        mySelectionKey = key;
        myNetworkLayer.wakeupSelector();
    }

    /**
     * Gets the AceChannel corresponding to this session.
     *
     * @return an AceChannel
     */
    public AceChannel getAceChannel()
    {
        return myAceChannel;
    }

    /**
     * Sets the AceChannel for this session.
     *
     * @param aceChannel the specified AceChannel
     */
    public void setAceChannel(AceChannel aceChannel)
    {
        myAceChannel = aceChannel;
    }

    /**
     * Sends the data message to the peer.
     *
     * @param msg The message to be sent.
     */
    public void send(ByteBuffer msg)
    {
        //
        // Since we are not buffering messages at NetworkLayer, we directly
        // add messages to the write queue in order to minimize the head
        // loss.
        //
        msg.put(msg.position() + 4, MSG_TYPE_DATA);
        msg.reset();
        addToWriteQueue(myDataMsgsWriteInfo, msg);
    }

    /**
     * Sends a heartbeat message to the remote peer.
     */
    public void sendHeartbeat()
    {
        // Do not send heartbeats if the session is not active yet.
        if (mySessionState != SessionState.ACTIVE) {
            return;
        }

        int msgSize = 4 + 1;   // Message size field + message type.

        ByteBuffer buf = SwiftByteBufferPool.shared().getInstance(msgSize);

        buf.putInt(1);          // Message has only type byte in it.
        buf.put(MSG_TYPE_HEARTBEAT);
        buf.flip();

        // Mark this buffer's position so that it can be reset in case
        // the buffer is written partially over the SocketChannel.
        buf.mark();

        // Note that adding heartbeat message to the handshake queue
        // can cause it to be written after a message from data queue
        // is partially written and thus corrupt the message stream.
        // So, we add this to the date message queue for now but may
        // want to improve this in future.
        addToWriteQueue(myDataMsgsWriteInfo, buf);
    }

    /**
     * Reads a sequence of bytes from the specified AceChannel.
     *
     * @param aceCh The specified ACE channel to read from.
     * @param currentTime The current time, in milliseconds since the epoch.
     * @throws IOException In case of any error while reading.
     */
    public void read(final AceChannel aceCh, long currentTime)
        throws IOException
    {
        int ret;

        myRecvBuffer.clear();

        // Read data from channel into myRecvBuffer.
        do {
            ret = aceCh.read(myRecvBuffer);

            if (ret == -1) {
                throw new IOException("Encountered end of stream.");
            }
        } while (ret > 0);

        // Flip the myRecvBuffer i.e. set the buffer's limit to
        // current size and current position to zero so that we can
        // read messages from it.
        myRecvBuffer.flip();

        // We now extract individual messages from the read byte sequence.
        while (true) {
            if (myMsgBuffer == null) {
                // Read the size of the message into size buffer.
                if (readUntilFull(myRecvBuffer, mySizeBuffer, 4)) {
                    mySizeBuffer.flip();

                    // Find a buffer of appropriate size to extract one
                    // message.
                    myMsgBufferLength = mySizeBuffer.getInt();

                    // Abort if we read a corrupted message.
                    if (myMsgBufferLength < 0) {
                        throw new RuntimeException(
                            "Received a negative length (" + myMsgBufferLength
                            + ") message from "
                            + ((myPeerClientId != null) ? myPeerClientId : "unknown peer")
                            + " running at "
                            + aceCh.getRemoteSocketAddress()
                            + ". Received message details: " + myRecvBuffer
                            + ", message type byte: "
                            + (myRecvBuffer.hasRemaining() ? myRecvBuffer.get() : " NA")
                            + ", size buffer: " + mySizeBuffer
                            + " - " + Arrays.toString(mySizeBuffer.array())
                            + ", session state: " + mySessionState
                        );
                    }

                    if (myMsgBufferLength <= myReusableMsgBuffer.remaining()) {
                        myMsgBuffer = myReusableMsgBuffer;
                    }
                    else {
                        myMsgBuffer = SwiftByteBufferPool.shared().getInstance(myMsgBufferLength);
                    }
                    mySizeBuffer.clear();
                }
                else {
                    // End of currently available messages.
                    break;
                }
            }

            if (myMsgBuffer != null) {

                //
                // Note that myMsgBuffer is used to hold one complete message
                // and its possible that it has a partial message from previous
                // read call. So we assert that the current position of
                // myMsgBuffer is lower than the actual message size that we
                // will read. This is especially important to avoid corruption
                // in cases where we use the myReusableMsgBuffer to read all
                // messages.
                //
                if (myMsgBuffer.position() > myMsgBufferLength) {

                    //
                    // This should never happen ideally. If this happens,
                    // it indicates that the position of myMsgBuffer is
                    // not correctly set and this may cause corruption.
                    // So, we terminate here to avoid any such corruption.
                    //
                    throw new RuntimeException(
                        "Cannot read a message of length "
                        + myMsgBufferLength + " from "
                        + ((myPeerClientId != null) ? myPeerClientId : "unknown peer")
                        + " running at " + aceCh.getRemoteSocketAddress()
                        + " into a buffer whose position is not correctly set."
                    );
                }

                //
                // Now extract the actual message bytes into the message buffer
                // until it is full which means we have read one complete
                // message.
                //
                if (readUntilFull(myRecvBuffer, myMsgBuffer, myMsgBufferLength)) {
                    myMsgBuffer.flip();

                    if (myMsgBuffer == myReusableMsgBuffer) {
                        handleMessageReceived(myReusableMsgBuffer, currentTime);
                        myReusableMsgBuffer.clear();
                    }
                    else {
                        handleMessageReceived(myMsgBuffer, currentTime);
                        SwiftByteBufferPool.shared().releaseInstance(myMsgBuffer);
                    }

                    // Reset the message buffer to null to repeat the
                    // cycle for the next message.
                    myMsgBuffer = null;
                }
                else {
                    // This means we currently haven't read all the bytes
                    // of one message and myMsgBuffer currently holds a
                    // partially received message. This will perhaps be
                    // completed in the next call to read.
                    break;
                }
            }
        }
    }

    /**
     * Flushes any messages present in write queues over the specified channel.
     *
     * @param aceCh the AceChannel over which data is to be written.
     * @param currentTime the current time, in milliseconds since the epoch.
     * @return true when data message queue is completely flushed
     *         over the wire, false otherwise.
     * @throws IOException in case any error occurs while writing over the
     *                     specified channel.
     */
    public boolean flush(final AceChannel aceCh, long currentTime)
        throws IOException
    {
        myIsFlushPending = false;

        if (!myHandshakeMsgsWriteInfo.flushQueue(aceCh, currentTime))
        {
            // Return false so that we try to flush handshakes again.
            return false;
        }
        else {
            return myDataMsgsWriteInfo.flushQueue(aceCh, currentTime);
        }
    }

    /**
     * Checks the current state of the session to see if either
     * the connect attempt or the write attempt has timed out.
     *
     *  @param currentTime The current time, in milliseconds since the epoch.
     */
    public void checkForTimeout(long currentTime)
    {
        switch (mySessionState) {
        case CONNECTING:
            if ((SwiftProperties.getTcpConnectTimeoutMs() > 0)
                && ((currentTime - myLastConnectAttemptTime) >
                SwiftProperties.getTcpConnectTimeoutMs()))
            {
                LOG.warning("Connect attempts to peer " + myPeerClientId
                            + " timed out. Giving up connection attempt after "
                            + SwiftProperties.getTcpConnectTimeoutMs() + " ms");

                // Permanently close the connection, if we're allowing
                // connect timeouts.
                close();
            }

            //
            // Every time we make a reconnect attempt to our peer, we
            // increase the reconnect attempt interval so that we "back off"
            // on these attempts in case we are unable to connect.
            //
            long reconnectInterval =
                SwiftProperties.getTcpReconnectAttemptInterval();

            int maxBackOff = SwiftProperties.getReconnectAttemptMaxBackOff();

            if ((maxBackOff > 0) && (myReconnectAttemptNum > 0)) {
                reconnectInterval *=
                    Math.min(maxBackOff, myReconnectAttemptNum);
            }

            if ((currentTime - myLastConnectAttemptTime) > reconnectInterval) {
                myLastConnectAttemptTime = currentTime;
                myNetworkLayer.connect(this);
                myReconnectAttemptNum++;
            }
            break;

        case ACTIVE:
            //
            // It is possible that this session is mostly in use as
            // a read-only session and the channel doesn't have anything to
            // write. In that case, we ignore any time outs and simply return.
            //
            if (myDataMsgsWriteInfo.writeQueueMsgCount() == 0) {
                return;
            }

            //
            // If the write queue is holding some messages and the channel
            // hasn't become writable for more than specified timeout period,
            // we disconnect this session and connect back.
            //
            long timeReference =
                myLastWriteTime > myLastWriteQueueRefillTime ?
                    myLastWriteTime : myLastWriteQueueRefillTime;

            if ((currentTime - timeReference) >
                SwiftProperties.getTcpWriteTimeoutMs())
            {
                LOG.warning("Write attempt to " + myPeerClientId
                            + " has timed out."
                            + " Current size of the write queue: "
                            +  myDataMsgsWriteInfo.writeQueueMsgCount()
                            + " messages.");

                // This connection would be re-opened if the user wants
                // to reconnect in the event of connection failure.
                myNetworkLayer.disconnect(this);
            }
        }

        final long hbTimeout = SwiftProperties.getTcpHeartbeatTimeoutMs();

        // Check if the TCP heartbeats from remote peer have timed out.
        // We want to check for heartbeat timeout irrespective of the
        // session state (not just ACTIVE).
        if ((hbTimeout > 0) && ((currentTime - myLastHbReceivedTime) > hbTimeout)) {

            LOG.warning("TCP heartbeats with peer " + myPeerClientId
                        + " have timed out. Trying to reinitialize the"
                        + " connection to this peer.");

            // This connection would be re-opened based on the reference
            // count and the direction of connection initiation.
            myNetworkLayer.disconnect(this);
        }
    }

    /**
     * Performs initializations required once the connection with
     * the remote peer is established.
     */
    public void sessionConnected()
    {
        long currentTime = System.currentTimeMillis();
        myLastWriteTime = currentTime;
        myLastHbReceivedTime = currentTime;

        if (mySessionState == SessionState.CONNECTING) {
            initiateHandshaking();
        }
    }

    /**
     * Performs clean up if the reference count for this session drops
     * to zero, otherwise attempts to reconnect back.
     */
    public void sessionDisconnected()
    {
        if (mySessionState == SessionState.CLOSING) {
            // If we are in the closing state, we can simply dump
            // this session.
            myNetworkLayer.removeSession(this);
            return;
        }

        if (myNetworkLayer.shouldInitiateConnection(myPeerClientId)) {

            // Since the reference count is not zero, we require this
            // connection. We set our state to indicate this and try to
            // reconnect.
            setOpen();
            setConnecting();

            // Clear any partially received messages so that we don't
            // corrupt our received data stream on reconnecting back.
            mySizeBuffer.clear();
            myMsgBuffer = null;
            myReusableMsgBuffer.clear();

            // Reset any partially sent messages so that we resend them
            // on reconnecting back.
            myDataMsgsWriteInfo.resetPartiallySent();

            // We clear any unsent handshake messages. New handshake
            // messages will be sent when we reconnect back.
            myHandshakeMsgsWriteInfo.clear();

            if (myReconnectAttemptNum == 0) {
                //
                // If this is the first time we got disconnected, we try
                // reconnecting immediately. This helps to restore connection
                // if this disconnect was due to some sort of momentary
                // network glitch.
                //
                LOG.info("Trying to re-open connection with peer "
                         + myPeerClientId);

                myReconnectAttemptNum++;
                myNetworkLayer.connect(this);
            }
            else {
                //
                // If we get here, it means that we could not establish a
                // ACTIVE session in our previous attempt. In such cases,
                // we want NetworkLayer to back off our connection attempts.
                // Note that we inform upper layers of this connection
                // failure only once since doing so multiple times is
                // unnecessary.
                //
                LOG.info(
                    "Could not establish an active session with peer "
                    + myPeerClientId
                    + ", will try connecting at back off."
                );

                myNetworkLayer.handleConnectionFailure(
                    this, (myReconnectAttemptNum == 1)
                );
            }
        }
        else {

            if (LOG.isLoggable(Level.FINEST)) {
                LOG.log(Level.FINEST,
                        "Connection to peer " + myPeerClientId + " closed."
                        + "  No input channels require this connection,"
                        + " so not reconnecting.");
            }

            setClosing();
            myNetworkLayer.removeSession(this);
        }
    }

    /**
     * Returns a flag indicating whether we should retry connecting this
     * session.
     */
    public boolean shouldRetryConnect()
    {
        return mySessionState == SessionState.CONNECTING;
    }

    /**
     * Returns true if there are some messages enqueued to this session
     * that are pending to be flushed.
     */
    public boolean isFlushPending()
    {
        return myIsFlushPending;
    }

    /**
     * Returns the current size of data message queue of this TCPSession.
     */
    public long getDataMsgQueueSize()
    {
        return myDataMsgsWriteInfo.writeQueueMsgCount();
    }

    /**
     * Returns true if the session write queues have pending messages.
     */
    public boolean hasWriteMessages()
    {
        return myDataMsgsWriteInfo.hasWriteMessages() ||
               myHandshakeMsgsWriteInfo.hasWriteMessages() ||
               myIsFlushPending;
    }

    /**
     * Handles a received message.
     *
     * @param msg The received message.
     * @param currentTime The current time, in milliseconds since the epoch.
     */
    private void handleMessageReceived(ByteBuffer msg, long currentTime)
    {
        try {
            switch (msg.get()) {
            case MSG_TYPE_DATA:
                handleDataMessage(msg);
                break;

            case MSG_TYPE_HEARTBEAT:
                handleHeartbeatMessage(currentTime);
                break;

            case MSG_TYPE_CONNECT:
                handleConnectMessage(msg);
                break;

            case MSG_TYPE_CONNECT_ACK:
                handleConnectAckMessage();
                break;

            default:
                throw new IllegalArgumentException(
                    "Received a message with invalid header.");
            }

            if (myPeerClientId != null) {
                mySwiftStatistics.updateTcpReceiverStats(myPeerClientId,
                                                         msg.limit());
            }
        }
        catch (IllegalStateException e) {
            LOG.log(
                Level.WARNING,
                "Exception encountered while receiving TCP message from peer "
                + myPeerClientId,
                e
            );

            myNetworkLayer.disconnect(this);
        }
        catch (IllegalArgumentException e) {
            LOG.log(
                Level.WARNING,
                "Exception encountered while receiving TCP message from peer "
                + myPeerClientId,
                e
            );

            myNetworkLayer.disconnect(this);
        }
    }

    /**
     * Handles a TCP CONNECT message.
     *
     * @param msg The received TCP CONNECT message.
     */
    private void handleConnectMessage(ByteBuffer msg)
    {
        synchronized (myNetworkLayer) {

            if (mySessionState == SessionState.CLOSING) {
                // If this session is waiting to be closed, then
                // we do not need to process this message.
                return;
            }

            if (mySessionState == SessionState.ACTIVE) {
                throw new IllegalStateException(
                    "Received CONNECT message over TCPSession whose state "
                    + "was already ACTIVE.");
            }

            // We need to read the ClientId of the client that connected
            // to us because we need the port of its TCP listener, not the
            // port used to open the connection to our listener.
            myPeerClientId = readConnect(msg);

            // Close any connections from ourselves.
            if (myPeerClientId.equals(myNetworkLayer.getClientId())) {
                setClosing();
                myNetworkLayer.disconnect(this);
                return;
            }

            //
            // Now, we need to check if we're currently
            // connecting to this same peer in order to
            // avoid having two redundant TCP connections
            // which will mess things up.
            //
            TCPSession existingSession =
                myNetworkLayer.getSession(myPeerClientId);

            if (existingSession == this) {
                throw new IllegalStateException(
                    "Received CONNECT on a duplicate "
                    + "ACTIVE acceptor-side session");
            }

            // If there is currently no session available, that means
            // this session has to be activated.
            if (existingSession == null) {
                sendConnectAck();
                myNetworkLayer.addSession(myPeerClientId, this);
                setActive();

                LOG.info("Accepted a connection from " + myPeerClientId
                         + " and added a new TCPSession.");
                return;
            }

            switch (existingSession.mySessionState) {
            case CLOSING:
                // If there is already a session but it's dead, we
                // need to exchange ourselves with it.
                sendConnectAck();
                usurpSession(existingSession);
                setActive();
                break;

            case CONNECTING:
            case HANDSHAKING:
                //
                // If we get here, it means that either we are also trying to
                // connect to this remote peer or we already had connected to it
                // and are waiting for acknowledgement from the other end.
                // Since we currently want to have only one TCP connection with our
                // peer, we close one of the two connections based on the
                // lexicographic comparison of the our address:port with that of
                // the peer.
                //
                ClientId myClientId = myNetworkLayer.getClientId();

                if (myPeerClientId.toString().compareTo(myClientId.toString()) <= 0) {
                    sendConnectAck();

                    // If we don't have priority, we'll have to replace the
                    // session currently in our records with this new one.
                    // We also need to transfer any existing references to
                    // this new session.
                    LOG.info("Detected another TCP session connecting to peer "
                             + myPeerClientId + ". Closing the other "
                             + "session in favor of this session.");
                    usurpSession(existingSession);

                    setActive();
                }
                else {
                    // The remote peer will call disconnect(existingSession);
                    // so we don't need to do anything here.
                    LOG.info("Detected another TCP session connecting to peer "
                             + myPeerClientId + ". Closing this session in "
                             + "favor of the other session.");
                    setClosing();
                }

                break;

            case ACTIVE:
                //
                // If we get here, it means that we already have an active
                // connection with our peer. Also, the peer would most likely
                // have ended up in one of the above cases and would terminate
                // this connection as part of usurpSession(existingSession).
                //
                setClosing();
                break;

            default:
                throw new IllegalStateException("Unknown Session state "
                    + existingSession.mySessionState);
            }
        }
    }

    /**
     * Replaces the existing session for a given peer with this session.
     *
     * @param existingSession The existing session to be replaced.
     */
    private void usurpSession(TCPSession existingSession)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Usurping the existing session for "
                    + existingSession.getPeerClientId());
        }

        // Close the older existingSession and register this
        // session with the NetworkLayer.
        existingSession.close();

        //
        // We try to retain the messages added to the existingSession
        // so that when we usurp, we don't lose any messages.
        //
        if (existingSession.myDataMsgsWriteInfo.writeQueueMsgCount() > 0) {

            // Assert that this session does not have any messages
            // in its myDataMsgsWriteInfo.
            assert myDataMsgsWriteInfo.writeQueueMsgCount() == 0;

            myDataMsgsWriteInfo = existingSession.myDataMsgsWriteInfo;
            myDataMsgsWriteInfo.resetPartiallySent();

            long currentTime = System.currentTimeMillis();

            // We don't want to trigger write timeout or heartbeat timeout
            // in this case.
            myLastWriteTime = currentTime;
            myLastHbReceivedTime = currentTime;

            myNetworkLayer.wakeupSelector();
        }

        myNetworkLayer.addSession(myPeerClientId, this);
    }

    /**
     * Handles a TCP CONNECT_ACK message.
     */
    private void handleConnectAckMessage()
    {
        synchronized (myNetworkLayer) {

            if (mySessionState == SessionState.CLOSING) {
                // If this session is waiting to be closed, then
                // we do not need to process this message.
                return;
            }

            if (mySessionState != SessionState.HANDSHAKING) {
                throw new IllegalStateException(
                    "Received a CONNECT_ACK message over"
                    + " a TCPSession whose state was "
                    + mySessionState
                    + " instead of HANDSHAKING."
                );
            }

            setActive();
        }
    }

    /**
     * Handle the heartbeat message received from remote peer.
     *
     * @param currentTime The current time, in milliseconds since the epoch.
     */
    private void handleHeartbeatMessage(long currentTime)
    {
        myLastHbReceivedTime = currentTime;
    }

    /**
     * Handles a received data message and passes it to upper layers.
     *
     * @param msg The data message to be received.
     */
    private void handleDataMessage(ByteBuffer msg)
    {
        if ((mySessionState == SessionState.ACTIVE) && (msg != null)) {

            // Send the authenticated user only on the server side.
            boolean received =
                myAceChannel.getIsServer() ?
                myNetworkLayer.receive(msg, myAceChannel.getAuthenticatedClientUserName()) :
                myNetworkLayer.receive(msg);

            if (!received) {
                mySwiftStatistics.incrementNoTopicMessagesReceived(
                    myPeerClientId.getAddr(), true);
                return;
            }
        }
        else {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Received data message from " + myPeerClientId
                        + " on an inactive session.");
            }
        }
    }

    /**
     * Sends a TCP CONNECT message on this session.
     */
    private void sendConnect()
    {
        int clientIdLength = myNetworkLayer.getClientId().getSerializedLength();
        int msgSize = 4 + // msg length
                      1 + // msg type byte
                      clientIdLength;

        ByteBuffer buf = SwiftByteBufferPool.shared().getInstance(msgSize);
        buf.putInt(1 + clientIdLength);
        buf.put(MSG_TYPE_CONNECT);
        myNetworkLayer.getClientId().write(buf);
        buf.flip();

        addToWriteQueue(myHandshakeMsgsWriteInfo, buf);
    }

    /**
     * Reads a TCP CONNECT message out of specified buffer.
     *
     * @param buf Contains the connect message.
     * @return The InetSocketAddress stored inside the connect message.
     */
    private ClientId readConnect(ByteBuffer buf)
    {
        ClientId id = ClientId.read(buf);

        if (id == null) {
            throw new IllegalArgumentException("Invalid CONNECT message.");
        }

        return id;
    }

    /**
     * Sends a TCP connection acknowledgement for this session.
     */
    private void sendConnectAck()
    {
        ByteBuffer buf = SwiftByteBufferPool.shared().getInstance(5);
        buf.putInt(1);
        buf.put(MSG_TYPE_CONNECT_ACK);
        buf.flip();

        addToWriteQueue(myHandshakeMsgsWriteInfo, buf);
    }

    /**
     * Adds the given message to the specified write queue. The message
     * is written over the wire when the channel becomes writable.
     *
     * @param info The queue to which the message is to be added.
     * @param msg The message to be added.
     */
    private void addToWriteQueue(WriteInfo info, ByteBuffer msg)
    {
        // Add this to the write queue so that the message
        // will be sent when the channel is flushed
        // (when the channel gets ready to write during
        // the next select operation)
        //
        info.enqueue(msg);
        //
        // Set myIsFlushPending to indicate that there are some messages
        // pending to be flushed. This helps to avoid a race condition
        // where OP_WRITE on a SelectionKey is wrongly disabled as part
        // of TCPNetworkLayer#write() when a message is enqueued to the
        // corresponding TCPSession after TCPSession#flush() is invoked.
        // Please refer http://desflow/Q/Prop/38371 for more details.
        //
        myIsFlushPending = true;
        myNetworkLayer.wakeupSelector();

        if (myWarnedAboutMsgCount) {
            // Tell when we drop to this amount.
            final int threshold = MAX_WRITE_QUEUE_MSG_COUNT / 2;

            if (myDataMsgsWriteInfo.writeQueueMsgCount() <= threshold) {
                LOG.info("TCP write queue with peer " + myPeerClientId
                         +  " down to "
                         + myDataMsgsWriteInfo.writeQueueMsgCount() + " messages.");
                myWarnedAboutMsgCount = false;
            }
        }
        else {
            if (myDataMsgsWriteInfo.writeQueueMsgCount() > MAX_WRITE_QUEUE_MSG_COUNT) {

                LOG.warning("TCP write queue with peer " + myPeerClientId
                            +  " overflowed, current write queue size: "
                            + myDataMsgsWriteInfo.writeQueueMsgCount() + " messages.");
                myWarnedAboutMsgCount = true;
            }
        }
    }

    /**
     * Reads out bytes from source buffer into the destination buffer until it
     * contains at least the given number of bytes.
     *
     * @param src  The source buffer from which data is to be read.
     * @param dest The destination buffer into which data is to be read.
     * @param size The desired size of the destination buffer.
     *
     * @return true when destination buffer is full after reading the data,
     *         false when the it is not full indicating that the expected
     *         number of bytes couldn't be read.
     */
    private static boolean readUntilFull(ByteBuffer src,
                                         ByteBuffer dest,
                                         int size)
    {
        // Variable to hold source buffer's original limit.
        int srcEnd = src.limit();

        // The number of additional bytes we need to insert.
        final int need = size - dest.position();
        assert need <= dest.remaining();

        if (src.remaining() > need) {
            // If the source has more bytes than that can be copied into the
            // destination buffer and we try to read from it, we will see
            // BufferOverflowException. To avoid this, we modify the source
            // buffer's limit temporarily and reset it back to original value
            // once the data has been read.
            src.limit(src.position() + need);
        }

        // Now copy the data from source buffer to destination buffer.
        dest.put(src);

        // Reset the source buffer's limit to original value.
        src.limit(srcEnd);

        return dest.position() == size;
    }

    /**
     * Sets the state of the session to SessionState.OPEN.
     */
    private void setOpen()
    {
        mySessionState = SessionState.OPEN;
        myLastHbReceivedTime = System.currentTimeMillis();
    }

    /**
     * Sets the session state to indicate that session is in the
     * process of establishing a connection with the remote peer.
     */
    private void setConnecting()
    {
        if (mySessionState == SessionState.OPEN) {
            mySessionState = SessionState.CONNECTING;
            myLastConnectAttemptTime = System.currentTimeMillis();
        }
    }

    /**
     * Sets the session state to indicate that it is in HANDSHAKING
     * state and sends a connect message to the remote peer.
     */
    private void initiateHandshaking()
    {
        if (mySessionState != SessionState.CONNECTING) {
            // If we were not in the process of establishing a connection,
            // that means that our connection attempt was canceled.
            // We can just close this Session in that case.

            myNetworkLayer.disconnect(this);
            return;
        }

        // Close any connections from ourselves.
        if (myPeerClientId.equals(myNetworkLayer.getClientId())) {
            myNetworkLayer.disconnect(this);
            return;
        }

        mySessionState = SessionState.HANDSHAKING;

        // If this is a proper connection, we need to write out
        // an initial message that notifies the remote acceptor
        // of our ClientId.
        sendConnect();
    }

    /**
     * Set the session state to indicate that it is now ACTIVE.
     */
    private void setActive()
    {
        mySessionState = SessionState.ACTIVE;

        // Reset the reconnect attempt count as we are
        // successfully connected.
        myReconnectAttemptNum = 0;
    }

    /**
     * Sets the state of this session to indicate that it can be closed.
     */
    public void setClosing()
    {
        mySessionState = SessionState.CLOSING;
    }

    /**
     * Records the source queue size related stat.
     */
    private void setTcpSourceQueueSizeStat()
    {
        mySwiftStatistics.updateTcpSourceQueueSize(myPeerClientId,
                                                   myDataMsgsWriteInfo.writeQueueMsgCount());
    }
}
