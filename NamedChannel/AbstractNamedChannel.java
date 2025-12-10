
package johnwick771981.smart.swift;

import static johnwick771981.smart.swift.NamedChannelDatabase.TransportType.TCP;

import johnwick771981.common.util.LogFactory;

import johnwick771981.smart.swift.NamedChannelDatabase.TransportType;

import java.util.ArrayDeque;
import java.util.TimerTask;
import java.util.logging.Logger;

/**
 * AbstractNamedChannel implements a few features common to all
 * NamedChannels.
 */
public abstract class AbstractNamedChannel implements NamedChannel
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(AbstractNamedChannel.class);

    /**
     * The maximum number of elements that we will try to flush
     * in any one go.  We limit this so that we don't allow flushing
     * to monopolize the thread for an extended period of time.
     */
    private static final int MAX_MESSAGES_PER_FLUSH =
        SwiftProperties.getMaxMessagesPerFlush();

    /**
     * Maximum number of bytes that can be buffered on all the named channels
     * before the channels are started. We drop the messages if this limit
     * crosses.
     */
    private static final int MAX_CHANNEL_BUFFER_SIZE =
        SwiftProperties.getMaxAllowedChannelBufferSize();

    /**
     * The total amount of bytes in the enqueued messages in the buffer.
     * See getMessageSize to see what types of messages are accounted for
     * in this total.
     */
    private static int ourTotalBufferedMessageSize = 0;

    /**
     * EventDispatcher that is used to schedule the received messages.
     */
    private final EventDispatcher myDispatcher;

    /**
     *  The ClientId of the SwiftClient using this channel.
     */
    private final ClientId myClientId;

    /**
     * The namespace corresponding to this channel.
     */
    private final String myNamespace;

    /**
     * Registry which maintains the mapping from NetworkChannel to the
     * corresponding NamedChannel which is registered to receive messages
     * arrived on that NetworkChannel.
     */
    private final ReceivingChannelRegistry myReceivingChannelRegistry;

    /**
     * The default transport used for sending/receiving messages on
     * this channel.
     */
    private TransportType myTransportType;

    /**
     * Underlying TCPNetworkChannel used for TCP communication.
     */
    private TCPNetworkChannel myTcpNetworkChannel;

    /**
     * Underlying MulticastNetworkChannel used for multicast communication.
     */
    private MulticastNetworkChannel myMcastNetworkChannel;

    /**
     * The ChannelId associated with this channel.
     */
    private ChannelId myChannelId;

    /**
     * Flag indicating if this channel is started and ready for communication.
     */
    private boolean myIsStarted;

    /**
     * Flag indicating if this channel is currently buffering the messages
     * sent over it.
     */
    private boolean myIsBuffering = true;

    /**
     * Flag indicating if this channel is currently in the middle of
     * flushing buffered messages.
     */
    private boolean myIsFlushing = false;

    /**
     * The flusher instance to which flush related notifications are
     * to be delivered.
     */
    private Flusher myFlusher = null;

    /**
     * TimerTask used to notify flush failure in case flushing is not done
     * even after the timeout.
     */
    private TimerTask myFlushTimeoutTask = null;

    /**
     * Queue used to store messages while this channel is buffering.
     */
    private final ArrayDeque<SwiftMessage> mySendBuffer = new ArrayDeque<>();

    /**
     * Flag indicating if the default transport type for this channel
     * is configured to be TCP or not.
     */
    private boolean myIsDefaultTransportTCP;

    /**
     * Flag indicating whether we logged a warning when the maximum allowed
     * buffer size limit was crossed.
     */
    private boolean myHasWarnedAboutBufferSizeLimit = false;

    /**
     * Runnable to flush out all the messages buffered in SendBuffer.
     * Note that if we cannot flush all the messages in the SendBuffer
     * at one go, we run the same task again after a while and try
     * to send in multiple attempts.
     */
    private class FlusherTask implements Runnable
    {
        @Override
        public void run()
        {
            //
            // It is possible that this channel has been stopped after
            // this FlusherTask was scheduled. In that case, we do not
            // actually need to flush. So, we just notify the upper
            // layers and return.
            //
            if (!isStarted() || flushNow()) {
                myIsBuffering = false;
                myIsFlushing = false;
                notifyFlushDone(true);
            }
            else {
                // Try again a little later.
                myIsFlushing = true;
                getDispatcher().putRunnable(this);
            }
        }
    }

    /**
     * Constructor.
     *
     * @param namespace The namespace corresponding to this channel.
     * @param tcpNetworkChannel Underlying NetworkChannel to be used for TCP
     *                          communication.
     * @param mcastNetworkChannel Underlying NetworkChannel to be used for
     *                            multicast communication.
     * @param eventDispatcher EventDispatcher instance used by this channel.
     * @param receivingChannelRegistry The ReceivingChannelRegistry which is
     *                                 used to maintain a mapping from the
     *                                 NetworkChannel to NamedChannel.
     * @param clientId The ClientId of the SwiftClient using this channel.
     */
    protected AbstractNamedChannel(String namespace,
                                   TCPNetworkChannel tcpNetworkChannel,
                                   MulticastNetworkChannel mcastNetworkChannel,
                                   EventDispatcher eventDispatcher,
                                   ReceivingChannelRegistry receivingChannelRegistry,
                                   ClientId clientId)
    {
        if ((namespace == null)
            || (namespace.length() < 1)
            || (namespace.charAt(0) != '/'))
        {
            throw new IllegalArgumentException(
                "Improper namespace name \""
                + namespace + "\", "
                + "must begin with '/'"
            );
        }

        myNamespace = namespace;
        myReceivingChannelRegistry = receivingChannelRegistry;
        myTcpNetworkChannel = tcpNetworkChannel;
        myMcastNetworkChannel = mcastNetworkChannel;
        myDispatcher = eventDispatcher;
        myClientId = clientId;
        myIsStarted = false;
    }

    /**
     * Returns true if our total buffered messages size is more than the
     * maximum allowed buffered messages size.
     */
    private static boolean bufferSizeLimitReached()
    {
        return ourTotalBufferedMessageSize > MAX_CHANNEL_BUFFER_SIZE;
    }

    /**
     * Returns the EventDispatcher instance used by this NamedChannel.
     */
    protected final EventDispatcher getDispatcher()
    {
        return myDispatcher;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public String getNamespace()
    {
        return myNamespace;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public ChannelId getChannelId()
    {
        return myChannelId;
    }

    /**
     * Returns the NetworkChannel used by this channel for TCP communication.
     */
    public TCPNetworkChannel getTcpNetworkChannel()
    {
        return myTcpNetworkChannel;
    }

    /**
     * Return the ReceivingChannelRegistry which is used to maintain a mapping
     * from the NetworkChannel to NamedChannel.
    */
    protected ReceivingChannelRegistry getReceivingChannelRegistry()
    {
        return myReceivingChannelRegistry;
    }

    /**
     * Returns the ClientId of the SwiftClient using this channel.
     */
    protected final ClientId getClientId()
    {
        return myClientId;
    }

    /**
     * Sets the NetworkChannel to be used for TCP communication.
     *
     * @param tcpChannel NetworkChannel to be used for TCP communication.
     */
    protected final void setTcpNetworkChannel(TCPNetworkChannel tcpChannel)
    {
        myTcpNetworkChannel = tcpChannel;
    }

    /**
     * Returns the NetworkChannel used by this channel for multicast
     * communication.
     */
    public MulticastNetworkChannel getMulticastNetworkChannel()
    {
        return myMcastNetworkChannel;
    }

    /**
     * Sets the NetworkChannel to be used for multicast communication.
     *
     * @param mcastChannel NetworkChannel to be used for multicast
     *                     communication.
     */
    protected final void setMulticastNetworkChannel(
        MulticastNetworkChannel mcastChannel)
    {
        myMcastNetworkChannel = mcastChannel;
    }

    /**
     * Sets the transport type to be used for sending/receiving messages on this
     * channel.
     *
     * @param transportType The transport type to be used.
     */
    protected final void setTransportType(TransportType transportType)
    {
        myTransportType = transportType;
        myIsDefaultTransportTCP = (transportType == TCP);
    }

    /**
     * Returns the transport type being used for sending/receiving messages
     * on this channel.
     */
    public TransportType getTransportType()
    {
        return myTransportType;
    }

    /**
     * {@inheritDoc}
     *
     * This is an incomplete implementation that is used by the subclasses
     * as a helper method when a NamedChannel is started.
     */
    @Override
    public void start(ChannelId channelId)
    {
        myChannelId = channelId;

        if (myTcpNetworkChannel != null) {
            myTcpNetworkChannel.setId(channelId);
        }

        if (myMcastNetworkChannel != null) {
            myMcastNetworkChannel.setId(channelId);
        }

        if (myDispatcher == null) {
            throw new IllegalStateException(
                "Cannot start SWIFT Channel with no EventDispatcher set.");
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void stop()
    {
        // If we are in the middle of flushing, notify that the flushing
        // has failed and cancel the timeout task.
        if (myIsFlushing) {
            notifyFlushDone(false);
        }

        // Clear the send buffer so that we don't buffer any messages.
        SwiftMessage msg;
        while ((msg = mySendBuffer.poll()) != null) {
            ourTotalBufferedMessageSize -= msg.getSerializedLength();
        }

        // Set myIsBuffering to true so that in case we reuse this channel
        // we buffer the messages again.
        myIsBuffering = true;

        // Clear the ChannelId assigned to this channel.
        myChannelId = null;

        if (myTcpNetworkChannel != null) {
            myTcpNetworkChannel.setId(null);
        }
        if (myMcastNetworkChannel != null) {
            myMcastNetworkChannel.setId(null);
        }
    }

    /**
     * Either flush or schedule an event to flush this channel.
     */
    protected void flushChannel()
    {
        //
        // Delay sending messages for sometime if we are configured to do so.
        // This would provide sufficient time to the receivers to setup
        // corresponding channels for receiving messages and avoid head loss.
        //
        long delayBeforeSend =
            SwiftConfig.getConfig(getNamespace()).getDelayBeforeSendMs();

        if (delayBeforeSend > 0) {

            // Schedule a task to flush the channel after the configured
            // delay elapses.
            getDispatcher().scheduleRunnable(
        	this::scheduleFlusherTask,
                delayBeforeSend,
                false
            );
        }
        else {
            // Schedule a task to flush the channel immediately.
            scheduleFlusherTask();
        }
    }

    /**
     * Buffers the given message until the channel is flushed.
     *
     * <p>If we've run out of room in our send buffer, we drop the first
     * message in the buffer to make room for the new one, and log a warning.
     *
     * @param msg The SwiftMessage to be buffered.
     */
    protected final void bufferMessage(SwiftMessage msg)
    {
        SwiftMessage msgToDrop;

        while (bufferSizeLimitReached()
               && ((msgToDrop = mySendBuffer.poll()) != null))
        {
            // Keep removing the first element until the buffer size
            // is back under the threshold.
            ourTotalBufferedMessageSize -= msgToDrop.getSerializedLength();

            // Make sure we log a warning only once about the buffer overflow
            // for this channel.
            if (!myHasWarnedAboutBufferSizeLimit) {
                LOG.warning("Detected NamedChannel buffer overflow;"
                            + " Dropping messages from " + direction()
                            + " channel for the namespace " + myNamespace
                            + ". Total bytes in all channel buffers: "
                            + ourTotalBufferedMessageSize + ", allowed limit: "
                            + MAX_CHANNEL_BUFFER_SIZE);

                myHasWarnedAboutBufferSizeLimit = true;
            }
        }

        final int size = msg.getSerializedLength();
        mySendBuffer.add(msg);
        ourTotalBufferedMessageSize += size;
    }

    /**
     * Puts a {@link FlusherTask} in the EventDispatcher to actually flush this
     * channel and send all the messages currently in the SendBuffer. Note that
     * we may not necessarily write everything in one go when the FlusherTask
     * actually runs, but we'll set ourselves up so that we eventually do.
     */
    private void scheduleFlusherTask()
    {
        if (!myIsFlushing) {
            myIsFlushing = true;
            getDispatcher().putRunnable(new FlusherTask());
        }
    }

    /**
     * Flush this channel and callback the given flusher with the flush
     * status.
     *
     * <p>If timeoutMs milliseconds pass and this channel was never
     * flushed since it was not yet started, we notify the given flusher
     * with flush failed.
     *
     * @param flusher The Flusher instance that has to be notified after this
     *                channel is completely flushed.
     * @param timeoutMs The amount of time to wait for flushing this channel
     *                  before we notify a flush failure.
     */
    @Override
    public void flush(Flusher flusher, long timeoutMs)
    {
        if (flusher != null) {
            myFlusher = flusher;

            // Create a task to deliver timeout if we failed
            // to flush in sometime.
            myFlushTimeoutTask =
                getDispatcher().scheduleRunnable(
                    () -> notifyFlushDone(false),
                    timeoutMs,
                    false
                );
        }

        if (!isBuffering()) {
            scheduleFlusherTask();
        }
    }

    /**
     * Notifies the Flusher about the success or failure of the last
     * flush operation on this channel.
     *
     * @param success Flag indicating if the channel is successfully flushed.
     */
    private void notifyFlushDone(boolean success)
    {
        if (myFlusher != null) {
            myFlusher.flushDone(this, success);
            myFlusher = null;

            cancelFlushTimeoutTask();
            myFlushTimeoutTask = null;
        }
    }

    /**
     * Try to flush some messages out.
     *
     * @return true if we flushed the entire set of queued messages.
     */
    private boolean flushNow()
    {
        int count = 0;
        SwiftMessage msg;
        while (count < MAX_MESSAGES_PER_FLUSH &&
               (msg = mySendBuffer.poll()) != null)
        {
            ourTotalBufferedMessageSize -= msg.getSerializedLength();
            sendToNetworkChannel(msg);
            count++;

            // If we have warned about the buffer overflow, log a message
            // when the buffer size comes back to normal.
            if (myHasWarnedAboutBufferSizeLimit) {
                if (ourTotalBufferedMessageSize < (MAX_CHANNEL_BUFFER_SIZE / 2)) {
                    myHasWarnedAboutBufferSizeLimit = false;

                    LOG.info("NamedChannel buffer size back to normal for the "
                             + direction() + " channel for namespace "
                             + myNamespace
                             + ". Current buffer size for all channels: "
                             + ourTotalBufferedMessageSize
                             + ", allowed limit: " + MAX_CHANNEL_BUFFER_SIZE);
                }
            }
        }

        return mySendBuffer.isEmpty();
    }

    /**
     * Cancels the FlushTimeoutTask scheduled to deliver FlushFailedEvent to
     * upper layers if we are not able to flush messages on this channel
     * within a specific amount of time.
     */
    private void cancelFlushTimeoutTask()
    {
        if (myFlushTimeoutTask != null) {
            myFlushTimeoutTask.cancel();
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public boolean isStarted()
    {
        return myIsStarted;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    abstract public boolean isDurable();

    /**
     * Allow subclasses to indicate that we've started.
     *
     * @see NamedChannel#isStarted
     */
    protected final void setStarted(boolean started)
    {
        myIsStarted = started;
    }

    /**
     * Returns true if this channel is still buffering the messages sent
     * over it and is not yet flushed.
     */
    public boolean isBuffering()
    {
        return myIsBuffering;
    }

    /**
     * Returns true if this channel is using TCP as its default transport
     * type. Returns false otherwise.
     */
    protected final boolean isDefaultTransportTCP()
    {
        return myIsDefaultTransportTCP;
    }

    /**
     * Sends a message to the appropriate outbound NetworkChannel.
     *
     * @param msg The message to be sent.
     */
    abstract protected void sendToNetworkChannel(SwiftMessage msg);
}
