
package johnwick771981.smart.swift;

import johnwick771981.common.util.LogFactory;

import java.util.HashSet;
import java.util.Set;
import java.util.TimerTask;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * A SwiftFlusher is a helper class used to implement the flushing
 * for SWIFT. It takes a collection of NamedChannels and flushes them.
 * After all the channels are flushed, it flushes the TCPNetworkLayer
 * since there might be some messages still waiting in the TCPSession
 * write queue. It then delivers a notification to the application
 * with the flush status.
 */
public class SwiftFlusher implements NamedChannel.Flusher
{
    /**
     * The Logger.
     */
    private static final Logger LOG =
        LogFactory.getLogger(SwiftFlusher.class);

    /**
     * True if this flusher is still active.
     *
     * <p>We remain active until either the transport cancels
     * the flush (presumably because flush() was invoked again)
     * or we have successfully delivered our FlushCompleteEvent.
     */
    private boolean myIsActive;

    /**
     * The namespace on which the source and receiver channels are
     * flushed. If this is null, that means we are flushing all the
     * source and receiver channels.
     */
    private final String myFlushingNamespace;

    /**
     * The event that is delivered back to the application when all
     * the given channels are flushed.
     */
    private final Object myFlushDoneEvent;

    /**
     * Flag indicating if flush has succeeded on all the channels to be
     * flushed. If flushing is failed on any of the given channels, this
     * flag will be false.
     */
    private boolean myFlushStatus = true;

    /**
     * Set of channels that are pending to be flushed.
     */
    private final Set<NamedChannel> myChannelsPendingFlush = new HashSet<>();

    /**
     * The callback used to deliver the flush related notifications to the
     * application after flushing is done.
     */
    private final SwiftFlushCallback mySwiftFlushCallback;

    /**
     * The TCPNetworkLayer to be flushed before delivering
     * the flush done event to upper layers.
     */
    private final TCPNetworkLayer myTCPNetworkLayer;

    /**
     * TimerTask to timeout the flushing of TCPNetworkLayer after which
     * we deliver the flush done event to upper layers.
     */
    private TimerTask myNetworkLayerFlushTimeoutTask;

    /**
     * Event to indicate that the flushing of TCPNetworkLayer is done.
     */
    public static class TCPNetworkLayerFlushDoneEvent
    {
        /**
         * The SwiftFlusher object which is flushing the TCPNetworkLayer.
         */
        private final SwiftFlusher myFlusher;

        /**
         * Constructor.
         */
        public TCPNetworkLayerFlushDoneEvent(SwiftFlusher flusher)
        {
            myFlusher = flusher;
        }

        /**
         * Returns the SwiftFlusher object which has flushed our
         * TCPNetworkLayer.
         */
        public SwiftFlusher getFlusher()
        {
            return myFlusher;
        }
    }

    /**
     * Constructor.
     *
     * @param callback SwiftFlushCallback to which flush related notifications
     *                 are to be delivered.
     * @param networkLayer The TCPNetworkLayer instance which has to be
     *                     flushed explicitly after flushing all named channels.
     * @param namespace The namespace on which the source and receiver
     *                  channels will be flushed. If this is null, all
     *                  the source and receiver channels are flushed.
     * @param flushDoneEvent The event that has to be delivered back to
     *                       the application when required channels are
     *                       flushed.
     */
    public SwiftFlusher(SwiftFlushCallback callback,
                        TCPNetworkLayer networkLayer,
                        String namespace,
                        Object flushDoneEvent)
    {
        mySwiftFlushCallback = callback;
        myTCPNetworkLayer   = networkLayer;
        myFlushingNamespace = namespace;
        myFlushDoneEvent = flushDoneEvent;
    }

    /**
     * Returns true if this flusher is still active, false otherwise.
     */
    public boolean isActive()
    {
        return myIsActive;
    }

    /**
     * Flush the given channels.
     */
    public void flush(Iterable<? extends NamedChannel> channelsToFlush)
    {
        for (NamedChannel channel : channelsToFlush) {
            myChannelsPendingFlush.add(channel);
        }

        // Now we iterate over the iterable set again, since
        // we might be re-entrant and therefore may modify the
        // myPendingChannelsToFlush set during this call.
        myIsActive = true;

        for (NamedChannel channel : channelsToFlush) {
            channel.flush(this, SwiftProperties.getFlushTimeoutMs());
        }
    }

    /**
     * Cancel this flusher.
     */
    public void cancel()
    {
        myIsActive = false;
    }

    /**
     * Indicate that TCPNetworkLayer has been flushed with the
     * given status.
     *
     * <p>Please note that this method is always invoked from SWIFT
     * EventQueue thread after the TCPNetworkLayer notifies the flush
     * status to EventDispatcher.
     *
     * @param success Flag indicating if the flushing of TCPNetworkLayer
     *                is succeeded.
     */
    public void networkLayerFlushed(boolean success)
    {
        // Flush status should be marked successful only if all the channels
        // as well as the TCPNetworkLayer are flushed successfully.
        myFlushStatus = myFlushStatus & success;

        if (myNetworkLayerFlushTimeoutTask != null) {
            myNetworkLayerFlushTimeoutTask.cancel();

            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE, "Delivering FlushDone on "
                        + myFlushingNamespace + " with success status "
                        + success);
            }

            mySwiftFlushCallback.onFlushDone(myFlushingNamespace,
                                             myFlushStatus,
                                             myFlushDoneEvent);
            cancel();
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void flushDone(NamedChannel channel, boolean success)
    {
        // If we're no longer active, we don't care.
        if (!myIsActive) {
            return;
        }

        myChannelsPendingFlush.remove(channel);

        if (!success) {
            if (LOG.isLoggable(Level.WARNING)) {
                LOG.log(Level.WARNING,
                        "Flushing failed on the " + channel.direction()
                        + " channel over the namespace: "
                        + channel.getNamespace());
            }

            myFlushStatus = false;
        }

        //
        // Check if all the channels have been flushed. Since some messages
        // might be sitting in the TCP write queue event after the channel is
        // completely flushed, we will flush the TCPNetworkLayer explicitly.
        // Since there will not be any buffering for multicast side, we don't
        // need to flush MulticastNetworkLayer.
        //
        if (myChannelsPendingFlush.isEmpty()) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Flushing the TCPNetworkLayer now since all channels "
                        + "are flushed.");
            }

            // Schedule a timeout task to handle the case where we don't
            // receive the flush notifications from TCPNetworkLayer since
            // we don't want to wait indefinitely.
            myNetworkLayerFlushTimeoutTask =
                myTCPNetworkLayer.getDispatcher().scheduleRunnable(
                    () -> networkLayerFlushed(false),
                    SwiftProperties.getTcpNetworkLayerFlushTimeoutMs(),
                    false);

            myTCPNetworkLayer.flush(new TCPNetworkLayerFlushDoneEvent(this));
        }
    }
}
