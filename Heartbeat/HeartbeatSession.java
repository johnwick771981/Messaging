
package johnwick771981.smart.swift;

/**
 * Represents the heartbeat status of a remote machine connected to this
 * machine.  Contains the callback that is invoked when this machine should
 * send an outgoing heartbeat and the callback for handling when the
 * incoming heartbeat has not been heard for the duration of the timeout
 * period.
 */
public class HeartbeatSession
{
    private static final long NANOSECONDS_PER_MILLISECOND = 1000L * 1000L;

    /**
     * Unique identifier for the client.
     */
    private final ClientId myClientId;

    /**
     * Dispatcher thread that handles Timer events for this session.
     */
    private final EventDispatcher myDispatcher;

    /**
     * The time-of-arrival for the most recent incoming heartbeat,
     * in nanoseconds.
     */
    private long myLastHbTimeNs;

    /**
     * If no incoming heartbeats arrive for this timeout period,
     * the timeout alert is signaled.
     */
    private final long myHbTimeoutMs = SwiftProperties.getHeartbeatTimeoutMs();

    /**
     * General Heartbeat-related event
     */
    public static abstract class HeartbeatEvent
    {
        private final HeartbeatSession mySession;
        private final HeartbeatScheduler myScheduler;

        public HeartbeatEvent(HeartbeatSession s, HeartbeatScheduler c)
        {
            mySession = s;
            myScheduler = c;
        }

        public HeartbeatSession getSession()
        {
            return mySession;
        }

        public HeartbeatScheduler getScheduler()
        {
            return myScheduler;
        }
    }

    /**
     * Sent to this session's Dispatcher when a heartbeat needs
     * to be sent out.
     */
    public static class OutgoingHeartbeatEvent extends HeartbeatEvent
    {
        public OutgoingHeartbeatEvent(HeartbeatSession s, HeartbeatScheduler c)
        {
            super(s, c);
        }
    }

    /**
     * Sent to this session's Dispatcher when the process on the
     * other side of the session has stopped sending heartbeats.
     */
    public static class TimeoutEvent extends HeartbeatEvent
    {
        /**
         * The time, when this timeout event was created, in nanoseconds.
         */
        private final long myEventCreationTimeNs;

        public TimeoutEvent(HeartbeatSession session,
                            HeartbeatScheduler scheduler,
                            long eventCreationTimeNs)
        {
            super(session, scheduler);
            myEventCreationTimeNs = eventCreationTimeNs;
        }

        /**
         * Returns the creation time of this event in nanoseconds.
         */
        public long getEventCreationTimeNs()
        {
            return myEventCreationTimeNs;
        }
    }

    /**
     * Constructor.
     *
     * @param clientId Unique identifier for the client.
     * @param dispatcher The Dispatcher thread that handles heartbeat events.
     */
    public HeartbeatSession(ClientId clientId, EventDispatcher dispatcher)
    {
        myClientId = clientId;
        myDispatcher = dispatcher;
        myLastHbTimeNs = System.nanoTime();
    }

    /**
     * Indicate that a heartbeat has come in for this client session.
     */
    public void giveHeartbeat()
    {
        myLastHbTimeNs = System.nanoTime();
    }

    /**
     * Return true if the time since the last heartbeat has passed the
     * timeout threshold, false otherwise.
     *
     * @param currentTimeNanos a recent value from {@link System#nanoTime()}
     */
    public boolean hasTimedOut(long currentTimeNanos)
    {
        final long elapsedNano = currentTimeNanos - myLastHbTimeNs;
        final long thresholdNano = myHbTimeoutMs * NANOSECONDS_PER_MILLISECOND;

        return elapsedNano > thresholdNano;
    }

    /**
     * Returns the unique identifier of the remote client.
     */
    public ClientId getClientId()
    {
        return myClientId;
    }

    public EventDispatcher getDispatcher()
    {
        return myDispatcher;
    }
}
