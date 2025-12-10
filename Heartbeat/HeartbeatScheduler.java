
package johnwick771981.smart.swift;

import java.util.ArrayList;
import java.util.List;
import java.util.Timer;
import java.util.TimerTask;

/**
 * Heartbeat sessions are registered with this class so that they can
 * have periodic (repeating) tasks performed on them.  (A heartbeat
 * session represents the state of the heartbeats for a remote machine
 * that is connected to this machine).  Performs two heartbeat-related
 * tasks periodically for each registered session:
 *
 * <ol>
 *     <li>Produces an outgoing heartbeat.</li>
 *     <li>Queries whether a timeout has occurred on incoming heartbeats.</li>
 * </ol>
 */
public class HeartbeatScheduler
{
    private final Timer myTimer;

    private HeartbeatGenerator myHeartbeatGeneratorTask = null;
    private TimeoutChecker     myTimeoutCheckerTask     = null;


    /**
     * Milliseconds between generation of outgoing heartbeats to
     * the Swift Resolver.
     */
    private final long myHeartbeatPeriodMs;

    /**
     * Milliseconds between polling for heartbeat timeout.
     */
    private final long myTimeoutPollPeriodMs;

    /**
     * A list of all sessions that are registered with this heartbeat center
     * Each item on this list will have its callback for outgoing heartbeats
     * invoked periodically. Also, the callback for checking for timeout of
     * incoming heartbeats will also be invoked periodically.
     */
    private final ArrayList<HeartbeatSession> mySessionList =
        new ArrayList<>();

    /**
     * A temporary list that we can use to cache the sessions during
     * iteration.
     */
    private final ArrayList<HeartbeatSession> myIterationList =
        new ArrayList<>();

    /**
     * Abstract callback class.
     */
    private abstract class IterationCallback
    {
        public abstract void call(HeartbeatSession session,
                                  HeartbeatScheduler scheduler);
    }

    /**
     * Generates outgoing heartbeats.
     */
    private class HeartbeatGenerator extends TimerTask
    {
        @Override
        public void run()
        {
            iterate(new IterationCallback() {

                    // invokes the handler for generating the outgoing heartbeat
                    @Override
                    public void call(HeartbeatSession session,
                                     HeartbeatScheduler scheduler)
                    {
                        session.getDispatcher().put(
                            new HeartbeatSession.OutgoingHeartbeatEvent(
                                session, scheduler));
                    }
                });
        }
    }

    /**
     * Checks for timeouts due to no incoming heartbeats.
     */
    private class TimeoutChecker extends TimerTask
    {
        @Override
        public void run()
        {
            final long currentTimeNanos = System.nanoTime();

            iterate(new IterationCallback() {

                    // if the timeout has occurred, invoke the timeout handler
                    @Override
                    public void call(HeartbeatSession session,
                                     HeartbeatScheduler scheduler)
                    {
                        if (session.hasTimedOut(currentTimeNanos)) {
                            session.getDispatcher().put(
                                new HeartbeatSession.TimeoutEvent(
                                    session, scheduler, currentTimeNanos));
                        }
                    }
                });
        }
    }

    /**
     * Constructor.
     */
    public HeartbeatScheduler(Timer timer)
    {
        this(timer,
             SwiftProperties.getHeartbeatPeriodMs(),
             SwiftProperties.getTimeoutPollPeriodMs());
    }

    /**
     * Constructor.
     *
     * @param heartbeatPeriodMs Milliseconds between generation of outgoing
     *                          heartbeats.
     * @param timeoutPollPeriodMs Milliseconds between polling for timeout
     *                            of incoming heartbeats.
     */
    public HeartbeatScheduler(Timer timer,
                              long heartbeatPeriodMs,
                              long timeoutPollPeriodMs)
    {
        myTimer               = timer;
        myHeartbeatPeriodMs   = heartbeatPeriodMs;
        myTimeoutPollPeriodMs = timeoutPollPeriodMs;
    }

    /**
     * Adds to a list only if the item is not already present.
     * For class internal use only.
     */
    private void addUnique(HeartbeatSession session,
        List<HeartbeatSession> list)
    {
        if (!list.contains(session)) {
            list.add(session);
        }
    }

    /**
     * Iterates over the Client list and calls the callback on each
     * Client.  Removes the Clients on the remove list before iteration.
     */
    private void iterate(IterationCallback cb)
    {
        myIterationList.clear();

        synchronized (this) {
            myIterationList.addAll(mySessionList);
        }

        // invoke all of the remaining callbacks
        for (int i = 0; i < myIterationList.size(); i++) {
            HeartbeatSession client = myIterationList.get(i);
            cb.call(client, this);
        }
        myIterationList.clear();
    }

    /**
     * Starts up the following periodic tasks regarding the registered
     * Clients:
     *
     * <ol>
     *     <li>Poll for whether a Client has died due to lack of heartbeats.</li>
     *     <li>Send out periodic heartbeats.</li>
     * </ol>
     */
    public synchronized void start()
    {
        stop();

        myHeartbeatGeneratorTask = new HeartbeatGenerator();
        myTimeoutCheckerTask     = new TimeoutChecker();

        myTimer.schedule(
            myHeartbeatGeneratorTask, 0, myHeartbeatPeriodMs);

        myTimer.schedule(
            myTimeoutCheckerTask, 0, myTimeoutPollPeriodMs);
    }

    /**
     * Cancels tasks on the timer.
     * Does <b>NOT</b> stop the timer, since we may be sharing it with
     * others.
     */
    public synchronized void stop()
    {
        if (myHeartbeatGeneratorTask != null) {
            myHeartbeatGeneratorTask.cancel();
            myHeartbeatGeneratorTask = null;
        }

        if (myTimeoutCheckerTask != null) {
            myTimeoutCheckerTask.cancel();
            myTimeoutCheckerTask = null;
        }
    }

    /**
     * Adds a session to the list of sessions that are affected by
     * the periodic tasks.  If the session is already registered, no change
     * is made.
     *
     * @param session The session to register.
     */
    public synchronized void register(final HeartbeatSession session)
    {
        // if register is called after an unregister, it should
        // invalidate the unregister, this means removing the item
        // from the remove list
        addUnique(session, mySessionList);
        session.giveHeartbeat();

        // Now that we have registered the session with scheduler, send out
        // a heartbeat over this session.
        session.getDispatcher().put(
            new HeartbeatSession.OutgoingHeartbeatEvent(
                session,
                HeartbeatScheduler.this
            )
        );
    }

    /**
     * Removes a session from the list of sessions that are affected by
     * the periodic tasks.  If the session is not already registered, no
     * change is made.
     *
     * @param session The session to unregister.
     */
    public synchronized void unregister(HeartbeatSession session)
    {
        mySessionList.remove(session);
    }

    /**
     * Returns true if the given heartbeat session is registered with this
     * HeartbeatScheduler.
     */
    public synchronized boolean isRegistered(HeartbeatSession session)
    {
        return mySessionList.contains(session);
    }
}
