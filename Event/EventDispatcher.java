

package johnwick771981.smart.swift;

import johnwick771981.common.util.LogFactory;
import johnwick771981.common.util.ProcessorSetAllocator;
import johnwick771981.common.util.concurrent.BlockingMultiplexingSpinningQueue;

import java.lang.reflect.Constructor;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

// TODO: EventDispatcher should probably hold only
// weak references to EventReceivers

/**
 * A way to distribute messages to a set of interested listeners.
 *
 * A lot of code in the system will synchronize on the EventDispatcher,
 * especially code which controls outgoing messages.  That makes the
 * EventDispatcher lock very important to system thread safety.
 * The {@link SwiftClient} will obtain the lock for all methods,
 * which ensures that at most one {@link SwiftClient#send(String, byte[])}
 * is taking place at a time.
 *
 */
public class EventDispatcher
{
    private static final Logger LOG =
        LogFactory.getLogger(EventDispatcher.class);

    /**
     * Magic string to indicate that we want to use WaitingAsync thread
     * instead of blocking event queue.
     */
    private static final String WAITING_ASYNC_IDENTIFIER = "WaitingAsync";

    /**
     * Use this to wake up the AsyncThread when it's time to exit.
     */
    private static final Object CLOSER = new Object();

    private static final EventReceiver[] EMPTY_RECEIVERS = { };

    /**
     * Allows us to indicate that we've got a Runnable on the queue
     * which should be run rather than dispatched.
     */
    private static class RunnableWrapper
    {
        final Runnable runnable;

        RunnableWrapper(Runnable r)
        {
            runnable = r;
        }
    }

    /**
     * This thread takes elements out of the SWIFT EventQueue and performs
     * actions with the EventDispatcher lock.
     *
     * <p>Note that this is an abstract class and subclasses must override
     * methods depending on the EventQueue implementation in use. Different
     * Queue implementations could differ in mechanisms used to ensure
     * thread-safety, to achieve timeouts etc.</p>
     */
    private abstract class AsyncThread extends Thread
    {
        /**
         * Add a given object to the queue.
         */
        abstract void addToQueue(Object obj);

        /**
         * Extract the next item from the queue, blocking
         * until something becomes available, or until it's
         * time to exit the thread.  Return null
         * if it's time to exit the thread.
         */
        abstract Object takeQueue();

        /**
         * Ask the thread to terminate.
         */
        abstract void requestExit();

        /**
         * Return the size of the queue.
         */
        abstract int getSize();

        /**
         * Constructor.
         *
         * @param name The name of this Thread.
         */
        private AsyncThread(String name)
        {
            super(name);
        }

        @Override
        public void run()
        {
            // Get this thread to configure itself according to how the
            // ProcessorSetAllocator thinks it should be set up. This may
            // bind the thread to a core of the CPU if that's what we have
            // been told to do.
            ProcessorSetAllocator.configureCurrentThread(getName());

            Object obj;
            while ((obj = takeQueue()) != null) {
                dispatch(obj);
            }
        }

        /**
         * Add a Runnable to the queue to be executed on the EventQueue
         * thread.
         */
        void addRunnableToQueue(Runnable r)
        {
            addToQueue(new RunnableWrapper(r));
        }
    }

    /**
     * Thread that waits for the queue to become non-empty when retrieving
     * elements. When an element is available, this thread wakes up, removes
     * it from the queue and performs required processing under the
     * EventDispatcher lock.
     *
     * <p>Note that we currently use an ArrayDeque here. We may want to
     * try other BlockingQueue implementations in future.</p>
     */
    private class WaitingAsyncThread extends AsyncThread
    {
        /**
         * Queue containing items to put on the EventDispatcher later,
         * holding the EventDispatcher lock.
         */
        private final ArrayDeque<Object> myAsyncQueue = new ArrayDeque<>();

        /**
         * Set to true when it's time to terminate the thread.
         */
        private boolean myExitRequested = false;

        private WaitingAsyncThread(String name)
        {
            super(name);
        }

        /**
         * {@inheritDoc}
         */
        @Override
        void requestExit()
        {
            synchronized (myAsyncQueue) {
                myExitRequested = true;
                addToQueue(CLOSER);
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        int getSize()
        {
            return myAsyncQueue.size();
        }

        /**
         * {@inheritDoc}
         */
        @Override
        void addToQueue(Object obj)
        {
            synchronized (myAsyncQueue) {
                final boolean wasEmpty = myAsyncQueue.isEmpty();
                myAsyncQueue.add(obj);
                if (wasEmpty) {
                    // It should only be necessary to notify the listener
                    // if the queue was previously empty, since otherwise
                    // it would not be waiting.
                    myAsyncQueue.notify();
                }
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        Object takeQueue()
        {
            synchronized (myAsyncQueue) {
                for ( ; ; ) {
                    Object obj = myAsyncQueue.poll();
                    if (obj == null) {
                        if (myExitRequested) {
                            return null;
                        }
                        else {
                            try {
                                myAsyncQueue.wait();
                            }
                            catch (InterruptedException e) {
                                LOG.log(
                                    Level.WARNING,
                                    "Interrupted while waiting",
                                    e
                                );
                            }
                        }
                    }
                    else {
                        if (obj == CLOSER) {
                            assert myExitRequested;
                            return null;
                        }
                        else {
                            return obj;
                        }
                    }
                }
            }
        }
    }

    /**
     * This thread uses a BlockingQueue implementation for the EventQueue.
     * When an element is available, it is removed from the queue
     * and processed under the EventDispatcher lock.
     *
     * <p>We use this generally to pass queues like
     * BlockingMultiplexingSpinningQueue and BlockingMultiplexingQueue
     * which are designed to hand off payload from multiple threads to
     * a reader thread locklessly. E.g. BlockingMultiplexingSpinningQueue
     * will cause the EventQueue thread to spin continuously and use
     * almost one full core even at lower message rates. This is
     * recommended to be enabled in high performance requirement cases
     * where we have dedicated cores reserved. Please see Prop#41056 for
     * details. BlockingMultiplexingQueue may not be very optimal in
     * terms of speed but can be used where minimal lock contention
     * is required.</p>
     */
    private class BlockingEventQueueThread extends AsyncThread
    {
        /**
         * Queue containing items to put on the EventDispatcher later,
         * holding the EventDispatcher lock.
         */
        private final BlockingQueue<Object> myEventQueue;

        /**
         * Set to true when it's time to terminate the thread.
         */
        private boolean myExitRequested = false;

        /**
         * Constructor.
         */
        private BlockingEventQueueThread(String threadName,
                                         BlockingQueue<Object> queue)
        {
            super(threadName);
            myEventQueue = queue;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        int getSize()
        {
            return myEventQueue.size();
        }

        /**
         * {@inheritDoc}
         */
        @Override
        void addToQueue(Object obj)
        {
            if (!myEventQueue.offer(obj)) {

                throw new RuntimeException(
                    "SWIFT EventQueue contains " + myEventQueue.size()
                    + " pending messages, exceeds threshold limit; "
                    + "THIS INDICATES APPLICATION "
                    + "IS NOT PROCESSING EVENTS FAST ENOUGH!");
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        Object takeQueue()
        {
            for ( ; ; ) {
                Object object = null;

                try {
                    object = myEventQueue.poll(1, TimeUnit.SECONDS);
                }
                catch (InterruptedException e) {
                    LOG.log(Level.WARNING, "Interrupted while waiting", e);
                }

                if (object == null) {
                    if (myExitRequested) {
                        return null;
                    }
                    continue;
                }
                else {
                    if (object == CLOSER) {
                        assert myExitRequested;
                        return null;
                    }

                    return object;
                }
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        void requestExit()
        {
            myExitRequested = true;
            addToQueue(CLOSER);
        }
    }

    /**
     * Used to give each thread a unique name.
     */
    private static final AtomicInteger ourThreadCounter = new AtomicInteger(0);

    /**
     * Timer that can be shared by the system.
     */
    private final Timer myTimer;

    /**
     * List of receivers registered to receive events.
     */
    private volatile EventReceiver[] myReceivers = EMPTY_RECEIVERS;

    private final AsyncThread myAsyncThread;

    /**
     * Constructor.
     */
    public EventDispatcher()
    {
        final int num = ourThreadCounter.getAndIncrement();

        myTimer = new Timer(
            "Swift-"
            + EventDispatcher.class.getSimpleName()
            + "-Timer-"
            + num
        );

        String blockingEventQueueClassName
            = SwiftProperties.getBlockingEventQueueName();

        int maxEventQueueSize = SwiftProperties.getMaxEventQueueSize();

        // Check for the magic string in case we want to use
        // WaitingAsyncThread instead of a blocking event queue.
        if (blockingEventQueueClassName.equals(WAITING_ASYNC_IDENTIFIER)) {
            myAsyncThread =
                new WaitingAsyncThread(
                    "Swift-"
                    + EventDispatcher.class.getSimpleName()
                    + "-"
                    + num
                );
        }
        else {
            try {
                @SuppressWarnings("unchecked")
                final Class<? extends BlockingQueue<Object>> queueClassName =
                    (Class<? extends BlockingQueue<Object>>)
                        Class.forName(blockingEventQueueClassName).asSubclass(BlockingQueue.class);

                final Constructor<? extends BlockingQueue<Object>> constructor =
                    queueClassName.getConstructor(Integer.TYPE);

                BlockingQueue<Object> blockingQueue =
                    constructor.newInstance(maxEventQueueSize);

                String threadBehavior =
                    (blockingQueue instanceof BlockingMultiplexingSpinningQueue) ?
                        "Spinning" : "Blocking";

                myAsyncThread =
                    new BlockingEventQueueThread(
                        "Swift-" + EventDispatcher.class.getSimpleName()
                        + "-" + threadBehavior + "-" + num,
                        blockingQueue
                    );
            }
            catch (Exception e) {
                throw new RuntimeException(
                    "Failed to construct the BlockingQueue "
                    + "from class \"" + blockingEventQueueClassName + "\"",
                    e
                );
            }
        }
    }

    /**
     * Hooks up a new EventReceiver to handle events posted to
     * this dispatcher. All registered EventReceivers will receive all
     * posted events.
     *
     * @param receiver The EventReceiver to connect.
     */
    public synchronized void registerReceiver(EventReceiver receiver)
    {
        EventReceiver[] oldReceivers = myReceivers;
        for (EventReceiver oldReceiver : oldReceivers) {
            if (oldReceiver == receiver) {
                // This means that the receiver is already registered,
                // so we don't need to do anything.
                return;
            }
        }

        EventReceiver[] newReceivers =
            Arrays.copyOf(oldReceivers, oldReceivers.length + 1);
        newReceivers[newReceivers.length - 1] = receiver;
        myReceivers = newReceivers;
    }

    /**
     * Unhooks an EventReceiver from this dispatcher. The EventReceiver
     * will not receive any further events from this dispatcher.
     *
     * @param receiver The EventReceiver to disconnect.
     */
    public synchronized void unregisterReceiver(EventReceiver receiver)
    {
        EventReceiver[] oldReceivers = myReceivers;
        for (int i = 0; i < oldReceivers.length; i++) {
            if (oldReceivers[i] == receiver) {
                // We have located the receiver in the list.
                EventReceiver[] newReceivers =
                    new EventReceiver[oldReceivers.length - 1];

                System.arraycopy(
                    oldReceivers,
                    0,
                    newReceivers,
                    0,
                    i);
                System.arraycopy(
                    oldReceivers,
                    i + 1,
                    newReceivers,
                    i,
                    oldReceivers.length - i - 1);
                myReceivers = newReceivers;
                return;
            }
        }
    }

    /**
     *
     * Removes all EventReceivers from this dispatcher.
     *
     * @see EventDispatcher#unregisterReceiver
     */
    public void clearReceivers()
    {
        myReceivers = EMPTY_RECEIVERS;
    }

    /**
     * Posts a new event to receivers.  The event will be run later,
     * by another thread, which will hold the EventDispatcher lock while
     * running it.
     *
     * @param obj The event to post.
     */
    public void put(Object obj)
    {
        if (obj != null) {
            myAsyncThread.addToQueue(obj);
        }
    }

    /**
     * Posts a Runnable to execute later, on another thread, holding
     * the EventDispatcher lock.
     */
    public void putRunnable(Runnable r)
    {
        if (r != null) {
            myAsyncThread.addRunnableToQueue(r);
        }
    }

    /**
     * Send the event to receivers, or run it if appropriate.
     */
    private synchronized void dispatch(Object obj)
    {
        if (obj instanceof RunnableWrapper) {
            ((RunnableWrapper) obj).runnable.run();
        }
        else {
            EventReceiver[] receivers = myReceivers;
            // Dispatch to all the active receivers.
            for (EventReceiver receiver : receivers) {
                receiver.handle(obj);
            }
        }
    }

    /**
     * Provide access to a shared Timer for the system.
     */
    public Timer getTimer()
    {
        return myTimer;
    }

    /**
     * Returns the current size of the underlying event queue. This is used by
     * SwiftStatsCollector to report the queue size in the system.
     */
    public int getQueueSize()
    {
        return myAsyncThread.getSize();
    }

    /**
     * Schedule an event for delivery after a given wait period (which
     * may be zero, indicating a request for immediate delivery).
     *
     * <p>The event is delivered to the EventReceivers after the specified
     * delay elapses.
     *
     * @param  obj       The event to deliver.
     * @param  delay     The delay, in milliseconds, to wait before delivery.
     * @param  isRepeating True to repeat delivery every <code>delay</code> ms.
     */
    public void schedule(final Object obj, long delay, boolean isRepeating)
    {
    	if (delay == 0) {
            put(obj);
    	}
    	else {
            TimerTask task = new TimerTask() {
                @Override
                public void run() {
                    put(obj);
                }
    	    };

            if (isRepeating) {
                myTimer.schedule(task, delay, delay);
            }
            else {
                myTimer.schedule(task, delay);
            }
       	}
    }

    /**
     * Schedule the given task for execution on the EventDispatcher's
     * thread after the given period.
     *
     * @param  runnable The task to run (on the EventDispatcher's thread).
     * @param  delay    The delay in milliseconds.
     * @param  isRepeating True to repeat the task every <code>delay</code> ms.
     * @return A TimerTask that can be used to cancel the event.
     */
    public TimerTask scheduleRunnable(final Runnable runnable,
                                      long delay,
                                      boolean isRepeating)
    {
    	if (delay == 0) {
            putRunnable(runnable);
            return null;
    	}
    	else {
            TimerTask task = new TimerTask() {
                @Override
                public void run() {
                    putRunnable(runnable);
                }
    	    };

            if (isRepeating) {
                myTimer.schedule(task, delay, delay);
            }
            else {
                myTimer.schedule(task, delay);
            }

            return task;
       	}
    }

    /**
     * Start asynchronous services.
     */
    public void start()
    {
        myAsyncThread.start();
    }

    /**
     * Shut down the timer and async thread.
     */
    public void stop()
    {
        myTimer.cancel();
        myAsyncThread.requestExit();
    }
}
