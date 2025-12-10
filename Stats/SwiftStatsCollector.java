
package johnwick771981.smart.swift;

import johnwick771981.common.monitor.WorkerMetrics;
import johnwick771981.common.util.LogFactory;
import johnwick771981.common.util.StatsCollector;
import johnwick771981.common.util.StatsCollectorScheduler;
import johnwick771981.smart.stats.TransportDownCallStats;
import johnwick771981.smart.stats.TransportUpCallStats;
import johnwick771981.smart.swift.stats.SwiftQueueSizeStats;
import johnwick771981.smart.swift.stats.SwiftStatsComputer;

import java.util.ArrayList;
import java.util.List;
import java.util.logging.Logger;

/**
 * Stats collector for Swift. This collects and logs SWIFT's internal stats
 * by using {@link SwiftStatsComputer}. This also logs SWIFT transport level
 * interval and cumulative stats.
 */
public class SwiftStatsCollector extends StatsCollector
{
    /** The Logger. */
    private static final Logger LOG =
        LogFactory.getLogger(SwiftStatsCollector.class, LogFactory.FileKind.STATS);

    /**
     * The periodicity of the timer task in milliseconds.
     */
    private static final long STATS_COLLECTION_PERIOD_MS =
        SwiftProperties.getSwiftStatsCollectionPeriod();

    /**
     * The initial capacity we allocate to {@link #ourStringBuilder}.
     */
    private static final int STRING_BUILDER_SIZE = 1024;

    /**
     * The StringBuilder we use while we log interval and cumulative stats.
     * We cache this in order to avoid creating a new StringBuilder object
     * everytime we log stats.
     */
    private static final StringBuilder ourStringBuilder =
        new StringBuilder(STRING_BUILDER_SIZE);

    /**
     * The StringBuilder we use while getting the rates corresponding to
     * a given value.
     */
    private static final StringBuilder ourStringBuilderForRates =
        new StringBuilder();

    /**
     * The singleton instance of SwiftStatsComputer.
     */
    private final SwiftStatsComputer mySwiftStatsComputer;

    /**
     * Variable to hold the upcall stats in AbstractSwiftTransport.
     */
    private final TransportUpCallStats myTransportUpCallStats =
        new TransportUpCallStats();

    /**
     * Variable to hold the downcall stats in AbstractSwiftTransport.
     */
    private final TransportDownCallStats myTransportDownCallStats =
        new TransportDownCallStats();

    /**
     * The list of metrics for workers in SWIFT which will be logged
     * in stats log file.
     */
    private final List<WorkerMetrics> myWorkerMetrics;

    /**
     * Schedules the SwiftStatsCollector with the default
     * StatsCollectorScheduler.
     */
    public void start()
    {
        StatsCollectorScheduler.getDefaultScheduler().start(
            this, STATS_COLLECTION_PERIOD_MS);
    }

    /**
     * Construct a SwiftStatsCollector with the specified SwiftStatsComputer.
     *
     * @param swiftStatsComputer The SwiftStatsComputer instance used for
     *                           collecting statistics.
     */
    public SwiftStatsCollector(SwiftStatsComputer swiftStatsComputer)
    {
        this(swiftStatsComputer, new ArrayList<>());
    }

    /**
     * Construct a SwiftStatsCollector with the specified SwiftStatsComputer
     * and the list of worker metrics.
     *
     * @param swiftStatsComputer The SwiftStatsComputer instance used for
     *                           collecting statistics.
     * @param workerMetrics      The list of worker metrics to collect.
     */
    public SwiftStatsCollector(SwiftStatsComputer swiftStatsComputer,
                               List<WorkerMetrics> workerMetrics)
    {
        super(SwiftProperties.isThreadBreakdownLogEnabled(),
              SwiftProperties.getUsedMemoryImagesToCache());

        mySwiftStatsComputer = swiftStatsComputer;
        myWorkerMetrics = workerMetrics;
    }

    /**
     * Gets the TransportUpCallStats instance holding the interval and
     * cumulative upcall stats.
     *
     * @return the transport upcall stats.
     */
    public TransportUpCallStats getTransportUpCallStats()
    {
        return myTransportUpCallStats;
    }

    /**
     * Gets the TransportDownCallStats instance holding the interval and
     * cumulative downcall stats.
     *
     * @return the transport downcall stats.
     */
    public TransportDownCallStats getTransportDownCallStats()
    {
        return myTransportDownCallStats;
    }

    /**
     * Render the given numeric value, plus the value expressed as a rate
     * per millisecond.
     *
     * @param value The value to print.
     * @param interval Length of the interval in milliseconds.
     * @return a string of the form "x (y/ms)".
     */
    private String getValueWithRate(long value, long interval)
    {
        if (interval > 0) {
            StringBuilder sb = ourStringBuilderForRates;
            sb.setLength(0);

            sb.append(value);
            sb.append(" (");

            SwiftStatsComputer.formatDouble(
                sb, ((double) value) / interval, 1, 2);

            sb.append("/ms)");

            return sb.toString();
        }
        else {
            return value + "(?/ms)";
        }
    }

    /**
     * Log the application-specific interval and cumulative stats.
     */
    @Override
    public void logStats(long current)
    {
        if (SwiftProperties.isSwiftStatsCollectionEnabled()) {

            long interval = current - lastTime();

            mySwiftStatsComputer.refreshAllStats();
            mySwiftStatsComputer.logAllStats(interval);

            logWorkerStats();

            // Log the transport specific stats.
            if (SwiftProperties.isTransportStatsLoggingEnabled()) {
                logTransportDowncallIntervalStats(interval);
                logTransportDowncallCumulativeStats();

                // Reset the downcall interval stats in order to
                // collect stats for the next interval.
                resetDowncallIntervalStats();

                logTransportUpcallIntervalStats(interval);
                logTransportUpcallCumulativeStats();

                // Reset the upcall interval stats in order to
                // collect stats for the next interval.
                resetUpcallIntervalStats();
            }
        }
    }

    /**
     * Log the stats for SWIFT workers.
     */
    private void logWorkerStats()
    {
        if (myWorkerMetrics.isEmpty()) {
            return;
        }

        ourStringBuilder.setLength(0);
        ourStringBuilder.append("Worker stats: ");

        for (int i = 0; i < myWorkerMetrics.size(); ++i) {
            if (i > 0) {
                ourStringBuilder.append(" | ");
            }
            ourStringBuilder.append(myWorkerMetrics.get(i).getWorkerName())
                            .append(": ")
                            .append(myWorkerMetrics.get(i).getQueueDepth());
        }
        LOG.info(ourStringBuilder.toString());
    }

    /**
     * Logs the Swift transport specific downcall stats for recent stats
     * collection interval as a String.
     *
     * @param interval Length of the interval in milliseconds.
     */
    private void logTransportDowncallIntervalStats(long interval)
    {
        StringBuilder sb = ourStringBuilder;
        sb.setLength(0);

        sb.append("Interval Downcall stats: (").append(interval).append(" ms) [ ")
            .append("publish: ")
            .append(getValueWithRate(
                myTransportDownCallStats.getRecentSentPublishPkts(),
                interval))
            .append(" | unpublish: ")
            .append(getValueWithRate(
                myTransportDownCallStats.getRecentSentUnpublishPkts(),
                interval))
            .append(" | subscribe: ")
            .append(getValueWithRate(
                myTransportDownCallStats.getRecentSentSubscribePkts(),
                interval))
            .append(" | unsubscribe: ")
            .append(getValueWithRate(
                myTransportDownCallStats.getRecentSentUnsubscribePkts(),
                interval))
            .append(" | update: ")
            .append(getValueWithRate(
                myTransportDownCallStats.getRecentSentUpdatePkts(),
                interval))
            .append(" | write: ")
            .append(getValueWithRate(
                myTransportDownCallStats.getRecentSentWritePkts(),
                interval))
            .append(" | writeWithReply: ")
            .append(getValueWithRate(
                myTransportDownCallStats.getRecentSentWriteWithReplyPkts(),
                interval))
            .append(" | replyToWrite: ")
            .append(getValueWithRate(
                myTransportDownCallStats.getRecentSentReplyToWritePkts(),
                interval))
            .append(" | command: ")
            .append(getValueWithRate(
                myTransportDownCallStats.getRecentSentCommandPkts(),
                interval))
            .append(" | commandWithReply: ")
            .append(getValueWithRate(
                myTransportDownCallStats.getRecentSentCommandWithReplyPkts(),
                interval))
            .append(" | replyToCommand: ")
            .append(getValueWithRate(
                myTransportDownCallStats.getRecentSentReplyToCommandPkts(),
                interval))
            .append(" ]");

        LOG.info(sb.toString());
    }

    /**
     * Logs the Swift transport specific cumulative downcall stats.
     */
    private void logTransportDowncallCumulativeStats()
    {
        StringBuilder sb = ourStringBuilder;
        sb.setLength(0);

        sb.append("Cumulative Downcall stats: [ ")
            .append("publish: ")
            .append(myTransportDownCallStats.getTotalSentPublishPkts())
            .append(" | unpublish: ")
            .append(myTransportDownCallStats.getTotalSentUnpublishPkts())
            .append(" | subscribe: ")
            .append(myTransportDownCallStats.getTotalSentSubscribePkts())
            .append(" | unsubscribe: ")
            .append(myTransportDownCallStats.getTotalSentUnsubscribePkts())
            .append(" | update: ")
            .append(myTransportDownCallStats.getTotalSentUpdatePkts())
            .append(" | write: ")
            .append(myTransportDownCallStats.getTotalSentWritePkts())
            .append(" | writeWithReply: ")
            .append(myTransportDownCallStats.getTotalSentWriteWithReplyPkts())
            .append(" | replyToWrite: ")
            .append(myTransportDownCallStats.getTotalSentReplyToWritePkts())
            .append(" | command: ")
            .append(myTransportDownCallStats.getTotalSentCommandPkts())
            .append(" | commandWithReply: ")
            .append(myTransportDownCallStats.getTotalSentCommandWithReplyPkts())
            .append(" | replyToCommand: ")
            .append(myTransportDownCallStats.getTotalSentReplyToCommandPkts())
            .append(" ]");

        LOG.info(sb.toString());
    }

    /**
     * Logs the Swift transport specific Upcall stats for recent stats
     * collection interval as a String.
     *
     * @param interval length of the interval in milliseconds
     */
    private void logTransportUpcallIntervalStats(long interval)
    {
        StringBuilder sb = ourStringBuilder;
        sb.setLength(0);

        sb.append("Interval Upcall stats: (").append(interval).append(" ms) [ ")
            .append("publish: ")
            .append(getValueWithRate(
                myTransportUpCallStats.getRecentReceivedPublishPkts(),
                interval))
            .append(" | unpublish: ")
            .append(getValueWithRate(
                myTransportUpCallStats.getRecentReceivedUnpublishPkts(),
                interval))
            .append(" | subscribe: ")
            .append(getValueWithRate(
                myTransportUpCallStats.getRecentReceivedSubscribePkts(),
                interval))
            .append(" | unsubscribe: ")
            .append(getValueWithRate(
                myTransportUpCallStats.getRecentReceivedUnsubscribePkts(),
                interval))
            .append(" | update: ")
            .append(getValueWithRate(
                myTransportUpCallStats.getRecentReceivedUpdatePkts(),
                interval))
            .append(" | write: ")
            .append(getValueWithRate(
                myTransportUpCallStats.getRecentReceivedWritePkts(),
                interval))
            .append(" | writeWithReply: ")
            .append(getValueWithRate(
                myTransportUpCallStats.getRecentReceivedWriteWithReplyPkts(),
                interval))
            .append(" | replyToWrite: ")
            .append(getValueWithRate(
                myTransportUpCallStats.getRecentReceivedReplyToWritePkts(),
                interval))
            .append(" | replyToCommand: ")
            .append(getValueWithRate(
                myTransportUpCallStats.getRecentReceivedReplyToCommandPkts(),
                interval))
            .append(" | read: ")
            .append(getValueWithRate(
                myTransportUpCallStats.getRecentReceivedReadPkts(),
                interval))
            .append(" | command: ")
            .append(getValueWithRate(
                myTransportUpCallStats.getRecentReceivedCommandPkts(),
                interval))
            .append(" | commandWithReply: ")
            .append(getValueWithRate(
                myTransportUpCallStats.getRecentReceivedCommandWithReplyPkts(),
                interval))
            .append(" | commandInfo: ")
            .append(getValueWithRate(
                myTransportUpCallStats.getRecentReceivedCommandInfoPkts(),
                interval))
            .append(" | ignoreSelf: ")
            .append(getValueWithRate(
                myTransportUpCallStats.
                    getRecentReceivedIgnoreSelfReceivedPkts(),
                interval))
            .append(" ]");

        LOG.info(sb.toString());
    }

    /**
     * Logs the Swift transport specific cumulative Upcall stats.
     */
    private void logTransportUpcallCumulativeStats()
    {
        StringBuilder sb = ourStringBuilder;
        sb.setLength(0);

        sb.append("Cumulative Upcall Stats: [ ")
            .append("publish: ")
            .append(myTransportUpCallStats.getTotalReceivedPublishPkts())
            .append(" | unpublish: ")
            .append(myTransportUpCallStats.getTotalReceivedUnpublishPkts())
            .append(" | subscribe: ")
            .append(myTransportUpCallStats.getTotalReceivedSubscribePkts())
            .append(" | unsubscribe: ")
            .append(myTransportUpCallStats.getTotalReceivedUnsubscribePkts())
            .append(" | update: ")
            .append(myTransportUpCallStats.getTotalReceivedUpdatePkts())
            .append(" | write: ")
            .append(myTransportUpCallStats.getTotalReceivedWritePkts())
            .append(" | writeWithReply: ")
            .append(myTransportUpCallStats.getTotalReceivedWriteWithReplyPkts())
            .append(" | replyToWrite: ")
            .append(myTransportUpCallStats.getTotalReceivedReplyToWritePkts())
            .append(" | replyToCommand: ")
            .append(myTransportUpCallStats.getTotalReceivedReplyToCommandPkts())
            .append(" | read: ")
            .append(myTransportUpCallStats.getTotalReceivedReadPkts())
            .append(" | command: ")
            .append(myTransportUpCallStats.getTotalReceivedCommandPkts())
            .append(" | commandWithReply: ")
            .append(myTransportUpCallStats.getTotalReceivedCommandWithReplyPkts())
            .append(" | commandInfo: ")
            .append(myTransportUpCallStats.getTotalReceivedCommandInfoPkts())
            .append(" | ignoreSelf: ")
            .append(myTransportUpCallStats.getTotalReceivedIgnoreSelfReceivedPkts())
            .append(" ]");

        LOG.info(sb.toString());
    }

    /**
     * Resets the Upcall interval stats. This is required at the
     * end of each stats collection interval to collect stats for
     * the next interval.
     */
    private void resetUpcallIntervalStats()
    {
        myTransportUpCallStats.resetIntervalStats();
    }

    /**
     * Resets the Downcall interval stats. This is required at the
     * end of each stats collection interval to collect stats for
     * the next interval.
     */
    private void resetDowncallIntervalStats()
    {
        myTransportDownCallStats.resetIntervalStats();
    }
}
