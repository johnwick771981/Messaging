
package johnwick771981.smart.swift;

import johnwick771981.smart.swift.Resolver.NamespaceInfo;
import johnwick771981.smart.swift.stats.SwiftStatsComputer;

import java.util.Set;

/**
 * SwiftStatsPublisher is a utility class that can be plugged to
 * clients/resolvers in order to publish SWIFT related stats to
 * a remote stats server.
 */
public class SwiftStatsPublisher
{
    /**
     * Namespace on which SWIFT stats will be published.
     */
    private static final String STATS_NAMESPACE = "/rsv/stats";

    /**
     * Transport type to be used for stats namespace.
     */
    private static final String TRANSPORT_TYPE = "TCP";

    /**
     * SwiftStatsComputer instance to get SwiftPublisher and
     * SwiftSubscriber stats.
     */
    private final SwiftStatsComputer mySwiftStatsComputer;

    /**
     * Publisher Channel for publishing SWIFT stats.
     */
    private PublisherChannel myPublisherChannel;

    /**
     * ResolverClient instance to be used for talking to the
     * CentralResolver.
     */
    private final ResolverClient myRootResolverClient;

    /**
     * Our unique client identifier within the SWIFT system.
     */
    private final ClientId myClientId;

    /**
     * Constructor.
     */
    public SwiftStatsPublisher(ClientId clientId,
                               ResolverClient resolverClient,
                               SwiftStatsComputer swiftStatsComputer)
    {
        myClientId = clientId;
        myRootResolverClient = resolverClient;
        mySwiftStatsComputer = swiftStatsComputer;
    }

    /**
     * Registers the namespace over which stats will be published.
     */
    public void start()
    {
        SwiftConfig config = SwiftConfig.getConfig(STATS_NAMESPACE);
        config.setTransport(TRANSPORT_TYPE);

        // For now, we register stats namespace with CentralResolver
        // instead of hosting a separate resolver for this. In future,
        // we may want to change this.
        myPublisherChannel =
            myRootResolverClient.instantiatePublisherChannel(STATS_NAMESPACE);
    }

    /**
     * Sends the resolver related stats and namespace related information
     * to the stats server.
     */
    public void sendResolverStats(String domain,
                                  Set<NamespaceInfo> namespaceInfo)
    {
        if (myPublisherChannel != null && myPublisherChannel.isStarted()) {
            myPublisherChannel.send(
                new SwiftMessage.ResolverStats(myClientId,
                                               domain,
                                               namespaceInfo));
        }
    }

    /**
     * Send the client related stats over the stats namespace.
     */
    public void sendClientStats()
    {
        if (myPublisherChannel != null && myPublisherChannel.isStarted()) {
            myPublisherChannel.send(
                new SwiftMessage.ClientStats(
                    myClientId,
                    mySwiftStatsComputer.getRecentSwiftPublisherStats(),
                    mySwiftStatsComputer.getRecentSwiftSubscriberStats(),
                    mySwiftStatsComputer.getTotalSwiftPublisherStats(),
                    mySwiftStatsComputer.getTotalSwiftSubscriberStats(),
                    mySwiftStatsComputer.getRecentSwiftSourceStats(),
                    mySwiftStatsComputer.getRecentSwiftReceiverStats(),
                    mySwiftStatsComputer.getTotalSwiftSourceStats(),
                    mySwiftStatsComputer.getTotalSwiftReceiverStats(),
                    mySwiftStatsComputer.getRecentMcastNoTopicMsgsRcvd(),
                    mySwiftStatsComputer.getTotalMcastNoTopicMsgsRcvd(),
                    mySwiftStatsComputer.getRecentInvalidHeaderMsgsRcvd()));
        }
    }

    /**
     * Stops this SwiftStatsPublisher.
     */
    public void stop()
    {
        myRootResolverClient.unpublish(myPublisherChannel);
    }
}
