
package johnwick771981.smart.swift;

import johnwick771981.smart.swift.NamedChannelDatabase.ChannelDirection;

import java.util.Collection;
import java.util.HashSet;
import java.util.Set;

/**
 * A special kind of NamedChannel that manages the subscription on
 * a wildcard namespace.
 *
 * <p>When a message is received on a namespace that matches this channel's
 * regex string, it will be dispatched only to the SubscriberChannel
 * corresponding to that specific non-wildcard namespace and not to this
 * RegexSubscriberChannel.</p>
 *
 * <p>Note that although this channel is assigned an ID the same as any
 * SubscriberChannel, this channel does not actually receive any messages
 * with that ID.</p>
 */
public class RegexSubscriberChannel extends AbstractNamedChannel
{
    /**
     * The set of currently active SubscriberChannels that match this
     * channel's regex.
     */
    private final Set<SubscriberChannel> mySubChannels = new HashSet<>();

    /**
     * Flag indicating whether sub channels of this regex channel should
     * try connecting to the publishers.
     */
    private final boolean myShouldSubChannelsInitiateTcpConnection;

    /**
     * Constructor.
     *
     * @param namespace The regex namespace corresponding to this channel.
     * @param shouldInitiateTcpConnection Flag indicating whether the
     *                                    sub channels of this channel
     *                                    should initiate tcp
     *                                    connect to the publisher.
     * @param eventDispatcher EventDispatcher instance used by this channel.
     * @param receivingChannelRegistry The ReceivingChannelRegistry which is
     *                                 used to maintain a mapping from the
     *                                 NetworkChannel to NamedChannel.
     * @param clientId The ClientId of the SwiftClient using this channel.
     */
    public RegexSubscriberChannel(
        String namespace,
        boolean shouldInitiateTcpConnection,
        EventDispatcher eventDispatcher,
        ReceivingChannelRegistry receivingChannelRegistry,
        ClientId clientId)
    {
        //
        // Note that RegexChannels do not actually receive any messages
        // over wire. So, we don't need to create any NetworkChannels for
        // RegexChannels.
        //
        super(namespace, null, null, eventDispatcher, receivingChannelRegistry,
              clientId);

        myShouldSubChannelsInitiateTcpConnection = shouldInitiateTcpConnection;
    }

    /**
     * Returns true if the sub channels for this regex subscription should
     * initiate tcp connection to the publishers.
     */
    public boolean shouldSubChannelsInitiateTcpConnection()
    {
        return myShouldSubChannelsInitiateTcpConnection;
    }

    /**
     * Registers this channel using the specified ResolverClient.
     *
     * @param client The ResolverClient that should register this channel.
     */
    @Override
    public void register(ResolverClient client)
    {
        client.subscribeRegex(this);
    }

    /**
     * Unregisters this channel.
     *
     * @param client The ResolverClient that should unregister this channel.
     *               Must be the same ResolverClient with which the channel
     *               was registered.
     */
    @Override
    public void unregister(ResolverClient client)
    {
        client.unsubscribeRegex(this);
        mySubChannels.clear();
    }

    /**
     * Starts this Regex channel.
     *
     * @param channelId The ID assigned to this channel by our Resolver.
     */
    @Override
    public void start(ChannelId channelId)
    {
        super.start(channelId);
        setStarted(true);
    }

    /**
     * Stops this Regex channel and clears all the subchannels.
     */
    @Override
    public void stop()
    {
        setStarted(false);
        super.stop();
        mySubChannels.clear();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public boolean isDurable()
    {
        return false;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public ChannelDirection direction()
    {
        return ChannelDirection.REGEX_INPUT;
    }

    /**
     * Hooks up a channel that was found to match this channel's regex
     * string. This is called by the ResolverClient when the DomainResolver
     * notifies it about a matching channel; the user doesn't need to use this
     * function.
     *
     * @param channel The channel whose namespace matches this channel's regex
     */
    public void addSubChannel(SubscriberChannel channel)
    {
        mySubChannels.add(channel);
    }

    /**
     * Takes out a channel previously added with addSubChannel(). Does nothing
     * if the channel isn't found.
     *
     * @param channel The channel to remove
     */
    public void removeSubChannel(SubscriberChannel channel)
    {
        mySubChannels.remove(channel);
    }

    /**
     * Checks whether the given SubscriberChannel is present in the active
     * set of subchannels for this RegexSubscriberChannel.
     *
     * @param channel the specified SubscriberChannel.
     * @return true if the given SubscriberChannel is a subchannel of this
     *         regex channel, false otherwise.
     */
    public boolean hasSubChannel(SubscriberChannel channel)
    {
        return mySubChannels.contains(channel);
    }

    /**
     * Returns the collection of active subchannels.
     */
    public Collection<SubscriberChannel> getSubChannels()
    {
        return mySubChannels;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    protected void sendToNetworkChannel(SwiftMessage msg)
    {
        throw new RuntimeException(
            "Cannot send any messages over the RegexSubscriberChannel.");
    }
}
