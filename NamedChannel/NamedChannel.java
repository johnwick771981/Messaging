
package johnwick771981.smart.swift;

/**
 * A NamedChannel is a named wrapper around underlying NetworkChannels.
 * The user just needs to call register() and unregister() to turn the
 * channel on and off.
 */
public interface NamedChannel
{
    /**
     * Callback interface to deliver flush related notifications from
     * this channel. This is to be implemented by the flusher which flushes
     * this channel using {@link NamedChannel#flush(Flusher, long)}.
     */
    interface Flusher
    {
        /**
         * Callback indicating that the given channel has been flushed
         * with the given success status.
         *
         * @param channel The channel which was flushed.
         * @param success Flag indicating if flush is succeeded.
         */
        void flushDone(NamedChannel channel, boolean success);
    }

   /**
    * Return the namespace of this channel. Two channels with the same
    * namespace will be able to communicate with each other, provided
    * that their underlying transport types are the same, and their
    * multicast addresses are the same (if using multicast).
    */
    String getNamespace();

    /**
     * Returns the ChannelId associated with this channel.
     */
    ChannelId getChannelId();

    /**
     * Registers this channel for either publishing or subscribing,
     * depending on whether this is an Input or Output channel. After
     * this is called, it is expected that sending/receiving will
     * work for this channel.
     *
     * @param client The ResolverClient to use to register this channel.
     */
    void register(ResolverClient client);

    /**
     * Unregisters this channel, reporting to the ResolverClient. After
     * this is called, it is expected that sending/receiving will no
     * longer work for this channel, unless register() is called again.
     *
     * @param client The ResolverClient to use to unregister this channel
     *               (must be the same as the one used to register it).
     */
    void unregister(ResolverClient client);

    /**
     * Starts sending or receiving based on whether this is called in the
     * PublisherChannel or SubscriberChannel context. This method is only
     * invoked by the ResolverClient which is managing this channel.
     *
     * @param channelId The ChannelId assigned to this channel.
     */
    void start(ChannelId channelId);

    /**
     * Flush this channel and callback the given flusher with the
     * flush status.
     */
    void flush(Flusher flusher, long timeoutMs);

    /**
     * Stops sending or receiving based on whether this is called in the
     * PublisherChannel or SubscriberChannel context. This method is only
     * invoked by the ResolverClient which is managing this channel.
     */
    void stop();

    /**
     * Return true if start() has been called most recently;
     * false if stop() has been called most recently. This method
     * is used by the ResolverClient; there is typically no need for
     * the user to use it.
     */
    boolean isStarted();

    /**
     * Returns true if this channel is durable, false otherwise.
     */
    boolean isDurable();

    /**
     * The direction in which data flows on the channel.
     */
    NamedChannelDatabase.ChannelDirection direction();
}
