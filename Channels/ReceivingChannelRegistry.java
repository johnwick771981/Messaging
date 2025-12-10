
package johnwick771981.smart.swift;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Registry which maintains the mapping from NetworkChannel to the
 * corresponding NamedChannel which is registered to receive messages
 * arrived on that NetworkChannel.
 */
public class ReceivingChannelRegistry
{
    /**
     * Associates NetworkChannels with a NamedChannel that is supposed
     * to receive messages on that NetworkChannel.
     */
    private final ConcurrentMap<NetworkChannel, NamedChannel>
        myNetworkChannelToNamedChannelMap = new ConcurrentHashMap<>();

    /**
     * Associates a NamedChannel with the given NetworkChannel. The
     * NamedChannel will then receive any messages received by
     * that NetworkChannel.
     *
     * <p>Does nothing if the channels were already connected.</p>
     */
    public void register(NetworkChannel networkChannel,
                         NamedChannel namedChannel)
    {
        NamedChannel old = myNetworkChannelToNamedChannelMap.putIfAbsent(
            networkChannel,
            namedChannel
        );

        if (old != null && !old.equals(namedChannel)) {
            throw new RuntimeException("Assigning multiple NamedChannels");
        }
    }

    /**
     * Disconnects the given NetworkChannel.
     * Does nothing if the channel was already disconnected.
     */
    public void unregister(NetworkChannel networkChannel)
    {
        myNetworkChannelToNamedChannelMap.remove(networkChannel);
    }

    /**
     * Returns the NamedChannel associated with the given NetworkChannel.
     *
     * @param networkChannel The NetworkChannel.
     * @return The NamedChannel associated with the given NetworkChannel.
     */
    public NamedChannel getRegisteredChannel(NetworkChannel networkChannel)
    {
        return myNetworkChannelToNamedChannelMap.get(networkChannel);
    }
}
