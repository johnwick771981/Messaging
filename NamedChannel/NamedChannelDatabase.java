
package johnwick771981.smart.swift;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In several places we need to have a directory of something or other
 * indexable by a NamedChannel (namespace, direction, transport type)
 * identifiers. This class is a simple implementation of such a data
 * structure.
 *
 * <p>Note that this data structure is thread-safe and can be accessed
 * concurrently from multiple threads.</p>
 *
 * @param <E> The element type
 */
public class NamedChannelDatabase<E>
{
    public static enum TransportType
    {
        TCP      ((byte) 't'),
        MULTICAST((byte) 'm');

        /**
         * The serialized form of the TransportType object.
         */
        public final byte serialForm;

        private TransportType(byte sf)
        {
            serialForm = sf;
        }

        /**
         * Convert from the serialized (byte) form to the
         * corresponding TransportType object.  Will return null
         * if we can't identify the transport type.
         */
        public static TransportType fromSerialForm(byte sf)
        {
            if (sf == TCP.serialForm) {
                return TCP;
            }
            else if (sf == MULTICAST.serialForm) {
                return MULTICAST;
            }
            else {
                return null;
            }
        }
    }

    public static enum ChannelDirection
    {
        OUTPUT,
        INPUT,
        REGEX_INPUT
    }

    /**
     * Cache this array so that we don't need to keep creating new copies.
     */
    private static final NamedChannelDatabase.TransportType[] ourTransportTypes =
        NamedChannelDatabase.TransportType.values();

    private static final int NUM_CHANNEL_TYPES =
        ourTransportTypes.length
        * NamedChannelDatabase.ChannelDirection.values().length;

    /**
     * The underlying data structure is just an array of maps
     * from namespace string to element. We have one map for each
     * (transport, direction) channel type.
     */
    private final Map<String, E>[] myChannelMaps;

    public NamedChannelDatabase()
    {
        @SuppressWarnings("unchecked")
        Map<String, E>[] channelMaps =
            new ConcurrentHashMap[NUM_CHANNEL_TYPES];

        for (int i = 0; i < NUM_CHANNEL_TYPES; ++i) {
            channelMaps[i] = new ConcurrentHashMap<>();
        }

        myChannelMaps = channelMaps;
    }

    /**
     * Gets the appropriate map for the given (transport, direction)
     * channel type identifier.
     *
     * @param transportType The transport type of the channel we want.
     * @param channelDirection The direction of the channel we want.
     * @return The corresponding map from channel names to elements.
     */
    private Map<String, E> getChannelMap(TransportType transportType,
                                         ChannelDirection channelDirection)
    {
        return myChannelMaps[transportType.ordinal()
               + (ourTransportTypes.length * channelDirection.ordinal())];
    }

    /**
     * Gets the element corresponding to the given (namespace, direction,
     * transport) identifier.
     */
    public E get(String name, ChannelDirection channelDirection,
                 TransportType transportType)
    {
        return getChannelMap(transportType, channelDirection).get(name);
    }

    /**
     * Puts in an element corresponding to the given (namespace, direction,
     * transport) identifier.
     */
    public void put(String name, ChannelDirection channelDirection,
                    TransportType transportType, E object)
    {
        getChannelMap(transportType, channelDirection).put(name, object);
    }

    /**
     * Removes the element corresponding to the given (namespace, direction,
     * transport) identifier.
     */
    public E remove(String name, ChannelDirection channelDirection,
                    TransportType transportType)
    {
        return getChannelMap(transportType, channelDirection).remove(name);
    }

    /**
     * Gets the set of namespace names currently in this database for the given
     * (direction, transport) channel type identifier.
     *
     * @return The set of namespace strings currently in the database.
     */
    public Set<String> nameSet(ChannelDirection channelDirection,
                               TransportType transportType)
    {
        return getChannelMap(transportType, channelDirection).keySet();
    }
}
