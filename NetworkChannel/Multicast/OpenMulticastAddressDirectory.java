
package johnwick771981.smart.swift;

import java.util.ArrayList;
import java.util.List;

/**
 * This directory decides the multicast address to be assigned to a namespace
 * which does not have any explicit multicast address mapping specified in the
 * configuration file. The multicast address for such a namespace is selected
 * from the open range based on its hashcode.
 */
public class OpenMulticastAddressDirectory
{
    /**
     * Octets per internet address.  In IPv4, this is 4.
     */
    private static final int OCTETS_PER_ADDRESS = 4;

    /**
     * The literal delimiter between internet address octets.
     */
    private static final char OCTET_SEPARATOR = '.';

    /**
     * Regular expression for the delimiter between internet address octets.
     */
    private static final String OCTET_SEPARATOR_REGEX = "\\" + OCTET_SEPARATOR;

    /**
     * The available "open" multicast addresses.  These addresses are used
     * when a namespace is not explicitly bound to a multicast address.
     */
    private static final List<String> myOpenMulticastAddresses =
        createOpenMulticastAddresses(SwiftProperties.getMcastAddressLow(),
                                     SwiftProperties.getMcastAddressHigh());

    /**
     * Creates a list of strings representing open multicast addresses
     * based on a [lo, hi] range.
     *
     * @param mcAddrLo The lower bound of the address range, inclusive.
     * @param mcAddrHi The upper bound of the address range, inclusive.
     * @return The list of all members in [lo, hi] instantiated as Strings.
     */
    private static List<String> createOpenMulticastAddresses(
            String mcAddrLo, String mcAddrHi)
    {
        String[] octetsLo = mcAddrLo.split(OCTET_SEPARATOR_REGEX);
        String[] octetsHi = mcAddrHi.split(OCTET_SEPARATOR_REGEX);

        if (octetsLo.length != OCTETS_PER_ADDRESS
            || octetsHi.length != OCTETS_PER_ADDRESS)
        {
            throw new RuntimeException("multicast addresses must have "
                + OCTETS_PER_ADDRESS + " octets each, currently: "
                + mcAddrLo + " and " + mcAddrHi);
        }

        // make sure that all octets match except for the last one
        //
        // NOTE: this is not a fundamental limit, it can be expanded
        // to support more non-matching octets, but right now
        // varying the last octet should be sufficient
        for (int i = 0; i < OCTETS_PER_ADDRESS - 1; i++) {

            if (!octetsLo[i].equals(octetsHi[i])) {
                throw new RuntimeException("top " + (OCTETS_PER_ADDRESS - 1)
                    + " octets in multicast address must match, currently: "
                    + mcAddrLo + " and " + mcAddrHi);
            }
        }

        // extract the common prefix
        int endIndex = mcAddrLo.lastIndexOf(OCTET_SEPARATOR) + 1;
        String prefix = mcAddrLo.substring(0, endIndex);

        int lo = Integer.parseInt(octetsLo[OCTETS_PER_ADDRESS - 1]);
        int hi = Integer.parseInt(octetsHi[OCTETS_PER_ADDRESS - 1]);

        if (lo > hi) {
            throw new RuntimeException("lower bound multicast address "
                + mcAddrLo + " is higher than upper bound multicast"
                + " address" + mcAddrHi);
        }

        // iterate across the range of the last octet to construct the result
        List<String> result = new ArrayList<>();
        for (int i = lo; i <= hi; i++) {
            result.add(prefix + i);
        }

        return result;
    }

    /**
     * Gets the multicast address to be used for the given namespace from the
     * open address range.
     *
     * @param namespace The given namespace.
     */
    public static String getOpenMulticastAddress(String namespace)
    {
        int index = Math.abs(
            namespace.hashCode() % myOpenMulticastAddresses.size()
        );
        return myOpenMulticastAddresses.get(index);
    }
}
