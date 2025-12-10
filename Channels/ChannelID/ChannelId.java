

package johnwick771981.smart.swift;

import johnwick771981.common.io.Encodings;

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * A unique numeric identifier for a NetworkChannel. Two NetworkChannels
 * with the same transport type and ChannelId can communicate with each
 * other.
 *
 * <p>Because of the way IDs are assigned by our DomainResolver system,
 * a single integer isn't enough to ensure that IDs are globally unique;
 * instead, ChannelIds are sequences of (usually one or two) integers.
 * In any set of applications that use the same CentralResolver, all
 * namespaces across all domains are guaranteed to correspond to exactly
 * one unique ChannelId.
 
public abstract class ChannelId
{
    /**
     * The number of ChannelIds to cache.  Note that this MUST
     * be a power of 2.
     */
    private static final int ourCacheLength = 16 * 1024;

    /**
     * We're going to cache ChannelIds here, using their hash codes.
     */
    private static final ChannelId[] ourCache = new ChannelId[ourCacheLength];

    private static final ChannelId ZERO  = obtainSingleElementChannelId( 0);
    private static final ChannelId NEG_1 = obtainSingleElementChannelId(-1);

    /**
     * Get from {@link #ourCache} if there, or else create a new one,
     * store it in {@link #ourCache}, and then return it.
     *
     * <p>Note that since we're not doing anything to properly publish
     * changes to ourCache, it's possible for another thread to take a
     * long time to see our changes.  We're operating on the
     * assumption that it doesn't really matter in practice.
     */
    private static ChannelId obtainSingleElementChannelId(int element)
    {
        int hc = 31 + element;
        int idx = hc & (ourCacheLength - 1);
        ChannelId cached = ourCache[idx];
        if (cached == null ||
            cached.numElements() != 1 ||
            cached.elementAt(0) != element)
        {
            cached = new SingleElementChannelId(element);
            ourCache[idx] = cached;
        }
        return cached;
    }

    /**
     * Get from {@link #ourCache} if there, or else create a new one,
     * store it in {@link #ourCache}, and then return it.
     *
     * <p>Note that since we're not doing anything to properly publish
     * changes to ourCache, it's possible for another thread to take a
     * long time to see our changes.  We're operating on the
     * assumption that it doesn't really matter in practice.
     */
    private static ChannelId obtainDoubleElementChannelId(int element0, int element1)
    {
        int hc = 31 * (31 + element0) + element1;
        int idx = hc & (ourCacheLength - 1);
        ChannelId cached = ourCache[idx];
        if (cached == null ||
            cached.numElements() != 2 ||
            cached.elementAt(0) != element0 ||
            cached.elementAt(1) != element1)
        {
            cached = new DoubleElementChannelId(element0, element1);
            ourCache[idx] = cached;
        }

        return cached;
    }

    /**
     * Get from {@link #ourCache} if there, or else create a new one,
     * store it in {@link #ourCache}, and then return it.
     *
     * <p>Note that since we're not doing anything to properly publish
     * changes to ourCache, it's possible for another thread to take a
     * long time to see our changes.  We're operating on the
     * assumption that it doesn't really matter in practice.
     */
    private static ChannelId obtainArbitraryElementChannelId(int[] elements)
    {
        int hc = 1;
        for (int element : elements) {
            hc = 31 * hc + element;
        }
        int idx = hc & (ourCacheLength - 1);
        ChannelId cached = ourCache[idx];

        boolean cacheOk = cached != null;
        if (cacheOk) {
            // Still need to check for hash collision.

            if (cached.numElements() != elements.length) {
                cacheOk = false;
            }
            else {
                for (int i = 0; i < elements.length; i++) {
                    if (elements[i] != cached.elementAt(i)) {
                        cacheOk = false;
                        break;
                    }
                }
            }
        }
        if (!cacheOk) {
            cached = new ArbitraryElementChannelId(elements);
            ourCache[idx] = cached;
        }

        return cached;
    }

    /**
     * The hashcode of this channelId.  We cache it to avoid computing
     * every time.
     */
    private int myHashCode = 0;

    /**
     * Cache the serialized length of this ChannelId, in bytes.
     */
    private int mySerializedLength = 0;

    /**
     * Creates a new ChannelId with the given integer appended to the
     * end of this ChannelId's sequence.
     *
     * @return A new ChannelId, equal to [my sequence] + n
     */
    public ChannelId append(int n)
    {
        int oldLength = numElements();
        int newLength = oldLength + 1;
        switch (newLength) {
        case 1:
            throw new IllegalStateException("Somehow we had zero elements: "
                                            + this);
        case 2:
            return obtainDoubleElementChannelId(elementAt(0), n);
        default:
            int[] ids = new int[newLength];
            for (int i = 0; i < oldLength; i++) {
                ids[i] = elementAt(i);
            }
            ids[oldLength] = n;
            return obtainArbitraryElementChannelId(ids);
        }
    }

    /**
     * Two ChannelIds are equal iff their integer sequences are
     * identical.
     */
    @Override
    public boolean equals(Object obj)
    {
        if (this == obj) {
            return true;
        }

        if (!(obj instanceof ChannelId)) {
            return false;
        }

        ChannelId that = (ChannelId) obj;
        int thisLength = this.numElements();
        int thatLength = that.numElements();

        if (thisLength != thatLength) {
            return false;
        }

        for (int i = 0; i < thisLength; i++) {
            if (this.elementAt(i) != that.elementAt(i)) {
                return false;
            }
        }

        return true;
    }

    /**
     * Makes a pretty string representation of this ChannelId.
     */
    @Override
    public String toString()
    {
        StringBuilder sb = new StringBuilder();
        sb.append("{ ");

        int length = numElements();
        for (int i = 0; i < length; i++) {
            sb.append(elementAt(i));
            sb.append(" ");
        }

        sb.append("}");

        return sb.toString();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public int hashCode()
    {
        if (myHashCode == 0) {
            int length = numElements();
            int result = 1;
            for (int i = 0; i < length; i++) {
                result = 31 * result + elementAt(i);
            }
            myHashCode = result;
        }

        return myHashCode;
    }

    /**
     * Serializes a ChannelId to a ByteBuffer in a compact form.
     *
     * @param buf The buffer to write this ChannelId to.
     */
    public void write(ByteBuffer buf)
    {
        int length = numElements();
        Encodings.putUVarint32(buf, length);

        for (int i = 0; i < length; i++) {
            Encodings.putSVarint32(buf, elementAt(i));
        }
    }

    /**
     * De-serializes a ChannelId from a ByteBuffer.
     *
     * @param buf The buffer to read from.
     * @return A new ChannelId constructed from the buffer.
     */
    public static ChannelId read(ByteBuffer buf)
    {
        try {
            int length = Encodings.getUVarint32(buf);
            switch (length) {
            case 1:
                return obtainSingleElementChannelId(Encodings.getSVarint32(buf));
            case 2:
                return obtainDoubleElementChannelId(Encodings.getSVarint32(buf),
                                                    Encodings.getSVarint32(buf));
            default:
                int[] ids = new int[length];
                for (int i = 0; i < length; i++) {
                    ids[i] = Encodings.getSVarint32(buf);
                }
                return obtainArbitraryElementChannelId(ids);
            }
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Return a ChannelId to use for the given id.
     */
    public static ChannelId get(int id)
    {
        switch (id) {
        case -1:
            return NEG_1;
        case 0:
            return ZERO;
        default:
            return obtainSingleElementChannelId(id);
        }
    }

    /**
     * The maximum number of bytes required for a ChannelId of the
     * given length.
     */
    public static int getMaximumSerializedLength(int numElements)
    {
        return Encodings.computeUVarint32Size(numElements) +
            numElements * Encodings.MAX_BYTES_FOR_VARINT32;

    }

    /**
     * Returns the length in bytes of the space this object
     * takes up in a ByteBuffer.
     *
     * @return The serialized length of this object, in bytes.
     */
    public int getSerializedLength()
    {
        if (mySerializedLength == 0) {
            // We must not have computed it yet.  Do so now.

            final int len = numElements();
            int sum = Encodings.computeUVarint32Size(len);
            for (int i = 0; i < len; i++) {
                sum += Encodings.computeSVarint32Size(elementAt(i));
            }

            mySerializedLength = sum;
        }

        return mySerializedLength;
    }

    /**
     * Number of elements in the ChannelId.
     */
    protected abstract int numElements();

    /**
     * Return the nth element.
     */
    protected abstract int elementAt(int n);

    /**
     * Optimized for single-id use.
     */
    private static class SingleElementChannelId extends ChannelId
    {
        private final int myId;

        private SingleElementChannelId(int id)
        {
            myId = id;
        }

        @Override
        protected int elementAt(int n)
        {
            if (n == 0) {
                return myId;
            }
            else {
                throw new IndexOutOfBoundsException("Bad index " + n);
            }
        }

        @Override
        protected int numElements()
        {
            return 1;
        }
    }

    /**
     * Optimized for double-id use.
     */
    private static class DoubleElementChannelId extends ChannelId
    {
        private final int myId0;
        private final int myId1;

        private DoubleElementChannelId(int id0, int id1)
        {
            myId0 = id0;
            myId1 = id1;
        }

        @Override
        protected int elementAt(int n)
        {
            switch (n) {
            case 0: return myId0;
            case 1: return myId1;
            default: throw new IndexOutOfBoundsException("Bad index " + n);
            }
        }

        @Override
        protected int numElements()
        {
            return 2;
        }
    }

    /**
     * Arbitrary-element version.
     */
    private static class ArbitraryElementChannelId extends ChannelId
    {
        private final int[] myIds;

        private ArbitraryElementChannelId(int[] ids)
        {
            if (ids.length == 0) {
                throw new IllegalArgumentException(
                    "Cannot create ChannelId with zero elements.");
            }
            if (ids.length > 255) {
                throw new IllegalArgumentException(
                    "Cannot create ChannelId with more than 255 elements.");
            }

            myIds = ids;
        }

        @Override
        protected int elementAt(int n)
        {
            return myIds[n];
        }

        @Override
        protected int numElements()
        {
            return myIds.length;
        }
    }
}
