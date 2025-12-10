

package johnwick771981.smart.swift;

import johnwick771981.common.util.ByteBufferPool;

/**
 * A wrapper over johnwick771981.common.util.ByteBufferPool to meet the requirements
 * of SWIFT. Since ByteBufferPool is used extensively across SWIFT, we maintain
 * a singleton instance of ByteBufferPool which can be shared across different
 * layers in SWIFT.
 */
public class SwiftByteBufferPool
{
    /**
     * Singleton instance of ByteBufferPool.
     */
    private static final ByteBufferPool ourSharedPool = new ByteBufferPool(
        ByteBufferPoolProperties.get32BytesPoolSize(),
        ByteBufferPoolProperties.get64BytesPoolSize(),
        ByteBufferPoolProperties.get128BytesPoolSize(),
        ByteBufferPoolProperties.get256BytesPoolSize(),
        ByteBufferPoolProperties.get512BytesPoolSize(),
        ByteBufferPoolProperties.get1024BytesPoolSize(),
        ByteBufferPoolProperties.get2048BytesPoolSize(),
        ByteBufferPoolProperties.get4096BytesPoolSize(),
        ByteBufferPoolProperties.get64KBytesPoolSize(),
        ByteBufferPoolProperties.get128KBytesPoolSize(),
        ByteBufferPoolProperties.get256BytesPoolSize(),
        ByteBufferPoolProperties.get512KBytesPoolSize(),
        ByteBufferPoolProperties.get1MBytesPoolSize());

    /**
     * Returns the singleton instance of ByteBufferPool.
     */
    public static ByteBufferPool shared()
    {
        return ourSharedPool;
    }
}
