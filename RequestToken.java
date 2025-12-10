
package johnwick771981.smart.swift;

import johnwick771981.common.io.Encodings;
import johnwick771981.common.primitive.PrimitiveTypeUtils;

import java.io.IOException;

import java.nio.ByteBuffer;

import java.util.concurrent.ArrayBlockingQueue;

/**
 * @see ResponseChannel
 */
public class RequestToken
{
    /**
     * Maximum size of the RequestToken pool.
     */
    private static final int POOL_SIZE = 1000;

    /**
     * Pool of RequestTokens.
     */
    private static final ArrayBlockingQueue<RequestToken> ourPool =
        new ArrayBlockingQueue<>(POOL_SIZE);

    /**
     * Each RequestToken has a unique (per-process) numeric ID.
     */
    private long myRequestId;

    /**
     * The ClientId of the client that created this request.
     */
    private ClientId myRequestingClient;

    /**
     * Constructor.
     */
    private RequestToken(long requestId, ClientId requestingClient)
    {
        myRequestId = requestId;
        myRequestingClient = requestingClient;
    }

    /**
     * Returns a RequestToken with the given request id and
     * requestor's ClientId.
     *
     * @param requestId The request id of this token.
     * @param requestingClient The ClientId of the requestor.
     */
    public static RequestToken getInstance(
        long requestId, ClientId requestingClient)
    {
        RequestToken token = ourPool.poll();

        if (token == null) {
            return new RequestToken(requestId, requestingClient);
        }
        else {
            token.setId(requestId);
            token.setRequestingClient(requestingClient);
            return token;
        }
    }

    public long getId()
    {
        return myRequestId;
    }

    private void setId(long requestId)
    {
        myRequestId = requestId;
    }

    public ClientId getRequestingClient()
    {
        return myRequestingClient;
    }

    private void setRequestingClient(ClientId clientId)
    {
        myRequestingClient = clientId;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public int hashCode()
    {
        // Include the requesting client's hash code also in our
        // hash calculation to keep it unique.
        return PrimitiveTypeUtils.HashCode.get(
            myRequestId ^ myRequestingClient.hashCode());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public boolean equals(Object obj)
    {
        if (!(obj instanceof RequestToken)) {
            return false;
        }

        RequestToken token = (RequestToken) obj;

        return myRequestId == token.myRequestId
            && myRequestingClient.equals(token.myRequestingClient);
    }

    /**
     * Serializes a RequestToken to a ByteBuffer in a compact form.
     *
     * @param buf The buffer to write this RequestToken to.
     */
    public void write(ByteBuffer buf)
    {
        Encodings.putSVarint64(buf, myRequestId);

        // We don't need to include the application id in ClientId.
        myRequestingClient.write(buf, false);
    }

    /**
     * Deserializes a RequestToken from a ByteBuffer.
     *
     * @param buf The buffer to read from.
     * @return A new RequestToken constructed from the buffer.
     */
    public static RequestToken read(ByteBuffer buf)
    {
        try {
            return getInstance(
                Encodings.getSVarint64(buf),
                ClientId.read(buf));
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Returns the length in bytes of the space this object
     * takes up in a ByteBuffer.
     *
     * @return The serialized length of this object, in bytes.
     */
    public int getSerializedLength()
    {
        return Encodings.computeSVarint64Size(myRequestId) +
               ClientId.getSerializedLengthWithoutAppId();
    }

    /**
     * Release this RequestToken to the pool.
     */
    public void releaseInstance()
    {
        myRequestId = 0;
        myRequestingClient = null;
        ourPool.offer(this);
    }

    @Override
    public String toString()
    {
        return getClass().getSimpleName()
               + "<" + myRequestingClient + ":" + myRequestId + ">";
    }
}
