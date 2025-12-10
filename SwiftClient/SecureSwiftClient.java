
package johnwick771981.smart.swift;

import johnwick771981.common.util.ApplicationDeath;
import johnwick771981.common.util.LogFactory;
import johnwick771981.smart.swift.security.SecuritySegment;
import johnwick771981.smart.swift.security.SwiftCipher;

import java.nio.ByteBuffer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * A wrapper over {@link SwiftClient} to encrypt/decrypt the data.
 */
public class SecureSwiftClient extends SwiftClient
{
    /**
     * The logger.
     */
    private static final Logger LOG = LogFactory.getLogger(SecureSwiftClient.class);

    /**
     * Thread specific {@link SecuritySegment} instance.
     */
    private final ThreadLocal<SecuritySegment> mySecuritySegment = ThreadLocal.withInitial(SecuritySegment::new);

    /**
     * Thread specific byte array.
     */
    private final ThreadLocal<byte[]> myCryptByteArrayCache = new ThreadLocal<>();

    /**
     * A wrapper over the {@link SwiftReceiveCallback} to decrypt the data.
     */
    private class SecureSwiftReceiveCallback implements SwiftReceiveCallback
    {

        /**
         * Wrapped callback for notifying the received
         * data event/request/response events.
         */
        private final SwiftReceiveCallback myReceiveCallback;

        /**
         * CTOR
         */
        SecureSwiftReceiveCallback(SwiftReceiveCallback receiveCallback)
        {
            myReceiveCallback = receiveCallback;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveData(String namespace,
                                  ByteBuffer message)
        {
            message = decodeMessage(namespace,
                                    message);
            if (message != null) {
                myReceiveCallback.onReceiveData(namespace,
                                                message);
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveRequest(String namespace,
                                     RequestToken token,
                                     ByteBuffer request)
        {
            request = decodeMessage(namespace,
                                    request);
            if (request != null) {
                myReceiveCallback.onReceiveRequest(namespace,
                                                   token,
                                                   request);
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveResponse(RequestToken token,
                                      ByteBuffer response)
        {
            String namespace = getSubscriberNamespace(token);
            response = decodeMessage(namespace,
                                     response);
            if (response != null) {
                myReceiveCallback.onReceiveResponse(token,
                                                    response);
            }
        }
    }

    /**
     * A wrapper over the {@link SwiftEventQueueCallback} to decrypt the data.
     */
    private class SecureSwiftEventQueueCallback implements SwiftEventQueueCallback
    {

        /**
         * Wrapped callback for notifying the received
         * data event/request/response events.
         */
        private final SwiftEventQueueCallback myEventQueueCallback;

        /**
         * CTOR
         */
        SecureSwiftEventQueueCallback(SwiftEventQueueCallback eventQueueCallback)
        {
            myEventQueueCallback = eventQueueCallback;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveData(String namespace,
                                  ByteBuffer message,
                                  int messageNum)
        {
            message = decodeMessage(namespace,
                                    message);
            if (message != null) {
                myEventQueueCallback.onReceiveData(namespace,
                                                   message,
                                                   messageNum);
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveRequest(String namespace,
                                     RequestToken token,
                                     int sessionKey,
                                     ByteBuffer request,
                                     String authenticatedUser)
        {
            request = decodeMessage(namespace,
                                    request);
            if (request != null) {
                myEventQueueCallback.onReceiveRequest(namespace,
                                                      token,
                                                      sessionKey,
                                                      request,
                                                      authenticatedUser);
            }
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void onReceiveResponse(RequestToken token,
                                      int sessionKey,
                                      ByteBuffer response)
        {
            String namespace = getSubscriberNamespace(token);
            response = decodeMessage(namespace,
                                     response);
            if (response != null) {
                myEventQueueCallback.onReceiveResponse(token,
                                                       sessionKey,
                                                       response);
            }
        }

    }

    /**
     * Decrypts {@link SwiftReceiveCallback} related events if the flag is
     * true.
     */
    private final boolean myDecodeReceiveCb;

    /**
     * Decrypts {@link SwiftEventQueueCallback} related events if the flag is
     * true.
     */
    private final boolean myDecodeEventQueueCb;

    /**
     * CTOR
     */
    public SecureSwiftClient()
    {
        this(true, true);
    }

    /**
     * CTOR
     */
    public SecureSwiftClient(boolean decodeReceiveCb, boolean decodeEventQueueCb)
    {
        myDecodeReceiveCb = decodeReceiveCb;
        myDecodeEventQueueCb = decodeEventQueueCb;
    }

    /**
     * Wraps {@link SwiftReceiveCallback} if the decode event receive
     * callback is enabled.
     */
    @Override
    public void setSwiftReceiveCallback(SwiftReceiveCallback callback)
    {
        if (myDecodeReceiveCb) {
            callback = new SecureSwiftReceiveCallback(callback);
        }
        super.setSwiftReceiveCallback(callback);
    }

    /**
     * Wraps {@link SwiftEventQueueCallback} if the decode event queue
     * callback is enabled.
     */
    @Override
    public void setSwiftEventQueueCallback(SwiftEventQueueCallback callback)
    {
        if (myDecodeEventQueueCb) {
            callback = new SecureSwiftEventQueueCallback(callback);
        }
        super.setSwiftEventQueueCallback(callback);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void send(final String namespace,
                     byte[] message,
                     int offset,
                     int length)
    {
        SecuritySegment segment = null;
        if (SwiftCipher.shouldSecure(namespace)) {
            segment = mySecuritySegment.get();
            segment.init(namespace);
            SwiftCipher encodeCipher = SwiftCipher.getEncodeCipher(namespace);
            byte[] output = expandCachedByteArrayIfRequired(length);
            int outputLength = encodeCipher.crypt(message,
                                                  offset,
                                                  length,
                                                  output,
                                                  0,
                                                  segment);
            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Encoded data input length: " +
                             length +
                             " and output length:"
                             + outputLength);
            }
            if (outputLength != 0) {
                message = output;
                offset = 0;
                length = outputLength;
            }
        }
        super.send(namespace,
                   message,
                   offset,
                   length,
                   segment);
    }

    /**
     * {@inheritDoc}
     */
    public RequestToken request(final String namespace,
                                byte[] request,
                                int offset,
                                int length,
                                final boolean isExpectingResponse)
    {
        SecuritySegment segment = null;
        if (SwiftCipher.shouldSecure(namespace)) {
            segment = mySecuritySegment.get();
            segment.init(namespace);
            SwiftCipher encryptCipher = SwiftCipher.getEncodeCipher(namespace);
            byte[] output = expandCachedByteArrayIfRequired(length);
            int outputLength = encryptCipher.crypt(request,
                                                   offset,
                                                   length,
                                                   output,
                                                   0,
                                                   segment);
            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Encoded data input length: " +
                             length +
                             " and output length:"
                             + outputLength);
            }
            if (outputLength != 0) {
                request = output;
                offset = 0;
                length = outputLength;
            }
        }
        return super.request(namespace,
                             request,
                             offset,
                             length,
                             isExpectingResponse,
                             segment);
    }

    /**
     * {@inheritDoc}
     */
    public void respond(final RequestToken requestToken,
                        byte[] response,
                        int offset,
                        int length)
    {
        SecuritySegment segment = null;
        String namespace = getPublisherNamespace(requestToken);
        if (SwiftCipher.shouldSecure(namespace)) {
            segment = mySecuritySegment.get();
            segment.init(namespace);
            SwiftCipher encryptCipher = SwiftCipher.getEncodeCipher(namespace);
            byte[] output = expandCachedByteArrayIfRequired(length);
            int outputLength = encryptCipher.crypt(response,
                                                   offset,
                                                   length,
                                                   output,
                                                   0,
                                                   segment);
            if (LOG.isLoggable(Level.FINE)) {
                LOG.fine("Encoded data input length: " +
                             length +
                             " and output length:"
                             + outputLength);
            }
            if (outputLength != 0) {
                response = output;
                offset = 0;
                length = outputLength;
            }
        }
        super.respond(requestToken,
                      response,
                      offset,
                      length,
                      segment);
    }

    /**
     * Creates a thread specific byte array, which is used for encryption
     * or decryption.
     */
    private byte[] expandCachedByteArrayIfRequired(int length)
    {
        byte[] cryptByteArray = myCryptByteArrayCache.get();
        length += SecuritySegment.MAX_SECURITY_SEGMENT_SIZE;
        if (cryptByteArray == null || cryptByteArray.length < length) {
            final int minCryptByteArraySize = 128 * 1024;
            if (length < minCryptByteArraySize) {
                length = minCryptByteArraySize;
            }
            cryptByteArray = new byte[length];
            myCryptByteArrayCache.set(cryptByteArray);
        }
        return cryptByteArray;
    }

    /**
     * Decodes the message by using the various security operations
     * like decryption, MAC verification, etc...
     */
    protected ByteBuffer decodeMessage(String namespace,
                                       ByteBuffer message)
    {
        int ipPosition = message.position();
        byte versionByte = message.get();
        message.position(ipPosition);
        if (SwiftCipher.shouldSecure(namespace)) {
            if (versionByte != SecuritySegment.VERSION_ID) {
                throw new ApplicationDeath("Secured namespace " +
                                               namespace +
                                               " unencrypted content received, header " +
                                               versionByte +
                                               ", stopping the application.");
            }
        }
        else {
            return message;
        }
        if (LOG.isLoggable(Level.FINE)) {
            LOG.fine("Decrypting a message received on namespace: " +
                         namespace);
        }
        SwiftCipher decodeCipher = SwiftCipher.getDecodeCipher(namespace);
        assert decodeCipher != null;
        SecuritySegment segment = mySecuritySegment.get();
        segment.init(namespace, message);
        byte[] output = expandCachedByteArrayIfRequired(message.remaining());
        int outputLength = decodeCipher.crypt(message,
                                              output,
                                              0,
                                              segment);
        if (outputLength != 0) {
            message.position(ipPosition);
            message.limit(ipPosition + outputLength);
            message.put(output,
                        0,
                        outputLength);
        }
        message.position(ipPosition);
        return message;
    }
}
