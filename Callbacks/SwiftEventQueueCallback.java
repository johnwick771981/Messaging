
package johnwick771981.smart.swift;

import java.nio.ByteBuffer;

/**
 * Interface for handling received messages in the SWIFT
 * EventQueue thread (also known as the EventDispatcher thread).
 *
 * <p>Note that we currently deliver data, request and response messages
 * only for durable namespaces to this callback since these messages
 * get dispatched to EventDispatcher thread. Messages received on
 * non-durable namespaces are delivered directly from SWIFT I/O threads
 * to the user via {@link SwiftReceiveCallback} instead. In future,
 * we may want to add support to deliver non-durable messages also in
 * EventDispatcher thread.
 *
 * <p>SWIFT currently doesn't reuse ByteByffers delivered to the application
 * using this callback. So, user need not create a copy of these messages
 * and can safely use them even after this callback returns.
 *
 * <p>ByteBuffers received will have their positions set to the start of
 * the relevant data. They should not be rewound.
 */
public interface SwiftEventQueueCallback
{
    /**
     * Handler for data message received on a durable namespace.
     *
     * <p>Note that the received message number is a {@link MessageNum}
     * which contains a session key and sequence number.</p>
     *
     * @param namespace The namespace on which data message is received.
     * @param message The data message received.
     * @param messageNum {@link MessageNum} of the received message.
     */
    void onReceiveData(String namespace,
                       ByteBuffer message,
                       int messageNum);

    /**
     * Handles the requests received on a durable namespace.
     *
     * @param namespace The namespace on which the request is received.
     * @param token Unique identifier for the request received. Token
     *              can be null if no response is expected for this request.
     * @param sessionKey The session key received in the request.
     * @param request The request message received.
     * @param authenticatedUser The authenticated user who sent the request.
     */
    void onReceiveRequest(String namespace,
                          RequestToken token,
                          int sessionKey,
                          ByteBuffer request,
                          String authenticatedUser);

    /**
     * Handles the responses received on a durable namespace.
     *
     * @param token The token of the request for which response is received.
     * @param sessionKey The session key received in the response.
     * @param response The response message received.
     */
    void onReceiveResponse(RequestToken token,
                           int sessionKey,
                           ByteBuffer response);
}
