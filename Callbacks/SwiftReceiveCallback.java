package johnwick771981.smart.swift;

import java.nio.ByteBuffer;

/**
 * Interface for handling messages received over SWIFT. This callback
 * receives messages directly from the SWIFT I/O threads.
 *
 * <p>Note that currently Data, Request, Response messages received only
 * on non-durable namespaces are delivered to this callback. Messages
 * for durable namespaces follow different threading scheme and are
 * delivered via SwiftEventQueueCallback.
 *
 * <p>Note: ByteBuffers delivered to the user via this callback may be
 * reused by SWIFT I/O threads when the control returns.
 *
 * <p>ByteBuffers received will have their positions set to the start of
 * the relevant data. They should not be rewound.
 */
public interface SwiftReceiveCallback
{
    /**
     * Handler for data message received on the subscribed namespace.
     *
     * @param namespace The namespace on which data message is received.
     * @param message The data message received.  Note that after this
     *                method returns, this message may be reused!
     */
    void onReceiveData(String namespace,
                       ByteBuffer message);

    /**
     * Handles the requests received over a namespace.
     *
     * @param namespace The namespace on which the request is received.
     * @param token Unique identifier for the request received. Token
     *              can be null if no response is expected for this request.
     * @param request The request message received.  Note that after this
     *                method returns, this message may be reused!
     */
    void onReceiveRequest(String namespace,
                          RequestToken token,
                          ByteBuffer request);

    /**
     * Handles the responses received over a namespace.
     *
     * @param token The token of the request for which response is received.
     * @param response The response message received.
     *                 Note that after this method returns, this message
     *                 may be reused!
     */
    void onReceiveResponse(RequestToken token,
                           ByteBuffer response);
}
