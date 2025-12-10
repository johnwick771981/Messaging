

package johnwick771981.smart.swift;

/**
 * This class is used to send response messages using SWIFT. Since responses
 * are sent over a channel with reserved ChannelId, response messages need
 * special handling. Note that responses are always sent over TCP using a
 * a dedicated TCPNetworkChannel.

 */
public class ResponseChannel
{
    /**
     * A dedicated channel factory ID for response messages.
     */
    public static final ChannelId RESPONSE_CHANNEL_ID =
        ChannelId.get(-1);

    /**
     * The dedicated TCPNetworkChannel used to send response messages.
     */
    private final TCPNetworkChannel myResponseChannel;

    /**
     * The network implementation used by myResponseChannel.
     */
    private final TCPNetworkLayer myNetworkLayer;

    /**
     * The constructor initializes the dedicated response channel with
     * the given EventDispatcher and NetworkLayer.
     *
     * @param receiveCb    Callback for processing the response messages.
     * @param networkLayer The underlying NetworkLayer to be used for
     *                     sending and receiving responses.
     * @param eventDispatcher EventDispatcher instance used by this channel.
     * @param receivingChannelRegistry The ReceivingChannelRegistry which is
     *                                 used to maintain a mapping from the
     *                                 NetworkChannel to NamedChannel.
     */
    public ResponseChannel(SwiftReceiveCallback receiveCb,
                           TCPNetworkLayer      networkLayer,
                           EventDispatcher      eventDispatcher,
                           ReceivingChannelRegistry receivingChannelRegistry)
    {
        myNetworkLayer = networkLayer;

        //
        // Note that response channel doesn't have to create a connection
        // to the requestor. This connection would be already there as the
        // requestor would have connected to us for sending requests over
        // TCP. This is probably fine for now but we should change this if
        // we would ever have requests coming in over multicast.
        //
        myResponseChannel =
            new TCPNetworkChannel(myNetworkLayer,
                                  false,
                                  eventDispatcher,
                                  receivingChannelRegistry);

        myResponseChannel.setId(RESPONSE_CHANNEL_ID);

        myResponseChannel.startReceiving(receiveCb);
        myResponseChannel.startSending();
    }

    /**
     * Sends a response to the request corresponding to the given
     * request token.
     *
     * @param token The request token representing the request you're
     * responding to.
     * @param response The response to the request.
     */
    public void respond(RequestToken token,
                        SwiftMessage response)
    {
        ClientId requesterId = token.getRequestingClient();

        //
        // We directly send the response to the requester, and hence we do
        // not add the requester to myResponseChannel. Else, it would remain
        // added to myResponseChannel forever.
        //
        myResponseChannel.send(requesterId, response);
    }
}
