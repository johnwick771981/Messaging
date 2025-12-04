
package johnwick771981.smart.swift;

import johnwick771981.smart.swift.NamedChannelDatabase.TransportType;

import java.net.InetSocketAddress;

import java.util.HashSet;
import java.util.Set;

/**
 * Implements Multicast transport for the NetworkChannel interface.
 *
 * <p>Note that although sending is done to a specific Multicast address,
 * a MulticastNetworkChannel will receive messages from *any*
 * Multicast address that the NetworkLayer is listening on, provided
 * that the message is tagged with the appropriate ChannelId.
 */
public class MulticastNetworkChannel extends NetworkChannel
{
    /**
     * The multicast address this channel will use to send messages (if
     * it is an output channel) or receive messages (if it is an input
     * channel).
     */
    private final InetSocketAddress myMulticastAddress;

    /**
     * The underlying networking implementation that allows the channel
     * to send and receive messages.
     */
    private final MulticastNetworkLayer myMulticastNetworkLayer;

    /**
     * Set of current publishers for this multicast channel. This is only
     * used by the receiver channels.
     *
     * <p>This set will be used to determine when to start or stop receiving
     * messages for a multicast address from network layer. Since this set is
     * accessed only by EventDispatcher thread, it need to be concurrent.
     */
    private final Set<ClientId> myPublisherSet = new HashSet<>();

    /**
     * Constructor.
     *
     * @param networkLayer The underlying networking implementation that
     *                     allows this channel to send and receive messages.
     * @param mcastAddress The multicast address used by the channel to send or
     *                     receive messages.
     * @param eventDispatcher The EventDispatcher instance used by this channel.
     * @param receivingChannelRegistry The ReceivingChannelRegistry which is
     *                                 used to maintain a mapping from the
     *                                 NetworkChannel to NamedChannel.
     */
    public MulticastNetworkChannel(MulticastNetworkLayer networkLayer,
                                   InetSocketAddress     mcastAddress,
                                   EventDispatcher       eventDispatcher,
                                   ReceivingChannelRegistry receivingChannelRegistry)
    {
        super(networkLayer, eventDispatcher, receivingChannelRegistry,
              networkLayer.getClientId());

        myMulticastNetworkLayer = networkLayer;
        myMulticastAddress = mcastAddress;
    }

    /**
     * Enables this channel for sending.
     */
    @Override
    public void startSending()
    {
        super.startSending();
        checkMulticastNetworkChannel();

        myMulticastNetworkLayer.startSending(myMulticastAddress);
    }

    /**
     * Stops sending messages on this channel.
     */
    @Override
    public void stopSending()
    {
        super.stopSending();
        myMulticastNetworkLayer.stopSending(myMulticastAddress);
    }

    /**
     * Sends a message on the multicast address this channel was configured
     * with. It will be received by all MulticastNetworkChannels on the same
     * multicast address that have the same ID as this one. Throws an exception
     * if this channel has not yet been assigned an ID.
     *
     * @param msg The message to send.
     */
    @Override
    public void send(SwiftMessage msg)
    {
        super.send(msg);

        myMulticastNetworkLayer.send(myMulticastAddress, msg, getId());
    }

    /**
     * Not supported for Multicast.
     */
    @Override
    public void send(ClientId clientId, SwiftMessage msg)
    {
        throw new UnsupportedOperationException(
            "MulticastNetworkChannel doesn't support "
            + "send(ClientId, Message)");
    }

    /**
     * Enables this channel for receiving.
     */
    @Override
    public void startReceiving(SwiftReceiveCallback receiveCb)
    {
        super.startReceiving(receiveCb);
        checkMulticastNetworkChannel();

        //
        // Start receiving at the MulticastNetworkLayer if there are any
        // publishers on this channel already. Note that we call
        // MulticastNetworkLayer.startReceiving() only when we get a
        // notification about any existing publisher on this channel and
        // call stopReceiving() when all the publishers go down. This
        // helps to monitor keep-alive messages on active multicast
        // channels since we listen only to active channels.
        //
        if (!myPublisherSet.isEmpty()) {
            myMulticastNetworkLayer.startReceiving(getId(), myMulticastAddress);
        }
    }

    /**
     * Stops receiving messages on this channel.
     */
    @Override
    public void stopReceiving()
    {
        super.stopReceiving();
        checkMulticastNetworkChannel();

        // If there are any more publishers on this channel, we stop receiving
        // for this multicast address from NetworkLayer and clear the
        // publisher set.
        if (!myPublisherSet.isEmpty()) {
            myMulticastNetworkLayer.stopReceiving(getId(), myMulticastAddress);
            myPublisherSet.clear();
        }
    }

    /**
     * The type of data on the channel.
     */
    @Override
    public TransportType transportType()
    {
        return TransportType.MULTICAST;
    }

    /**
     * Adds the given publisher to this multicast channel.
     *
     * @param clientId The ClientId of the publisher to be added.
     */
    public void addPublisher(ClientId clientId)
    {
        if (myPublisherSet.add(clientId)) {

            // If this is the first publisher on this address and this channel
            // is already started, start receiving at the MulticastNetworkLayer
            // so that it joins the required multicast address.
            if (myPublisherSet.size() == 1 && isReceiving()) {
                myMulticastNetworkLayer.startReceiving(getId(),
                                                       myMulticastAddress);
            }
        }
    }

    /**
     * Remove the given publisher from this multicast channel.
     *
     * @param clientId The ClientId of the publisher to be removed.
     */
    public void removePublisher(ClientId clientId)
    {
        if (myPublisherSet.remove(clientId)) {

            // If this channel is still receiving and the last publisher
            // on this channel has gone down, stop receiving for this
            // multicast address from network layer.
            if (myPublisherSet.isEmpty() && isReceiving()) {
                myMulticastNetworkLayer.stopReceiving(getId(),
                                                      myMulticastAddress);
            }
        }
    }

    /**
     * Provides error checking that the data managed by this class
     * is initialized before use of this channel.
     */
    private void checkMulticastNetworkChannel()
    {
        if (myMulticastAddress == null) {
            throw new IllegalStateException(
                "trying to use a MulticastNetworkChannel without "
                + "setting the multicast address");
        }
    }
}
