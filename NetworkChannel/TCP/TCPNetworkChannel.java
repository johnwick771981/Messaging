
package johnwick771981.smart.swift;

import johnwick771981.smart.swift.NamedChannelDatabase.TransportType;

import java.util.HashSet;
import java.util.Set;

/**
 * Implements TCP transport for the NetworkChannel interface.
 */
public class TCPNetworkChannel extends NetworkChannel
{
    private static final ClientId[] EMPTY_PEER_LIST = { };

    /**
     * The set of remote clients that may want to receive
     * messages sent through this channel.
     */
    private volatile ClientId[] myRemotePeers = EMPTY_PEER_LIST;

    /**
     * We also store the set of remote clients here, in order to test
     * membership quickly.
     */
    private final HashSet<ClientId> myRemotePeerSet = new HashSet<>();

    /**
     * The underlying networking implementation that allows the channel
     * to send and receive messages.
     */
    private final TCPNetworkLayer myTcpNetworkLayer;

    /**
     * If true, this channel will initiate connections
     * with its remote peers. Otherwise, it will wait for its peers to
     * connect to it, instead.
     */
    private final boolean myShouldInitiateConnection;

    /**
     * Constructor.
     *
     * @param networkLayer The underlying networking implementation that
     *                     allows this channel to send and receive messages.
     * @param eventDispatcher The EventDispatcher instance used by this channel.
     * @param receivingChannelRegistry The ReceivingChannelRegistry which is
     *                                 used to maintain a mapping from the
     *                                 NetworkChannel to NamedChannel.
     */
    public TCPNetworkChannel(TCPNetworkLayer networkLayer,
                             EventDispatcher eventDispatcher,
                             ReceivingChannelRegistry receivingChannelRegistry)
    {
        this(networkLayer, true, eventDispatcher, receivingChannelRegistry);
    }

    /**
     * Constructor.
     *
     * @param networkLayer The underlying networking implementation that
     *                     allows this channel to send and receive messages.
     * @param shouldConnect If true, this channel will initiate connections
     *                      with its remote peers. Otherwise, it waits for
     *                      its peers to do connect, instead. Defaults to
     *                      true.
     * @param eventDispatcher The EventDispatcher instance used by this channel.
     * @param receivingChannelRegistry The ReceivingChannelRegistry which is
     *                                 used to maintain a mapping from the
     *                                 NetworkChannel to NamedChannel.
     */
    public TCPNetworkChannel(TCPNetworkLayer networkLayer,
                             boolean         shouldConnect,
                             EventDispatcher eventDispatcher,
                             ReceivingChannelRegistry receivingChannelRegistry)
    {
        super(networkLayer, eventDispatcher, receivingChannelRegistry,
              networkLayer.getClientId());

        myTcpNetworkLayer = networkLayer;
        myShouldInitiateConnection = shouldConnect;
    }

    /**
     * Adds a new remote client to this channel's client list. Messages
     * sent through this channel will only go to clients that have been
     * added via a call to addRemotePeer().
     *
     * @param peerId The remote client to add.
     */
    public void addRemotePeer(ClientId peerId)
    {
        synchronized (myRemotePeerSet) {
            // First check if we already have this peer in our list.
            // If so, we can simply return and do nothing.
            if (!myRemotePeerSet.add(peerId)) {
                // We already have this peer as a remote peer.
                return;
            }

            // Keep myRemotePeers and myRemotePeerSet consistent.
            myRemotePeers = myRemotePeerSet.toArray(
                new ClientId[myRemotePeerSet.size()]
            );
        }

        //
        // Proceed to open the connection to this peer. Note that
        // it is possible that this channel hasn't yet started
        // if we didn't receive ChannelId message from the resolver
        // yet. However, we still want to proceed with connecting,
        // so that the connection is setup and TCP handshaking
        // completes by the time the channel is started and upper
        // layer flushes buffered messages. This behavior has shown
        // to avoid head loss.
        //
        openConnection(peerId);
    }

    /**
     * Removes a remote client from this channel's client list. That client
     * will no longer receive messages sent through this channel.
     *
     * <p>Does nothing if the client wasn't on the channel's list.
     *
     * @param peerId The remote client to remove.
     */
    public void removeRemotePeer(ClientId peerId)
    {
        synchronized (myRemotePeerSet) {

            if (!myRemotePeerSet.remove(peerId)) {
                // We didn't have the item in our list, so do nothing.
                return;
            }

            // Keep myRemotePeers and myRemotePeerSet consistent.
            myRemotePeers = myRemotePeerSet.toArray(
                new ClientId[myRemotePeerSet.size()]
            );
        }

        closeConnection(peerId);
    }

    /**
     * Clears the set of remote peers for this channel. This is generally
     * used while clearing the state of this channel.
     */
    private void clearRemotePeers()
    {
        synchronized (myRemotePeerSet) {
            if (myRemotePeerSet.isEmpty()) {
                return;
            }

            myRemotePeerSet.clear();
            myRemotePeers = EMPTY_PEER_LIST;
        }
    }

    /**
     * Checks whether a client is present in this channel's
     * list of remote peers.
     */
    public boolean hasRemotePeer(ClientId peerId)
    {
        synchronized (myRemotePeerSet) {
            return myRemotePeerSet.contains(peerId);
        }
    }

    /**
     * Returns a copy of the remote peer set.
     */
    public Set<ClientId> getRemotePeers()
    {
        Set<ClientId> peers = new HashSet<>();

        synchronized (myRemotePeerSet) {
            peers.addAll(myRemotePeerSet);
        }

        return peers;
    }

    /**
     * Stops this channel from sending.
     */
    @Override
    public void stopSending()
    {
        super.stopSending();

        // Do not close our connections with peers if this
        // channel is still being used for receiving messages.
        if (!isReceiving()) {
            closeConnections();

            // Now that this channel is stopped completely, clear the
            // remote peers.
            clearRemotePeers();
        }
    }

    /**
     * Stops this channel from receiving and closes connections to the
     * remote peers.
     */
    @Override
    public void stopReceiving()
    {
        stopReceiving(true);
    }

    /**
     * Stops this channel from receiving and closes connection with the
     * remote peers based on the given flag.
     *
     * @param shouldCloseConnections Flag to indicate if we should close
     *                               connections with the remote peers.
     */
    public void stopReceiving(boolean shouldCloseConnections)
    {
        super.stopReceiving();

        // Do not close our connections with peers if this
        // channel is still being used for sending messages.
        if (shouldCloseConnections && !isSending()) {
            closeConnections();

            // Now that this channel is completely stopped, clear the
            // remote peers as well.
            clearRemotePeers();
        }
    }

    /**
     * Enables this channel for receiving requests and registers this
     * TCPNetworkChannel with the NetworkLayer to receive request messages.
     *
     * <p>Note that this should only be invoked from the PublisherChannels
     * that want to receive requests.
     *
     * @param receiveCb The callback that processes request messages received.
     */
    public void startReceivingRequests(SwiftReceiveCallback receiveCb)
    {
        setReceiving(true);
        setReceiveCallback(receiveCb);
        getNetworkLayer().registerPublisherChannel(getId(), this);
    }

    /**
     * Stops this channel from receiving the request messages.
     *
     * <p>Note that this should only be invoked from the output channels
     * which expect to receive requests.
     */
    public void stopReceivingRequests()
    {
        getNetworkLayer().unregisterPublisherChannel(this);
        setReceiving(false);

        // If this channel is not enabled for sending also, close
        // connections with remote peers.
        if (!isSending()) {
            closeConnections();
        }
    }

    /**
     * The type of data on the channel.
     */
    @Override
    public TransportType transportType()
    {
        return TransportType.TCP;
    }

    /**
     * Sends a message on this channel to each client in the channel's
     * remote peer list. Throws an exception if this channel hasn't
     * been configured with an ID yet.
     *
     * @param msg The message to send.
     */
    @Override
    public void send(SwiftMessage msg)
    {
        super.send(msg);

        myTcpNetworkLayer.send(myRemotePeers, msg, getId());
    }

    /**
     * Sends a message on this channel to a specific remote client. If the
     * given client hasn't previously been added via addRemotePeer, this
     * send will fail silently, so be careful.
     *
     * @param clientId The client to send the message to.
     * @param msg The message to send.
     */
    @Override
    public void send(ClientId clientId, SwiftMessage msg)
    {
        super.send(clientId, msg);

        myTcpNetworkLayer.send(clientId, msg, getId());
    }

    /**
     * Opens a connection to the given remote peer if this channel
     * is configured to do so; otherwise, sets us up to expect
     * a connection from that remote peer.
     */
    private void openConnection(ClientId peerId)
    {
        if (myShouldInitiateConnection) {
            myTcpNetworkLayer.connect(peerId);
        }
        else {
            myTcpNetworkLayer.expectConnection(peerId);
        }
    }

    /**
     * Closes this channel's connection to the given remote peer.
     */
    private void closeConnection(ClientId peerId)
    {
        // Tell the network layer to disconnect this channel from the peer.
        myTcpNetworkLayer.disconnect(peerId, myShouldInitiateConnection);
    }

    /**
     * Calls closeConnection(peer) for each currently registered peer.
     */
    private void closeConnections()
    {
        final ClientId[] remotePeers = myRemotePeers;
        for (ClientId peer : remotePeers) {
            closeConnection(peer);
        }
    }
}
