
package johnwick771981.smart.swift;

/**
 * An adapter that is used to expose the durable SWIFT services to
 * the clients.
 */
public interface DurableSwiftAdapter
{
    /**
     * Asserts that the publisher has sent messages at least till the
     * given message number for the specified durable namespace. This
     * method also acknowledges the receipt of messages till given
     * message number.
     *
     * @param namespace  The namespace for which user wants to assert and
     *                   ack highest message number.
     * @param messageNum The message number up to which we want to assert and
     *                   acknowledge publisher's transmissions.
     */
    public void assertAndAckMsgNum(String namespace, int messageNum);

    /**
     * Replays the most recently transmitted message for the specified
     * durable namespace.
     *
     * @param namespace The namespace on which the publisher should replay
     *                  its most recent message.
     */
    public void replayMostRecentMessage(String namespace);

    /**
     * Replays all the messages from publisher logs for the specified
     * namespace.
     *
     * @param namespace The namespace on which the publisher should replay
     *                  all messages from its logs.
     */
    public void replayAllMessagesFromLogs(String namespace);

    /**
     * Acknowledges the transmissions up to the given message number
     * on the specified namespace.
     *
     * @param namespace  The namespace on which we want to acknowledge the
     *                   transmissions.
     * @param messageNum The message number up to which we are acknowledging
     *                   the receipt of messages.
     */
    public void ackTransmission(String namespace, int messageNum);

    /**
     * Requests retransmission of the most recent message from publisher
     * on the given namespace.
     *
     * @param namespace The namespace for which the most recent message
     *                  is to be requested.
     */
    public void requestMostRecentMessage(String namespace);
}
