
package johnwick771981.smart.swift;

/**
 * Interface for handling the namespace status changes received from
 * SWIFT. Note that these namespace status changes are delivered only
 * for durable namespaces.
 */
public interface SwiftNamespaceStatusCallback
{
    /**
     * Handler for the namespace UP notification on the given namespace.
     *
     * @param namespace  The namespace which is marked UP.
     * @param messageNum The next expected message number on this namespace.
     */
    public void namespaceUp(String namespace, int messageNum);

    /**
     * Handler for the namespace DOWN notification on the given namespace.
     *
     * @param namespace  The namespace which is marked DOWN.
     * @param messageNum The next expected message number on this namespace.
     */
    public void namespaceDown(String namespace, int messageNum);

    /**
     * Handler for the domain UP notification for the given domain.
     *
     * @param domain The domain name whose status is changed to UP.
     */
    public void domainUp(String domain);

    /**
     * Handler for the domain DOWN notification for the given domain.
     *
     * @param domain The domain name whose status is changed to DOWN.
     */
    public void domainDown(String domain);

    /**
     * Callback to indicate that a gap has been detected on the
     * given namespace.
     *
     * @param namespace   The namespace on which a gap is detected.
     * @param startMsgNum Starting message number in the detected gap.
     * @param endMsgNum   Ending message number in the detected gap.
     */
    public void gapDetected(String namespace, int startMsgNum, int endMsgNum);

    /**
     * Callback to indicate that a gap has been recovered on the
     * given namespace.
     *
     * @param namespace  The namespace on which the gap is recovered.
     * @param messageNum The next expected message number on the given
     *                   namespace.
     */
    public void gapRecovered(String namespace, int messageNum);

    /**
     * Callback to indicate that an unrecoverable gap has been observed
     * on the given namespace.
     *
     * @param namespace   The namespace on which unrecoverable gap is detected.
     * @param startMsgNum The starting message number in the unrecoverable gap.
     * @param endMsgNum   The ending message number in the unrecoverable gap.
     */
    public void unrecoverableGap(String namespace,
                                 int startMsgNum,
                                 int endMsgNum);

    /**
     * Callback to indicate that the message number on the given durable
     * namespace is updated perhaps because it is consumed by SWIFT for
     * internal control messages.
     *
     * <p>This notification guarantees the user application with a proper
     * message sequence on a durable namespace.
     *
     * @param namespace  The namespace on which the message number was updated.
     * @param messageNum The updated message number.
     */
    public void messageNumUpdated(String namespace, int messageNum);
}
