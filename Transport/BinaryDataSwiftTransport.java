
package johnwick771981.smart.swift;

import johnwick771981.common.util.LogFactory;
import johnwick771981.common.util.PrioritizingWorker;
import johnwick771981.common.util.ProcessId;
import johnwick771981.common.util.ValueWeakHashMap;

import johnwick771981.smart.container.BinaryDataEvent;
import johnwick771981.smart.container.Envelope;
import johnwick771981.smart.container.Transport;
import johnwick771981.smart.event.Event;
import johnwick771981.smart.event.PublicationStatusEvent;
import johnwick771981.smart.event.SubscriptionStatusEvent;
import johnwick771981.smart.swift.event.DomainStatusEvent;
import johnwick771981.smart.util.RequestId;

import java.io.DataOutput;
import java.io.IOException;

import java.util.Arrays;
import java.util.Timer;
import java.util.WeakHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Implementation of <code>Transport</code> adapter interface over swift.
 * This transport uses BinaryDataEvents for optimized serialization and
 * deserialization.
 */
public class BinaryDataSwiftTransport extends AbstractSwiftTransport
{
    /**
     * Serialize BinaryDataEvents.
     */
    private static class BinaryDataEventPayloadWriter
        implements PayloadWriter
    {
        private BinaryDataEvent myEvent = null;

        /**
         * Set the BinaryDataEvent that should be serialized.
         */
        public void setEvent(BinaryDataEvent event)
        {
            myEvent = event;
        }

        /**
         * {@inheritDoc}
         */
        @Override
        public void writePayload(DataOutput out) throws IOException
        {
            myEvent.writeUnifiedByteArray(out);
        }
    }

    /* ************************ Constants **************************** */

    /** The Logger.*/
    private static final Logger LOG =
        LogFactory.getLogger(BinaryDataSwiftTransport.class);

    /**
     * The separator used to separate different parts of a namespace.
     */
    private static final String NAMESPACE_SEPARATOR = "/";

    /* ************************ Members **************************** */

    /**
     * The ProcessId of this process.
     */
    private final long myProcessId;

    /**
     * A map between request ids and corresponding request (sent by this
     * application), for use with command/writeWithReply events that expect a
     * reply.
     *
     * <p>Note that this is a ValueWeakHashMap, so, if this process loses
     * interest in the reply to the BinaryDataEvent we sent and drops
     * references to it, the corresponding entries will be GC'ed
     */
    private final ValueWeakHashMap<RequestId, BinaryDataEvent>
        mySenderRequestIdToRequestMap = new ValueWeakHashMap<>();

    /**
     * A map between request and corresponding request id (received by this
     * application), for use with command events that expect a reply.
     *
     * <p>Note that this is a WeakHashMap, so, if the BinaryDataEvent event
     * is dropped by this process during processing, the corresponding entries
     * will be GC'ed.
     */
    private final WeakHashMap<BinaryDataEvent, RequestId>
        myReceiverRequestToRequestIdMap = new WeakHashMap<>();

    /**
     * Reusable PayloadWriter.
     * Note that we're reusing this in a way that assumes that only
     * one thread will be accessing these methods at once.
     */
    private final BinaryDataEventPayloadWriter myPayloadWriter =
        new BinaryDataEventPayloadWriter();

    /* ****************** Initialization ********************** */

    /**
     * Constructor.
     */
    public BinaryDataSwiftTransport()
    {
        super();
        myProcessId = ProcessId.current();
        if (myProcessId == ProcessId.NULL) {
            if (LOG.isLoggable(Level.WARNING)) {
                LOG.log(Level.WARNING,
                        "Cannot determine process id; continuing anyway");
            }
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void init(final PrioritizingWorker worker,
                     final ExceptionHandler   handler,
                     final Timer              timer,
                     final Transport          above,
                     final Transport          below)
    {
        // First initialize our superclass.
        super.init(worker, handler, timer, above, below);

        LOG.info("Initialized BinaryDataSwiftTransport.");
        LOG.info("ProcessId: " + myProcessId + " (" +
                 ProcessId.toString(myProcessId) + ")");
    }

    /* ************************ Downcalls *************************** */

    /**
     * Write the given BinaryDataEvent onto the wire.  If the
     * event is not a BinaryDataEvent, it is loudly dropped.
     *
     * @param subject the namespace on which update is to be sent.
     * @param event   the BinaryDataEvent to be sent
     */
    @Override
    protected void update(String subject, Event event)
    {
        if (!(event instanceof BinaryDataEvent)) {
            LOG.severe("Attempt to update '" + subject + "' with invalid" +
                       " event: " + event + "; skipping update() - events" +
                       " must be of type " + BinaryDataEvent.class.getName());
            return;
        }

        BinaryDataEvent dataEvent = (BinaryDataEvent) event;

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Updating " + subject + ": " + dataEvent);
        }

        myPayloadWriter.setEvent(dataEvent);
        update(subject, myPayloadWriter);
    }

    /**
     * Serializes the write event to byte array and gives the byte array to
     * AbstractSwiftTransport for sending the event on wire.
     *
     * @param subject the namespace to which write event is to be sent.
     * @param event the write event to be serialized
     */
    @Override
    protected void write(String subject, Event event)
    {
        if (!(event instanceof BinaryDataEvent)) {
            LOG.severe("Attempt to write to '" + subject + "' with invalid" +
                       " event: " + event + "; skipping write() - events" +
                       " must be of type " + BinaryDataEvent.class.getName());
            return;
        }

        BinaryDataEvent dataEvent = (BinaryDataEvent) event;

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Writing to " + subject + ": " + dataEvent);
        }

        myPayloadWriter.setEvent(dataEvent);
        write(subject, myPayloadWriter);
    }

    /**
     * Serializes the writeWithReply event to byte array and gives the byte
     * array to AbstractSwiftTransport for sending the event on wire.
     *
     * @param subject the namespace to which request event is to be sent.
     * @param event the writeWithReply event to be serialized
     */
    @Override
    protected void writeWithReply(String subject, Event event)
    {
        if (!(event instanceof BinaryDataEvent)) {
            LOG.severe("Attempt to write to '" + subject + "' with invalid" +
                       " event: " + event + "; skipping write() - events" +
                       " must be of type " + BinaryDataEvent.class.getName());
            return;
        }

        BinaryDataEvent dataEvent = (BinaryDataEvent) event;

        // Assign a request id, so that when we receive the reply, we
        // can find the request that it is for.
        RequestId requestId = RequestId.generate();
        mySenderRequestIdToRequestMap.put(requestId, dataEvent);

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Writing to " + subject + ": " + dataEvent);
        }

        myPayloadWriter.setEvent(dataEvent);
        writeWithReply(subject,
                       myPayloadWriter,
                       requestId);
    }

    /**
     * Serializes the reply event to byte array and gives the byte
     * array to AbstractSwiftTransport for sending the event on wire.
     *
     * @param subject the namespace to which response event is to be sent.
     * @param requestEvent  The event that triggered this reply.
     * @param replyEvent    The reply event.
     */
    @Override
    protected void replyToWrite(String subject, Event requestEvent,
                                Event replyEvent)
    {
        if (!(replyEvent instanceof BinaryDataEvent)) {
            LOG.severe("Attempt to reply to '" + subject + "' with invalid" +
                       " event: " + replyEvent + "; skipping write() - events" +
                       " must be of type " + BinaryDataEvent.class.getName());
            return;
        }

        BinaryDataEvent dataEvent = (BinaryDataEvent) replyEvent;

        // Extract the request id.  Note that we can only send one reply.
        RequestId reqId = myReceiverRequestToRequestIdMap.remove(requestEvent);
        if (reqId == null) {
            LOG.warning("Did not expect to reply to the request event: "
                + requestEvent + " (no request id); dropping event.");
            return;
        }

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Replying to request " + requestEvent +
                    " on " + subject + ": " + dataEvent);
        }

        myPayloadWriter.setEvent(dataEvent);
        replyToWrite(subject, myPayloadWriter, reqId);
    }

    /**
     * Serializes the command event to byte array and gives the byte array to
     * AbstractSwiftTransport for sending the event on wire.
     *
     * @param subject the namespace to which write event is to be sent.
     * @param event the write event to be serialized
     */
    @Override
    protected void command(String subject, Event event)
    {
        if (!(event instanceof BinaryDataEvent)) {
            LOG.severe("Attempt to send command to '" + subject +
		       "' with invalid event: " + event +
                       "; skipping command() - events" +
                       " must be of type " + BinaryDataEvent.class.getName());
            return;
        }

        BinaryDataEvent dataEvent = (BinaryDataEvent) event;

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Command on " + subject + ": " +
                    dataEvent);
        }

        myPayloadWriter.setEvent(dataEvent);
        command(subject, myPayloadWriter);
    }

    /**
     * Serializes the command with reply event to byte array and gives the byte
     * array to AbstractSwiftTransport for sending the event on wire.
     *
     * @param subject the namespace to which command with reply event is to be
                      sent.
     * @param event the command with reply event to be serialized
     */
    @Override
    protected void commandWithReply(String subject, Event event)
    {
        if (!(event instanceof BinaryDataEvent)) {
            LOG.severe("Attempt to send command to '" + subject + "' with" +
                       " invalid event: " + event +
                       "; skipping commandWithReply() - events" +
                       " must be of type " + BinaryDataEvent.class.getName());
            return;
        }

        BinaryDataEvent dataEvent = (BinaryDataEvent) event;

        // Assign a request id, so that when we receive the reply, we
        // can find the request that it is for.
        RequestId requestId = RequestId.generate();
        mySenderRequestIdToRequestMap.put(requestId, dataEvent);

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Command on " + subject + " (" + requestId + "): " +
                    dataEvent);
        }

        myPayloadWriter.setEvent(dataEvent);
        commandWithReply(subject,
                         myPayloadWriter,
                         requestId);
    }

    /**
     * Serializes the reply event for command event to byte array and gives
     * the byte array to AbstractSwiftTransport for sending the event on wire.
     *
     * @param subject the namespace to which response event is to be sent.
     * @param commandEvent The command event that triggered this reply.
     * @param replyEvent The reply event.
     */
    @Override
    protected void replyToCommand(String subject, Event commandEvent,
                                  Event replyEvent)
    {
        if (!(replyEvent instanceof BinaryDataEvent)) {
            LOG.severe("Attempt to reply to command on '" + subject + "'" +
                       " with invalid event: " + replyEvent +
                       "; skipping replyToCommand() - events" +
                       " must be of type " + BinaryDataEvent.class.getName());
            return;
        }

        // Extract the request id.  Note that we can only send one reply.
        RequestId reqId = myReceiverRequestToRequestIdMap.remove(commandEvent);
        if (reqId == null) {
            LOG.warning("Did not expect to reply to the command event: " +
                        commandEvent + " (no request id); dropping event: " +
                        replyEvent
            );
            return;
        }

        BinaryDataEvent dataEvent = (BinaryDataEvent) replyEvent;

        myPayloadWriter.setEvent(dataEvent);
        replyToCommand(subject,
                       myPayloadWriter,
                       reqId);
    }

    /* ********************* Upcalls *************************** */

    /**
     * Creates the event to notify the application about the publication and
     * gives the event to AbstractSwiftTranport.
     *
     * @param subject the namespace that has been published.
     */
    @Override
    protected void publishCb(String subject)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Received publish event for subject: " + subject);
        }

        // XXX - we don't pass on publication status events right now.
        boolean publishStatusEvent = false;
        if (publishStatusEvent) {

            PublicationStatusEvent event =
                new PublicationStatusEvent(subject, true);

            publishCb(subject, event);
        }
    }

    /**
     * Creates the event to notify the application about the unpublication and
     * gives the event to AbstractSwiftTranport.
     *
     * @param subject the namespace that has been unpublished.
     */
    @Override
    protected void unpublishCb(String subject)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Received unpublish event for subject: " + subject);
        }

        // XXX - we don't pass on unpublication status events right now.
        boolean passUnpublicationStatusEvent = false;
        if (passUnpublicationStatusEvent) {

            PublicationStatusEvent event =
                new PublicationStatusEvent(subject, false);

            unpublishCb(subject, event);
        }
    }

    /**
     * Creates the event to notify the application about the subscription and
     * gives the event to AbstractSwiftTranport.
     *
     * @param subject the namespace to which some application is subscribed
     *                to.
     */
    @Override
    protected void subscribeCb(String subject)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Received subscribe event for subject: " + subject);
        }

        // XXX - we don't pass on subscription status events right now.
        boolean passSubscriptionStatusEvent = false;
        if (passSubscriptionStatusEvent) {

            SubscriptionStatusEvent event =
                new SubscriptionStatusEvent(subject, true);

            subscribeCb(subject, event);
        }
    }

    /**
     * Creates the event to notify the application about the unsubscription
     * and gives the event to AbstractSwiftTranport.
     *
     * @param subject the namespace from which some application is
     *                unsubscribed.
     */
    @Override
    protected void unsubscribeCb(String subject)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Received unsubscribe event for subject: " + subject);
        }

        // XXX - we don't pass on unsubscription status events right now.
        boolean passUnsubscriptionStatusEvent = false;
        if (passUnsubscriptionStatusEvent) {

            SubscriptionStatusEvent event =
                new SubscriptionStatusEvent(subject, false);

            unsubscribeCb(subject, event);
        }
    }

    /**
     * Deserializes the update event from byte array and gives the event to
     * AbstractSwiftTransport for sending the event to the upper layers
     *
     * @param message byte array encapsulating the update event.
     */
    @Override
    protected void updateCb(String subject,
                            byte[] message,
                            int    messageOffset,
                            int    msgNum,
                            long   senderProcessId)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Received update on " + subject + ": " +
                    Arrays.toString(message) + ", offset " + messageOffset);
        }

        BinaryDataEvent event = new BinaryDataEvent(message, messageOffset);

        //
        // Update the BinaryDataEvent with the received message number and
        // ProcessId.
        //
        updateDurableHeaderDetails(event,
                                   MessageNum.sessionKey(msgNum),
                                   MessageNum.sequenceNum(msgNum),
                                   senderProcessId);

        updateCb(subject, event);
    }

    /**
     * Deserializes the write event from byte array and gives the event to
     * AbstractSwiftTransport for sending the event to the upper layers
     *
     * @param message byte array encapsulating the write event.
     */
    @Override
    protected void writeCb(String subject,
                           byte[] message,
                           int    messageOffset,
                           int    sessionKey,
                           long   senderProcessId,
                           String authenticatedUser)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Received write on " + subject + ": " +
                    Arrays.toString(message) + ", offset " + messageOffset);
        }

        BinaryDataEvent event = new BinaryDataEvent(message, messageOffset);

        //
        // Update the BinaryDataEvent with the received session key and
        // ProcessId.
        //
        updateDurableHeaderDetails(
            event, sessionKey, SequenceNum.NULL, senderProcessId);

        event.setAuthenticatedUser(authenticatedUser);

        writeCb(subject, event);
    }

    /**
     * Deserializes the request event from byte array and gives the event to
     * AbstractSwiftTransport for sending the event to the upper layers
     *
     * @param message byte array encapsulating the request event.
     * @param authenticatedUser The authenticated user who sent the request.
     */
    @Override
    protected void writeWithReplyCb(String    subject,
                                    byte[]    message,
                                    int       messageOffset,
                                    int       sessionKey,
                                    long      senderProcessId,
                                    RequestId requestId,
                                    String    authenticatedUser)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Received write on " + subject + ": " +
                    Arrays.toString(message) + ", offset " + messageOffset);
        }

        BinaryDataEvent event = new BinaryDataEvent(message, messageOffset);

        //
        // Update the BinaryDataEvent with the received session key and
        // ProcessId.
        //
        updateDurableHeaderDetails(
            event, sessionKey, SequenceNum.NULL, senderProcessId);

        event.setAuthenticatedUser(authenticatedUser);

        myReceiverRequestToRequestIdMap.put(event, requestId);
        writeWithReplyCb(subject, event);
    }

    /**
     * Deserializes the response event from byte array and gives the event to
     * AbstractSwiftTransport for sending the event to the upper layers
     *
     * @param requestId Identifier for reply event.
     * @param message byte array encapsulating the response event.
     */
    @Override
    protected void replyToWriteCb(String subject,
                                  byte[] message,
                                  int    messageOffset,
                                  int    sessionKey,
                                  long   senderProcessId,
                                  RequestId  requestId)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Received reply on " + subject + ": " +
                    Arrays.toString(message) + ", offset " + messageOffset);
        }

        // Locate the request.  If we can't find it, drop the reply.
        BinaryDataEvent request =
            mySenderRequestIdToRequestMap.remove(requestId);
        if (request == null) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Cannot find request " + requestId +
                        "; dropping reply (on " + subject + "): ");
            }
            return;
        }

        BinaryDataEvent reply = new BinaryDataEvent(message, messageOffset);

        //
        // Update the BinaryDataEvent with the received session key and
        // ProcessId.
        //
        updateDurableHeaderDetails(
            reply, sessionKey, SequenceNum.NULL, senderProcessId);

        replyCb(subject, request, reply);
    }

    /**
     * Deserializes the request event from byte array and gives the event to
     * AbstractSwiftTransport for sending the event to the upper layers
     *
     * @param message byte array encapsulating the request event.
     */
    @Override
    protected void readCb(
        String subject,
        byte[] message,
        int messageOffset,
        RequestId requestId)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST, "Received read event");
        }

        throw new UnsupportedOperationException("readCb: not supported");
    }

    /**
     * Deserializes the command event from byte array and gives the event to
     * AbstractSwiftTransport for sending the event to the upper layers
     *
     * @param message byte array encapsulating the write event.
     */
    @Override
    protected void commandCb(String subject,
                             byte[] message,
                             int    messageOffset,
                             int    sessionKey,
                             long   senderProcessId)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST, "Received command on " + subject + ": " +
                    Arrays.toString(message) + ", offset " + messageOffset);
        }

        BinaryDataEvent event = new BinaryDataEvent(message, messageOffset);

        //
        // Update the BinaryDataEvent with the received session key and
        // ProcessId.
        //
        updateDurableHeaderDetails(
            event, sessionKey, SequenceNum.NULL, senderProcessId);

        commandCb(subject, event);
    }

    /**
     * Deserializes the command with reply event from byte array and gives the
     * event to AbstractSwiftTransport for sending the event to the upper layers
     * along with the RequestId that is internal to this process.
     *
     * @param message    byte array encapsulating the request event.
     * @param requestId  is the internal ID of the command with reply.
     */
    @Override
    protected void commandWithReplyCb(String    subject,
                                      byte[]    message,
                                      int       messageOffset,
                                      int       sessionKey,
                                      long      senderProcessId,
                                      RequestId requestId)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST, "Received command with reply event");
        }

        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Received command with reply on " + subject + ": " +
                    Arrays.toString(message) + ", offset " + messageOffset +
                    ", request id = " + requestId);
        }

        BinaryDataEvent event = new BinaryDataEvent(message, messageOffset);
        myReceiverRequestToRequestIdMap.put(event, requestId);

        //
        // Update the BinaryDataEvent with the received session key and
        // ProcessId.
        //
        updateDurableHeaderDetails(
            event, sessionKey, SequenceNum.NULL, senderProcessId);

        commandWithReplyCb(subject, event);
    }

    /**
     * Creates the CommandInfo event and gives the event to
     * AbstractSwiftTransport for sending the event to the upper layers
     *
     * @param subject the subject
     * @param requestId internal id of the message that requested info.
     */
    @Override
    protected void infoCb(String subject, RequestId requestId)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Received info event for subject: " + subject);
        }

        throw new UnsupportedOperationException("infoCb: not supported"
                                                + ", subject = "
                                                + subject
                                                + ", requestId = "
                                                + requestId);
    }

    /**
     * Deserializes the response event for command with reply events from byte
     * array and gives the event to AbstractSwiftTransport for sending the event
     * to the upper layers.
     *
     * @param subject   The topic the reply was received on.
     * @param message byte array encapsulating the response event.
     * @param requestId is the unique ID of the command with reply event for
     *                  which this is a reply.
     */
    @Override
    protected void replyToCommandCb(String    subject,
                                    byte[]    message,
                                    int       messageOffset,
                                    int       sessionKey,
                                    long      senderProcessId,
                                    RequestId requestId)
    {
        if (LOG.isLoggable(Level.FINEST)) {
            LOG.log(Level.FINEST,
                    "Received reply to command on " + subject + ": " +
                    message.length + " bytes, offset " + messageOffset +
                    ", request id = " + requestId);
        }

        // Convert the reply to a BinaryDataEvent.
        BinaryDataEvent reply = new BinaryDataEvent(message, messageOffset);

        // Locate the request.  If we can't find it, drop the reply.
        BinaryDataEvent request = mySenderRequestIdToRequestMap.remove(requestId);
        if (request == null) {
            if (LOG.isLoggable(Level.FINE)) {
                LOG.log(Level.FINE,
                        "Cannot find request " + requestId +
                        "; dropping reply (on " + subject + "): " + reply);
            }
            return;
        }

        //
        // Update the BinaryDataEvent with the received session key and
        // ProcessId.
        //
        updateDurableHeaderDetails(
            reply, sessionKey, SequenceNum.NULL, senderProcessId);

        replyToCommandCb(subject, request, reply);
    }

    /**
     * Updates the given session key, sequence number and the process id
     * in the given BinaryDataEvent.
     *
     * @param event           The BinaryDataEvent to which we need to add
     *                        the durable message number and ProcessId.
     * @param sessionKey      The session key to be set in the event.
     * @param sequenceNum     The sequence number to be set in the event.
     * @param senderProcessId The process id to be set in the event.
     */
    private void updateDurableHeaderDetails(BinaryDataEvent event,
                                            int sessionKey,
                                            int sequenceNum,
                                            long senderProcessId)
    {
        event.setSessionKey(sessionKey);
        event.setSequenceNum(sequenceNum);
        event.setSenderProcessId(senderProcessId);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    protected void handleDomainStatus(String domain, boolean isUp)
    {
        String domainPrefix = PREFIX_GUAS + NAMESPACE_SEPARATOR + domain;

        Envelope envelope =
            new Envelope(domainPrefix,
                         new DomainStatusEvent(domainPrefix, isUp),
                         Envelope.Type.WRITE);

        scheduleNamespaceEnvelope(envelope, null);
    }
}
