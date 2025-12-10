
package johnwick771981.smart.swift;

/**
 * This class provides methods for interacting with message number
 * assigned to a message.  Note that these methods are all static
 * since message numbers are primitives (so that they are fast).
 * Conceptually, a message number is a pair &lt;sessionKey, sequenceNumber&gt;.
 */
public class MessageNum
{
    /* ************************ Constants *************************** */

    /**
     * The null message number, indicating no session or sequence number.
     */
    public static final int NULL = create(SessionKey.NULL, SequenceNum.NULL);

    // Various constants useful for bit-manipulation (these must
    // be kept in sync with the SessionKey & SequenceNum classes).
    private static final int SESSION_MASK      = 0xff000000;
    private static final int SEQUENCE_MASK     = 0x00ffffff;
    private static final int SESSION_SHIFT     = 24;
    private static final int SESSION_MAX_MASK  = (SESSION_MASK >>> SESSION_SHIFT);
    private static final int SEQUENCE_MAX_MASK = (SEQUENCE_MASK); // no shift

    /* ************************* Public Methods ********************** */

    /**
     * Construct a message number from a session key and sequence number.
     */
    public static int create(int sessionKey, int sequenceNum)
    {
        // Make sure that the session key and sequence number will
        // fit within the designated number of bits (8 & 24, respectively).
        assert ((sessionKey & ~SESSION_MAX_MASK) == 0) :
            "Bad SessionKey (" + sessionKey + ") - cannot fit in 8 bits";

        assert ((sequenceNum & ~SEQUENCE_MAX_MASK) == 0) :
            "Bad SequenceNum (" + sequenceNum + ") - cannot fid in 24 bits";

        return ((sessionKey << SESSION_SHIFT) | sequenceNum);
    }

    /**
     * Returns true when the given argument is a valid message number.
     * with non-null session key and sequence number.
     */
    public static boolean isValid(int messageNum)
    {
        if (messageNum == NULL) {
            return false;
        }
        int sessionKey = sessionKey(messageNum);
        int sequenceNum = sequenceNum(messageNum);
        return (sessionKey != SessionKey.NULL &&
                sequenceNum != SequenceNum.NULL);
    }

    /**
     * Get the session key from a given message number.
     */
    public static int sessionKey(int messageNum)
    {
        return ((messageNum & SESSION_MASK) >>> SESSION_SHIFT);
    }

    /**
     * Get the sequence number from the given message number.
     */
    public static int sequenceNum(int messageNum)
    {
        return (messageNum & SEQUENCE_MASK);
    }

    /**
     * Format the session and sequence number as "{1,1}".
     */
    public static String toString(int messageNum)
    {
        return "{" +
            sessionKey(messageNum) + "," + sequenceNum(messageNum) +
               "}";
    }

    /* ************************* Comparators ********************** */

    /**
     * True if the first message number is greater than the second one.
     */
    public static boolean GT(int msgNum1, int msgNum2)
    {
        int sessionKey1 = sessionKey(msgNum1);
        int sessionKey2 = sessionKey(msgNum2);

        // We first compare session keys -- if they are equal, then
        // we compare sequence numbers.
        if (sessionKey1 == sessionKey2) {
            return SequenceNum.GT(sequenceNum(msgNum1), sequenceNum(msgNum2));
        }
        else {
            return SessionKey.GT(sessionKey1, sessionKey2);
        }
    }

    /**
     * True if the first message number is greater or equal to
     * the second one.
     */
    public static boolean GTE(int msgNum1, int msgNum2)
    {
        return ((msgNum1 == msgNum2) || GT(msgNum1, msgNum2));
    }

    /**
     * True if the first message number is less than the second one.
     */
    public static boolean LT(int msgNum1, int msgNum2)
    {
        return GT(msgNum2, msgNum1);
    }

    /**
     * True if the first message number is less than or equal to
     * the second one.
     */
    public static boolean LTE(int msgNum1, int msgNum2)
    {
        return ((msgNum1 == msgNum2) || LT(msgNum1, msgNum2));
    }


    /* **************************** CTOR **************************** */

    /**
     * Private CTOR to prevent instantiation.
     */
    private MessageNum()
    {
    }

}
