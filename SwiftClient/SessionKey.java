
package johnwick771981.smart.swift;

/**
 * This class provides methods for interacting with the session key
 * assigned to a message.  Note that these methods are all static
 * since session keys are primitives (so that they are fast).
 */
public class SessionKey
{
    /* ************************ Constants *************************** */

    /**
     * The null session key (zero).
     */
    public static final int NULL = 0;

    /**
     * The number of bits in a session key (8).
     */
    public static final int NUM_BITS = 8;

    /**
     * The maximum session key (2^8 - 1).
     */
    public static final int MAX_VALUE = 255;

    // Constants used for rolling comparisons.
    private static final int HALF_SESSION = (MAX_VALUE / 2);

    /* ************************* Public Methods ********************** */

    /**
     * True if the given value is a valid session key.
     *
     * @param  sessionKey   The session key in question.
     * @param  isNullOk     True if the null session key is considered valid.
     */
    public static boolean isValid(int sessionKey, boolean isNullOk)
    {
        if (sessionKey == NULL) {
            return isNullOk;
        }
        return (sessionKey >= 1 && sessionKey <= MAX_VALUE);
    }

    /**
     * True if the given value is a valid session key, excluding the
     * null session key.
     *
     * @param  sessionKey   The session key in question.
     */
    public static boolean isValid(int sessionKey)
    {
        return isValid(sessionKey, false);
    }

    /**
     * Get the next session key following the given one.
     *
     * <p>Note that if the session key is NULL, this method
     * will return the first sequence number (1).
     */
    public static int next(int sessionKey)
    {
        if (sessionKey >= MAX_VALUE) {
            return 1;  // start again at 1, not zero
        }
        return sessionKey + 1;
    }

    /**
     * Get the previous session key prior to the given one.
     */
    public static int previous(int sessionKey)
    {
        if (sessionKey <= 1) {
            return MAX_VALUE;
        }
        return sessionKey - 1;
    }

    /**
     * True if the first session key is greater than the second one.
     */
    public static boolean GT(int sessionKey1, int sessionKey2)
    {
        // If they are equal or either one is null, we're done.
        if (sessionKey1 == sessionKey2 ||
            sessionKey1 == NULL        ||
            sessionKey2 == NULL)
        {
            return false;
        }

        // If the first session is above 127, then the second one just
        // needs to be in the range [key1 - 127 -> key1).
        if (sessionKey1 > HALF_SESSION) {
            return ((sessionKey2 >= sessionKey1 - HALF_SESSION) &&
                    (sessionKey2 < sessionKey1));
        }
        else {
            // The second session must be in the range [0 -> key1) or
            // (key1 + 127 -> max].  This is equivalent to not being in
            // the range [key1 -> key1 + 127].
            return !((sessionKey2 >= sessionKey1) &&
                     (sessionKey2 <= sessionKey1 + HALF_SESSION));
        }
    }

    /**
     * True if the first session key is greater or equal to than the second one.
     */
    public static boolean GTE(int sessionKey1, int sessionKey2)
    {
        return ((sessionKey1 == sessionKey2) || GT(sessionKey1, sessionKey2));
    }

    /**
     * True if the first session key is less than the second one.
     */
    public static boolean LT(int sessionKey1, int sessionKey2)
    {
        return GT(sessionKey2, sessionKey1);
    }

    /**
     * True if the first session key is less than or equal to the second one.
     */
    public static boolean LTE(int sessionKey1, int sessionKey2)
    {
        return ((sessionKey1 == sessionKey2) || LT(sessionKey1, sessionKey2));
    }


    /* **************************** CTOR **************************** */

    /**
     * Private CTOR to prevent instantiation.
     */
    private SessionKey()
    {
    }

}
