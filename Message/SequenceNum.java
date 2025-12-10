
package johnwick771981.smart.swift;

import johnwick771981.common.util.LogFactory;

import java.util.logging.Logger;

/**
 * This class provides methods for interacting with the sequence number
 * assigned to a message.  Note that these methods are all static
 * since sequence numbers are primitives (so that they are fast).
 *
 * <P>We consider a number a valid sequence number if it is in the range
 * [1..MAX_VALUE]. Sequence numbers roll over after passing MAX_VALUE.
 * Because of that, methods of the class *might not work correctly* on sequence
 * numbers conceptually distant more than HALF_SEQUENCE from each other.
 * For example, although 1 &lt; HALF_SEQUENCE + 7, we have
 * LT(1, HALF_SEQUENCE + 7).equals(false). This is because in such situation
 * 1 is assumed to occur after HALF_SEQUENCE + 7 and after roll-over.
 *
 * <p>Moral : Use with extreme caution.
 */
public class SequenceNum
{
    /* ************************ Constants *************************** */

    /**
     * The null sequence number (zero).
     */
    public static final int NULL = 0;

    /**
     * The logger.
     */
    private static final Logger LOG = LogFactory.getLogger(SequenceNum.class);

    /**
     * The sequence number indicating "the most recent sequence number".
     */
    public static final int MOST_RECENT = 16777215;  // (2^24 - 1)

    /**
     * The number of bits in a sequence number (24).
     */
    public static final int NUM_BITS = 24;

    /**
     * The maximum sequence number (2^24 - 2) [we reserve 2^24 - 1].
     */
    public static final int MAX_VALUE = 16777214;

    /**
     * The maximum number of warnings to issue, if something looks fishy.
     */
    private static volatile int ourShouldWarn = 5;

    // Constants used for rolling comparisons.
    private static final int HALF_SEQUENCE = (MAX_VALUE / 2);

    /* ************************* Public Methods ********************** */

    /**
     * True if the given value is a valid sequence number.
     *
     * @param  seqNum    The sequence number in question.
     * @param  isNullOk  True if the null sequence number is considered valid.
     */
    public static boolean isValid(int seqNum, boolean isNullOk)
    {
        if (seqNum == NULL) {
            return isNullOk;
        }
        return (seqNum >= 1 && seqNum <= MAX_VALUE);
    }

    /**
     * True if the given value is a valid sequence number, excluding the
     * null sequence number.
     *
     * @param  seqNum  The sequence number in question.
     */
    public static boolean isValid(int seqNum)
    {
        return isValid(seqNum, false);
    }

    /**
     * Get the next sequence number following the given one.
     *
     * <p>Note that if the sequence number is NULL, this method
     * will return the first sequence number (1).
     */
    public static int next(int seqNum)
    {
        if (seqNum >= MAX_VALUE) {
            return 1;  // start again at 1, not zero
        }
        return seqNum + 1;
    }

    /**
     * Get the previous sequence number prior to the given one.
     */
    public static int previous(int seqNum)
    {
        if (seqNum <= 1) {
            return MAX_VALUE;
        }
        return seqNum - 1;
    }

    /**
     * True if the first sequence number is greater than the second one.
     */
    public static boolean GT(int seqNum1, int seqNum2)
    {
        // If they are equal or either one is null, we're done.
        if (seqNum1 == seqNum2 || seqNum1 == NULL || seqNum2 == NULL) {
            return false;
        }

        // If the first sequence num is above halfway, then the second one
        // just needs to be in the range [seq1 - half -> seq1).
        if (seqNum1 > HALF_SEQUENCE) {
            return ((seqNum2 >= seqNum1 - HALF_SEQUENCE) &&
                    (seqNum2 < seqNum1));
        }
        else {
            // The second sequence num must be in the range [0 -> seq1) or
            // (seq1 + half -> max].  This is equivalent to not being in
            // the range [seq1 -> seq1 + half].
            return !((seqNum2 >= seqNum1) &&
                     (seqNum2 <= seqNum1 + HALF_SEQUENCE));
        }
    }

    /**
     * True if the first sequence number is greater or equal to the second one.
     */
    public static boolean GTE(int seqNum1, int seqNum2)
    {
        return ((seqNum1 == seqNum2) || GT(seqNum1, seqNum2));
    }

    /**
     * True if the first sequence number is less than the second one.
     */
    public static boolean LT(int seqNum1, int seqNum2)
    {
        return GT(seqNum2, seqNum1);  // equality is excluded
    }

    /**
     * True if the first sequence number is less than or equal to
     * the second one.
     */
    public static boolean LTE(int seqNum1, int seqNum2)
    {
        return ((seqNum1 == seqNum2) || LT(seqNum1, seqNum2));
    }

    /**
     * Add the given offset to the given sequence number.
     * This method "rolls forward" a sequence number, accounting
     * for the fact that sequence numbers are circular.
     */
    public static int add(int seqNum, int toAdd)
    {
        if (!isValid(seqNum, true)) {
            seqNum = NULL;   // If invalid, consider it NULL which is zero
        }

        // Adding MAX_VALUE is equivalent to adding zero, since it
        // causes us to roll back around to the current value.  The
        // logic below requires that toAdd is less than MAX_VALUE.
        toAdd %= MAX_VALUE;

        // Careful: newSeq could cross Integer.MAX_VALUE, so support that.
        // In fact, MAX_VALUE is sufficiently small that we don't think
        // we can actually cross Integer.MAX_VALUE or Integer.MIN_VALUE,
        // but if someone changes the value of MAX_VALUE, it could hurt us
        // unless we do this arithmetic with a "long", as we do below.

        long newSeq = seqNum + toAdd;
        if (newSeq > MAX_VALUE) {
            newSeq -= MAX_VALUE;
        }
        else if (newSeq < 1) {
            newSeq += MAX_VALUE;
        }

        int returnSeq = (int) newSeq;
        assert isValid(returnSeq, false) : "returning " + returnSeq;
        return returnSeq;
    }

    /**
     * Subtract the given offset from the given sequence number.
     * This method "rolls back" a sequence number, accounting
     * for the fact that sequence numbers are circular.
     */
    public static int subtract(int seqNum, int toSubtract)
    {
        return add(seqNum, -toSubtract);
    }

    /**
     * Compute the difference (ie. the number of sequence numbers)
     * between two sequence numbers, accounting for the fact that
     * sequence numbers are circular.  The difference is exclusive
     * on only one end, so the difference between 10 and 8 is 2.
     *
     * <p>For example, if the max sequence number were 10, then the
     * difference between 2 and 8 would be 4 (ie: 8, 9, 10, 1).
     * Note that the difference between the two inputs may be
     * negative, but it may never be greater than half the range
     * of sequence numbers in general.  That is, the difference is
     * inverse commutative; in our example here, the difference
     * between the 8 and 2 would be -4, not 6.
     *
     * <p>If either value is not a valid sequence number, the
     * difference is undefined, so we return zero.
     *
     */
    public static int difference(int seqNumA, int seqNumB)
    {
        if (!isValid(seqNumA, false) || !isValid(seqNumB, false)) {
            // This is a dangerous situation and should not happen -
            // a client should use only valid sequence numbers,
            // otherwise there's no telling how the resulting 0 is going
            // to be used.
            if (ourShouldWarn > 0)
            {
                LOG.warning("Tried to substract invalid sequence number(s): " +
                            seqNumA + " " + seqNumB);
                ourShouldWarn--;
            }
            return 0;
        }

        if (seqNumA == seqNumB) {
            return 0;
        }

        // If GT(B, A), then we want to return the negative result.
        int sign = 1;
        if (GT(seqNumB, seqNumA)) {
            sign = -1;
            int tmp = seqNumB;  // swap
            seqNumB = seqNumA;
            seqNumA = tmp;
        }

        // Now, if A > B, we can simply do a real subtraction since
        // we don't need to worry about rolling at MAX_VALUE.
        if (seqNumA > seqNumB) {
            return sign * (seqNumA - seqNumB);
        }

        // Otherwise, we need the number of sequence numbers between
        // seqNumB and the MAX_VALUE (inclusive), and between 0 and
        // seqNumA (exclusive).  We swap exclusive/inclusive in the
        // below formula.
        return sign * ((MAX_VALUE - seqNumB) + seqNumA);
    }

    /* **************************** CTOR **************************** */

    /**
     * Private CTOR to prevent instantiation.
     */
    private SequenceNum()
    {
    }

}
