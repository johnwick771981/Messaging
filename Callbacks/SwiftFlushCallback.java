
package johnwick771981.smart.swift;

/**
 * Interface for handling flush related notifications from SWIFT.
 * Note that this callback is invoked in the same thread which flushes
 * the SwiftClient if there are no channels to be flushed. Otherwise,
 * this is always invoked in the EventQueue thread.
 */
public interface SwiftFlushCallback
{
    /**
     * Handler invoked after flushing is done on the given namespace.
     *
     * @param namespace The namespace on which flushing is done.
     * @param succeeded Flag indicating if flushing was successful.
     * @param event     The event that was passed while flushing this
     *                  namespace.
     */
    void onFlushDone(String namespace, boolean succeeded, Object event);
}
