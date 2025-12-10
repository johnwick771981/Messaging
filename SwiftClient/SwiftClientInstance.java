
package johnwick771981.smart.swift;

/**
 * A singleton version of the <code>SwiftClient</code> that can be used along
 * with the MWC, such that it can be exposed outside the traditional transport
 * layers to be used directly by apps wishing to bypass the overhead of
 * transmitting via the MWC.
 */
public class SwiftClientInstance {

    private static final SwiftClient ourSwiftClientInstance;

    static {
        ourSwiftClientInstance = new SecureSwiftClient(false, false);
    }

    public static synchronized SwiftClient getInstance()
    {
        return ourSwiftClientInstance;
    }
}
