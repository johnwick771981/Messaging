
package johnwick771981.smart.swift;

import java.net.InetSocketAddress;

/**
 * Callback to indicate the Domain Resolver's sharp server information
 * received from CentralResolver.
 */
public interface ResolverSharpServerInfoCallback
{
    /**
     * Processes the sharp server information received for the
     * given domain resolver.
     *
     * @param resolverDomain The resolver domain.
     * @param sharpServerAddr The sharp server address.
     */
    void onReceiveResolverSharpServerInfo(
       String resolverDomain, InetSocketAddress sharpServerAddr);
}
