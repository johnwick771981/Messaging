**What is SWIFT?**
  
SWIFT (Shaw WIcked Fast Transport) is a pure Java based middleware implementation built inhouse for replacing LBM in GUAS. It is a home-grown middleware for communication in distributed systems like GUAS. It provides Java based unreliable multicast and Java NIO-based TCP for communication. SWIFT requires the use of a set of Resolver server processes to allow applications to find each other. With the current level of tuning, SWIFT achieves performance (throughput and latency) better than LBM. SWIFT outperforms LBM 3.3 - in both throughput and also has a better latency(200us) than LBM 3.3 which had a latency of about 260us. Currently GUAS, EOMM are clients of SWIFT.

**What are the functions of SWIFT?**
  
- Provides publish/subscribe based messaging.
- Facilitates peer discovery.
- Hides low level host:port:pid info from users.
- Provides high-performance communication.
- Provides two communication modes - TCP and UDP multicast.

**How did SWIFT evolve?**

There were problems with LBM upgrade - weird silent crashes, core dumps, memory leaks etc. LBM TCP’s blocking send(), problems with LBM request-response. Problems with NAK handling - retransmissions are sent over multicast and NAK storms attain a state of self sustained loop. There were also problems with 64 bit LBM. High multicast loss over windows, memory management problems as JVM had no control over on C side memory.

**What is the architecture of SWIFT?**
- Peer to peer architecture.
- No central daemon/server involved in application data messaging path.
- Requires the use of Resolver processes for applications to find each other
- Topic-resolution/peer-discovery is daemon based
- SWIFT network consists of 2 types of processes
- Client applications – publishers/subscribers (GUAS applications)
- Resolver processes

**What is SWIFT TCP?**

- Java NIO based TCP – non-blocking and multiplexed I/O.
- Provides reliable and ordered message delivery.
- Byte streaming protocol, so no packet size limitation.
- Receiver paced messaging, senders can only go as fast as receiver can handle.
- All Resolver-Client communication happens over TCP.

**What is SWIFT multicast?**

- Built over java.net UDP sockets
- Also provides JNI based implementation on Solaris using EventCompletion ports.
- Efficient since scalability burden is on the network hardware.
- UDP multicast is unreliable – SWIFT adds it’s own layer of reliability(using durable mode).
- Can deliver messages out of order.
- Packet based protocol, cannot transmit datagrams of sizes > 64K.
- No inbuilt fragmentation and reassembly, uses TCP to send larger packets.

  **What are SWIFT throughput and latency numbers?**
  
- For the throughput numbers of simple GUAS applications across different releases please look at...
- For round trip latency of pure SWIFT applications - please look at Also note that these latency numbers are based on pure SWIFT applications.

  **What is CentralResolver? What are its functions?**
  
- Single CentralResolver serves all applications firm wide.
- Helps client applications to locate corresponding DomainResolver.
- Runs on cluster and registers its location under service name 'guas/swift_resolver/central_resolver' for production setups and 'guas/guastest/swift_resolver/central_resolver/{nyc,hyd}' for test setups.
- All applications are configured with this CentralResolver location.
- Scales well with 700+ connections in production.
- Clients automatically retry connection attempts to CR by re-resolving CR location by looking up the service name.
- Only one CentralResolver will have the registration of the service name at any given time.

**What is DomainResolver?**

- Each domain runs its own DomainResolver process.
- Unlike CentralResolvers, does not require to register its location with SvcDirector under any service name.
- Helps actual publishers and subscribers to discover each other.
- Handles peer discovery. Proactively notifies any changes in location.
- Informs subscribers about: Transport type being used by publisher, Publisher host:port location, Source multicast address.
- Assigns unique numeric IDs to each namespace string.
- Clients include this numeric ID in each message instead of longer topic strings
- Significantly shortens message size
- Saves bandwidth and leads to efficient network utilization
- Informs clients in event of peer termination
- Informs wildcard subscribers about matching publishers

**Where do test/production central resolvers run?**

All Central Resolvers run on cluster and the only difference is that test Central Resolvers bind to ephemeral port whereas production Central Resolver binds to fixed port 9043. Production Central Resolver register its location with SvcDirector under service name 'guas/swift_resolver/central_resolver'. The table below summarizes the same along with the run directories:

**What is prod domain resolver? Why is it needed?**

We have one DomainResolver daemon process running under each CentralResolver which resolves all the SWIFT namespaces over 'prod' domain. All the applications in a resolver cloud will connect to the 'prod' DomainResolver to resolve their namespaces with prefix '/guas/prod/'. This is typically needed so that all the GUAS applications show up in Housekeeper. All the applications send a ping to the prod DomainResolver and Housekeeper subscribes to '/guas/prod' domain.

**How do I know if my application has connected to the correct Central Resolver and Domain Resolver?**

You may grep for your application name/host:port in the CentralResolver/DomainResolver log files.

**Can I connect to multiple resolver systems? Can I connect to production Central Resolver to resolve a namespace corresponding to a test Domain Resolver?**

Yes you can connect to multiple resolver systems. However, you can't resolve a namespace corresponding to a test DomainResolver with a production CentralResolver.

**Can I receive messages from a different resolver system even though I am not part of that resolver system? How does SWIFT handles this?**

Yes, you can receive messages from a different resolver system on multicast addresses. SWIFT handles this by using the first four bytes in all SWIFT multicast packets for the multicast header version which is actually derived from some random number XOR'ed with the hashcode of the service name of the Central Resolver to which we are connecting. This header version helps to discard other SWIFT packets in a process which are sent from processes which lie outside this resolver network. For example, if a test setup ends up using production multicast address, this version will be different and we will drop the packets at the first step in the receiver application as invalid header messages.

**What is durable SWIFT? Why is it needed?**

- Durability refers to reliability. Earlier, durability was provided at another TransportLayer known as DurableTransport.
- This has been moved into SWIFT, so that it reduces the garbage from transport stack, reduces workload on MWC thread, fix several race conditions and issues in transport stack cleanly.
- In this mode, SWIFT now detect/recover loss via message numbering and retransmissions.
- Provides reliability only for namespaces with single publishers (durable namespaces).
- Resolver will ensure that there is only one publisher for a given durable namespace.

**What are the features of Durable SWIFT?**

- Message sequence numbering, loss detection and recovery.
- NamespaceStatus.
- Namespace registration and snapshot location lookup services.
- DomainStatus.
- Heartbeat monitoring services.

 **Can there be multiple publishers on a namespace?**
 
If the namespace is non-durable, then it is possible to have multiple publishers on a given namespace. However, if the namespace is durable, then SWIFT doesn't allow multiple publishers on a given namespace, irrespective of the other configuration parameters like TCP/Multicast etc.

**Can a namespace be published on more than one multicast addresses?**
- No a namespace can be published only on one address. We can specify some namespace related configurations in GUAS as follows:
- johnwick771981.smart.swift.MulticastAddress@/guas/s1trd/ordersys/*  = 239.195.245.3
- johnwick771981.smart.swift.Transport@/guas/*/gate-to-ordersys/*     = TCP

**Why do I need to use reliable messaging by Durable SWIFT when I can get reliable messaging even with TCP in non-durable mode?**
  
Using TCP gives reliable messaging, but however using durable services of SWIFT, we can even recover some loss of messages that might happen due to socket breaks, network issues etc. Durable SWIFT provides reliability at namespace layer and recovers messages that are lost due to momentary socket breaks as well. Also, Durable SWIFT provides some other services like heartbeat monitoring, namespace status, etc that subscribers can use to know the status of publishers.

**How do I decide the configuration to be used (TCP/Multicast, Durable/Non-Durable)?**
There are several configurations like TCP or Multicast, durable or non-durable. We need to consider throughput aspects, number of receivers for a namespace, number of publishers on a namespace before choosing from TCP/multicast, durable/non-durable options. For example, if we don't want any loss, selecting durable mode would be better, since Durable SWIFT handles loss at namespace layer and handles loss due to socket breaks as well. However, if we want multiple publishers to be publishing on a given namespace, then we need to use non-durable mode only since Durable SWIFT doesn't allow multiple publishers on a given namespace.

**How is a SWIFT client identified in the network?**

A SWIFT client is identified by host:port:pid:applicationName.

**Why is there a TCP connection between a publisher/subscriber even though publisher is publishing on Multicast?**

A subscriber opens a connection with the corresponding publisher. This is needed since all the retransmission requests/responses go over TCP. Also, when we want to send large datagrams(> 64K), since multicast doesn't allow - we send these silently over TCP.

**What are the different TCP connections that a SWIFT client has?**

All clients have TCP connections with the resolvers to which they are connected, and also to the publishers/subscribers of its interested namespaces.

**Where is the SWIFT API? How should I get started using SWIFT API?**

johnwick771981.smart.swift.SwiftClient provides the main API to use SWIFT. You can take a look at simple SWIFT publisher/subscriber and requestor/responder applications in $BASE_DIR/src/java/johnwick771981/smart/swift/test for this. Please look at TestDurablePublisher.java, TestDurableSubscriber.java and their launcher scripts for sample applications that use reliable SWIFT API (if you plan to use SWIFT's reliability).

**How to measure SWIFT throughput and latency?**

You can measure SWIFT throughput using a simple user-friendly script swift_performance_tester.pl. And you can measure round-trip latency for different modes using swift_latency_tester.pl script. Both these scripts are located at $BASE_DIR/src/java/johnwick771981/smart/swift/test.

**What is a reserved ChannelId in SWIFT? What all ChannelIds are reserved?**
  
If a channel is implicitly started with some ChannelId instead of registering with the resolver, it is called as reserved ChannelId. This should not be in the normal ChannelId range which a resolver assigns.
Currently, we have {0} ChannelId reserved for communication with the CentralResolver and {-1} ChannelId reserved for Request-Response communication.

**What all namespaces are reserved in SWIFT?**

The namespace '/' is reserved for communication with CentralResolver.

 **What is the 'sessionKeyIncrementOffset' feature in SWIFT?**
 
- Background: Whenever the NamespaceRegistry for a domain is lost or if a publisher reaches to a high session key but the Warehouse was left at relatively smaller session key due to some issue, Warehouse rejects the publisher recovery request due to sudden jumps in the session key. To fix this actually, we might need to bounce the publisher hundreds of times to take the session key to the required value (or the value believed by Warehouse and subscribers).
- DomainResolver now supports 'sessionKeyIncrementOffset' feature due to which it can now increment the session key for a namespace by a given offset when the publisher on that namespace forces a new session on that namespace. If the NamespaceRegistry is lost, we should do the following.
- Bounce the DomainResolver by setting the property johnwick771981.smart.swift.sessionKeyIncrementOffset to some offset (say 10)
- Calculate the required session key to which the GNF should reach based on log statements and the session key at which the subscribers are running.
- Restart the GNF multiple times until it reaches the required session key (it should not take much time since the offset is high)
- Bounce the DomainResolver by removing the property set in step 1.

**Which SHELL does swift use?**

BASH. Swift production resolvers are run as swiftgod user account whose default shell has been migrated to BASH as part of Prop#106351.

**How has the client behavior changed now that SWIFT resolvers have been migrated to cluster?**

- SWIFT Client on client side will attempt to look up Central Resolver host:port using the configured service name and connect. If the lookup fails for some reason (like service is not registered or in case of LDAP issues), the behavior is different depending on the type of client:
- Newly launched clients: retry lookups for fixed number of times (sufficiently large) with increasing back off times and abort if still unsuccessful.
- Already running clients who see connection breaks: keep retrying indefinitely with max back off time till the host:port look up succeeds. The benefit of these different approaches is that failure in newly launched clients will give loud and clear message to Ops person and already running clients can continue the ongoing trading system activity without getting affected by Central Resolver outage while SWIFT layer in background will keep looking up resolver address periodically.

**Why we use shell_wrapper.sh for launching swift_resolver_daemon.pl in production resolver services? Why shell_wrapper.sh launches sdexec command instead of launching swift_resolver_daemon under sdexec?** 

We use shell_wrapper.sh to source the environment specific to SWIFT before launching SWIFT resolvers. We use shell_wrapper to run sdexec command because shell_wrapper is not capable to pass any signals to its child. This is not a problem during stopping of services using sdmadm --disable command because in that case the TERM signal is sent to the entire process group which includes swift_resolver_daemon also. But in case if forceful service registration takeover using --preempt command, Service Director sends a TERM signal to sdexec and sdexec passes this TERM signal only to its immediate child. Now, if the shell_wrapper is sdexec's child then the TERM signal is not passed to swift_resolver_daemon which will run as child of shell_wrapper because shell_wrapper is not capable to pass it to its child and hence service goes into faulted state. But if sdexec is run under shell_wrapper with swift_resolver_daemon as its child, it will pass the TERM signal to daemon directly and daemon will properly stop the resolvers resulting in proper stopping of the service itself.

**Why do we need a signal handler in swift_resolver_daemon.pl?**

In the current setting, swift resolver daemon forks and exit (to give the terminal back to user) and run the central and domain resolver in the background. The problem is that both central and domain resolver also do a fork and exit (because they use java launcher internally) and hence are not part of the same process tree as daemon. So whenever daemon receives a TERM signal from sdexec (as part of disable command or due to forceful registration takeover/preempt feature), the TERM signal will not be passed to local scripts which launched central and domain resolver and will keep running. To handle this we have installed a signal handler in swift_resolver_daemon.pl which will stop central and domain resolver in such cases when it receives TERM signal (say from sdexec).

**Who are some special clients in SWIFT?**

We have special clients like tkr and swiftmon. Tkr has two SWIFT clients in same application which connect to Central Resolver separately. Swiftmon is special in sense that it doesn't us e JavaLauncher to start the Java process.

**What is Multicast header version?**

Multicast header version is the first four bytes in all SWIFT multicast packets which is derived from some random number we use in SWIFT XOR'ed with the hashcode of the service name of the CentralResolver to which we are connecting (or the Central Resolver address if we are running Central Resolver on fixed named hosts). This header version actually helps to discard other SWIFT packets in a process which are sent from processes which lie outside this resolver network. For example, if a test setup ends up using production multicast address, this version will be different and we will drop the packets at the first step in the receiver application as invalid header messages.
Note that if Central Resolver is running under SvcDirector setup and you directly connect your client by specifying host name and not the service name then the client will use a different Multicast header version (based on host address not the service name) and SWIFT layer will discard all the packets even though you connected to correct Central Resolver.

**How do clients connect to Central Resolver?**

Central Resolver listens on both tick interface and enterprise interface. Clients can connect to Central Resolver in two ways depending on where Central Resolver is running:
If Central Resolver is running on fixed hosts, users can specify the list of hosts on which Central Resolver can run. The client application then checks if tick network interface is available or not and depending on that connects to Central Resolver using tick interface or enterprise interface.
If Central Resolver is running on cluster and has registered its location with SvcDirector then clients resolve the Central Resolver location by doing a service name look up using Service Director Java API. When Central Resolver registers the service name the enterprise interface address is put in the service details. After the look up succeeds, clients first try to resolve this enterprise interface to tick interface and connect to Central Resolver otherwise it connects using enterprise interface.

lsof output showing both tick interface and enterprise interface connections and wildcard binding:

java    14709 swiftgod   17u  IPv4            1595427       0t0     TCP *:47132 (LISTEN)
java    14709 swiftgod   29u  IPv4            1595447       0t0     TCP *:SWIFT_CentralResolver (LISTEN)
java    14709 swiftgod   86u  IPv4           33873581       0t0     TCP diogenes30.nyc.johnwick771981.com:SWIFT_CentralResolver->trader-024.johnwick771981.com:62262 (ESTABLISHED)
java    14709 swiftgod  133u  IPv4           31834156       0t0     TCP diogenes30.nyc.johnwick771981.com:SWIFT_CentralResolver->prod01.hk.johnwick771981.com:45917 (ESTABLISHED)
java    14709 swiftgod  134u  IPv4           31834168       0t0     TCP diogenes30.nyc.johnwick771981.com:SWIFT_CentralResolver->prod01.lon.johnwick771981.com:47144 (ESTABLISHED)
java    14709 swiftgod  256r  IPv4           32049705       0t0     TCP diogenes30.nyc.johnwick771981.com:SWIFT_CentralResolver->skyrim.hk.johnwick771981.com:56784 (ESTABLISHED)
java    14709 swiftgod  280u  IPv4           31640148       0t0     TCP diogenes30.nyc.johnwick771981.com:SWIFT_CentralResolver->stonefield.johnwick771981.com:56271 (ESTABLISHED)
java    14709 swiftgod  391u  IPv4           33006134       0t0     TCP diogenes30.nyc.johnwick771981.com:SWIFT_CentralResolver->seabiscuit.lon.johnwick771981.com:54224 (ESTABLISHED)
java    14709 swiftgod   39u  IPv4           21084805       0t0     TCP data.diogenes30.nyc.johnwick771981.com:SWIFT_CentralResolver->data.feed17.nyc.johnwick771981.com:50503 (ESTABLISHED)


**What is meaning of following logs?**

[20150826 09:49:28.389 EDT (Director) johnwick771981.guas.director.Director#ordersysNamespaceIsReRecovering INFO] Ordersys namespace '/guas/guastest-mgt-hultquis-nyc-5/ordersys/0' is re-recovering; cycling is halted until the state is refreshed.
[20150826 09:49:28.407 EDT (Director) johnwick771981.guas.director.Director#ordersysNamespaceHasReRecovered INFO] Ordersys namespace '/guas/guastest-mgt-hultquis-nyc-5/ordersys/0' has re-recovered; marking as consistent.
This normally happens when Director receives a gap on ordersys namespace. This gap could be due to actual message loss or could even be due to out of ordering between large and small messages that are sent on different transports by SWIFT internally -- SWIFT sends out large messages (>64k) on TCP though the namespace is configured to use UDP multicast. This can cause out of ordering and hence gap detection in message sequence wherein small message sent on multicast arrives before large message that was previously sent over TCP.

**How does client application handles resolver connection issues?**

  Client applications doesn't have to do anything if there is any connection issue with SWIFT resolvers because SWIFT internally takes care of reconnect attempts to resolvers and delivers notification about such communication issues in form of SWIFT events like DomainStatusEvent, NamespaceStatusEvents etc. Client applications can handle such events and indicate warnings along with generating SONAR alerts indicating appropriate business impact for easy ops handling. For example, Ordersys, GNF indicate domain down alert in SONAR when the application loses communication with Domain Resolver.
