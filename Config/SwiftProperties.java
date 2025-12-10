//# 1 "src/java/johnwick771981/smart/swift/SwiftProperties.prejava"
//# 1 "<built-in>"
//# 1 "<command-line>"
//# 1 "/usr/include/stdc-predef.h" 1 3 4

//# 1 "/usr/include/stdc-predef.h" 3 4
/* This file is part of the GNU C Library.

   The GNU C Library is free software; you can redistribute it and/or
   modify it under the terms of the GNU Lesser General Public
   License as published by the Free Software Foundation; either
   version 2.1 of the License, or (at your option) any later version.

   The GNU C Library is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
   Lesser General Public License for more details.

   You should have received a copy of the GNU Lesser General Public
   License along with the GNU C Library; if not, see
   <http://www.gnu.org/licenses/>.  */




/* This header is separate from features.h so that the compiler can
   include it implicitly at the start of every compilation.  It must
   not itself include <features.h> or any other header that includes
   <features.h> because the implicit include comes before any feature
   test macros that may be defined in a source file before it first
   explicitly includes a system header.  GCC knows the name of this
   header in order to preinclude it.  */

/* glibc's intent is to support the IEC 559 math functionality, real
   and complex.  If the GCC (4.9 and later) predefined macros
   specifying compiler intent are available, use them to determine
   whether the overall intent is to support these features; otherwise,
   presume an older compiler has intent to support these features and
   define these macros by default.  */
//# 52 "/usr/include/stdc-predef.h" 3 4
/* wchar_t uses Unicode 10.0.0.  Version 10.0 of the Unicode Standard is
   synchronized with ISO/IEC 10646:2017, fifth edition, plus
   the following additions from Amendment 1 to the fifth edition:
   - 56 emoji characters
   - 285 hentaigana
   - 3 additional Zanabazar Square characters */
//# 1 "<command-line>" 2
//# 1 "src/java/johnwick771981/smart/swift/SwiftProperties.prejava"

//# 1 "src/java/johnwick771981/smart/swift/SwiftProperties.prejava"


package johnwick771981.smart.swift;

import johnwick771981.common.util.ProcessInfo;
import johnwick771981.common.util.PropertiesHandler;
import johnwick771981.smart.middleware.MiddlewareProperties;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;

/*
 * The properties.
 *
 * BEWARE: You cannot use commas or parentheses in the description,
 *         since doing so will confuse the macro.
 */
//# 607 "src/java/johnwick771981/smart/swift/SwiftProperties.prejava"
/*
 * Properties for this class all have prefix "johnwick771981.smart.swift.".
 * We also need to define the special gettors for non-standard types.
 */


/**
 * Properties used by Swift.
 */
public class SwiftProperties
{

// Set up the definition for the template, and then include it.


//# 1 "./src/java/johnwick771981/common/util/propertiesclass.h" 1
/*
 * propertiesclass.h
 *
 */

/*
 * The propertiesclass.h file is a template for generating XXXProperties
 * classes.  These classes are statically-initialized from Java properties
 * via the PropertiesHandler.
 *
 * The individual properties are defined via:
 *
 *   JPROP_PROPERTY_REQUIRED(name, type, prop, propType, description)
 *   JPROP_PROPERTY_OPTIONAL(name, type, prop, propType, default, description)
 *   JPROP_PROPERTY_BOOLEAN(name, prop, default, description)
 *
 *   name        - Name of the property used in the Java code, like get methods
 *                 and member names.
 *   type        - Java type of the property.
 *   prop        - Name of the property.
 *   propType    - Macro name of the type of the property.
 *   default     - Default value of the property.
 *   description - Description of the property.
 *
 * Valid types with their corresponding propTypes are:
 *
 *   type           propType
 *   --------------------------------------
 *   boolean        boolean
 *   Boolean        Boolean
 *   char           char
 *   Char           Char
 *   int            int
 *   Integer        Integer
 *   long           long
 *   Long           Long
 *   float          float
 *   Float          Float
 *   double         double
 *   Double         Double
 *   String         String
 *   String[]       StringArray (deprecated)
 *   List<String>   StringList
 *   List<String>   StringListDelim
 *   List<String>   StringListDelimDef
 *   List<String>   StringListAdjustDef
 *   List<Integer>  IntegerList
 *   List<Integer>  IntegerListDelim
 *   List<Double>   DoubleList
 *   Color          Color
 *   URL            Url
 *
 * There are also some add-ons to these set of macros.
 * If the user wants to pass an argument while retrieving property value from PropertiesHandler,
 * he/she can use the ARGUMENT suffix to these macros, as
 *
 *   JPROP_PROPERTY_REQUIRED_ARGUMENT(name, type, prop, propType, argument, description)
 *   JPROP_PROPERTY_OPTIONAL_ARGUMENT(name, type, prop, propType, argument, default, description)
 *
 * Note the extra parameter "argument" to the macro call.
 *
 * If the user wants to pass an argument and a default value while retrieving a property value from
 * PropertiesHandler, he/she can use the ARGUMENT_DEF suffix to these macros, as
 *
 *   JPROP_PROPERTY_OPTIONAL_ARGUMENT_DEF(name, type, prop, propType, argument, default, description)
 *
 * If the user wants a property to be defined as a string but to retrieve the property as a File(URL),
 * he/she can use FILE suffix as,
 *
 *   JPROP_PROPERTY_REQUIRED_FILE(name, type, prop, propType, argument, description)
 *   JPROP_PROPERTY_OPTIONAL_FILE(name, type, prop, propType, argument, default, description)
 *
 * These macros just have a gettor which uses Configuration to find the path of the
 * property string and returns an URL.
 *
 * If the user wants a property to be defined as a string which represents
 * a File name, and to assert the existence of the file, he/she can use CONFIG suffix as,
 *
 *   JPROP_PROPERTY_REQUIRED_CONFIG(name, type, prop, propType, argument, description)
 *   JPROP_PROPERTY_OPTIONAL_CONFIG(name, type, prop, propType, argument, default, description)
 *
 * These macros just have a gettor which uses Configuration to check
 * whether a file exists in the given string's name.
 *
 * BEWARE: You cannot use commas or parentheses in the description,
 *         since doing so will confuse the macro.
 *         And you need not specify dot "." before a property string,
 *         while specifying properties in each macro as ".statsPeriod" as this macro
 *         will concat the JPROP_PROPERTY_PREFIX and the property string you provide
 *         with a "." For e.g if JPROP_PROPERTY_PREFIX is "johnwick771981.guas.head" and
 *         property defined is "some" then this will be concat'ed as
 *         "johnwick771981.guas.head.some"
 *
 * The user also needs to define the following macros before including
 * this template:
 *
 *   JPROP_PROPERTIES      - the list of JPROP_PROPERTY_* fields
 *   JPROP_PROPERTY_PREFIX - the prefix for properties for this class
 *
 * We also use the macro JPROP_PROPERTY_PREFIX as a Logging namespace if the user
 * don't provide one using a macro JPROP_LOGGER_NAMESPACE.
 *
 * In JPROP_PROPERTY_* macros, the 'propType' is used to determine how to
 * read the property from the PropertiesHandler and how to turn it into a
 * string.  This is done via type-specific macros 'JPROP_GET_PROPERTY_propType'
 * and 'JPROP_TO_STRING_propType'.  Appropriate macros for all of the types
 * corresponding to methods in PropertiesHandler are predefined.  If you use
 * a non-standard type, you may need to define these macros yourself.
 *
 * For example, if a field is an enumeration called AnEnumType, then specify
 * AnEnumType as the propType and define macros similar to the following:
 *
 * #define JPROP_GET_PROPERTY_AnEnumType(prop)  *     AnEnumType.valueOf(AnEnumType.class, PropertiesHandler.getProperty(prop))
)
 *
 * #define JPROP_TO_STRING_AnEnumType(val)  *     val
l
 *
 * The following are the list of propTypes that are additionally supported:
 * 1) StringListDelim
 * 2) StringListDelimDef
 * 3) StringListAdjustDef
 * 4) StringListAdjustDelimDef
 *
 * User can pass a string of delimiters using these types while retrieving
 * property values. The second type allows the user to pass a default value to
 * be passed along with the delimiters. The third and the fourth types are used
 * if the user wants the default value to be adjusted with the property value
 * retrieved.
 *
 * For the last three types the user needs to use
 * JPROP_PROPERTY_OPTIONAL_ARGUMENT_DEF macro for passing delimiters and default value.
 *
 * As part of generating a properties class, this template generates a
 * method called "logProperties" which logs the values of each property
 * to a user-specified logger.  You can add custom code to this method
 * by defining JPROP_EXTRA_LOGGING_JAVA.
 */

/*
 * These are some useful macros that are stolen from gmacros.h.
 * Note that we're using the simple expansion for these which works
 * for an ANSI compliant C++ preprocessor (which is what we use).
 * If we changed our preprocessor, we may have to redefine these.
 */





/*
 * The _PREJAVA_BEGIN/END_JAVADOC macros are special macros built into
 * desjavac.  They allow us to generate the opening and closing comment
 * tags for JavaDoc comments, since that's not normally possible with
 * the macro preprocessor.  We use them to create a macro that wraps some
 * text in order to generate a JavaDoc comment.
 */


/*
 * As mentioned above, we pre-define various GET_PROPERTY_type macros.
 */
//# 203 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * As mentioned above, we pre-define various TO_STRING_type macros.
 */
//# 231 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * These macros generate the class member fields.
 */
//# 256 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * These macros generate the static initializer for each member.
 */
//# 267 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * Macro to pass an additional argument while retrieving property from
 * PropertiesHandler.
 */
//# 293 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * Macro to pass an additional argument while retrieving property from
 * PropertiesHandler.
 */
//# 310 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * Macro to pass an argument and a default value while retrieving
 * property from PropertiesHandler.
 */
//# 326 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * These macros generate the gettor for each property.
 */
//# 339 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * Macro to define gettor which uses Configuration to get the URL of the
 * given property value.
 */







/*
 * Macro to define gettor which uses Configuration to check the existence
 * of a file in the name of the given property value.
 */
//# 380 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * These macros generate the pretty log message for each field.
 * They expect that 'logger' and 'level' are available in the scope.
 */
//# 404 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * ======================== The Class Template ===========================
 */


    /* ********************** Class Members ******************** */

    /*
     * Generate the various class members via MAKE_MEMBER.
     */
//# 424 "./src/java/johnwick771981/common/util/propertiesclass.h"
    /** The list of central resolver hostnames. This normally includes primary and backup central resolvers. Note that actually only one CentralResolver should be running at any time on one of these hosts. All client applications and domain resolvers normally connect to first central resolver in the list. In case this central resolver goes down - these clients automatically fail over to the next central resolver from configured list. */ 
 private static final List<String> ourCentralResolverHostNames; 
 /** The service name used to register Central Resolver with Service Director. SWIFT client applications use this service name to discover and connect to Central Resolver. In case the central resolver goes down - these clients will automatically retry locating it. */ 
 private static final String ourCentralResolverServiceName; 
 /** The port on which the CentralResolver would be listening. Clients would talk to CentralResolver by connecting to this port. */ 
 private static final int ourCentralResolverPort; 
 /** The domain name on which the Domain Resolver need to be launched. */ 
 private static final String ourDomainName; 
 /** Milliseconds between generation of outgoing heartbeats to be sent to the Resolver. */ 
 private static final long ourHeartbeatPeriodMs; 
 /** Milliseconds between polling for timeout of incoming heartbeats from the Resolver. */ 
 private static final long ourTimeoutPollPeriodMs; 
 /** The time within which if single heartbeat is not received the heartbeat timeout is triggered. */ 
 private static final long ourHeartbeatTimeoutMs; 
 /** Specifies the underlying transport protocol for Swift. */ 
 private static final String ourTransportProtocol; 
 /** The time period for Swift stats collector. */ 
 private static final long ourSwiftStatsCollectionPeriod; 
 /** The maximum number of service registration attempts with Service Director before Central Resolver exits. */ 
 private static final int ourMaxCentralResolverServiceRegistrationAttempts; 
 /** The maximum attempts for Central Resolver service look up before newly launched client gives up. */ 
 private static final int ourMaxCentralResolverServiceLookUpAttempts; 
 /** The threshold for the number of retransmission requests received in a single stats collection interval. If the count of restransmmissions received is greater than this - a SONAR warning will be triggered. */ 
 private static final int ourRetransmissionRequestsRcvdThreshold; 
 /** The maximum allowed ratio of the number of retransmissions requested to the total number of messages sent. If the ratio is greater than this threshold - a SONAR warning will be triggered. */ 
 private static final double ourRetransmissionRequestsRcvdPerMsgSentThreshold; 
 /** The lower limit for the number of retransmission requests received below which we do not trigger a warning even if the retransmissions requested to messages sent ratio exceeds the threshold. */ 
 private static final int ourRetransmissionRequestsRcvdLowerLimit; 
 /** The threshold for the number of retransmissions requested in a single stats collection interval. If the count of restransmmissions requested is greater than this - a SONAR warning will be triggered. */ 
 private static final int ourRetransmissionsRequestedThreshold; 
 /** The threshold ratio of the number of retransmissions requested to the number of messages received after which a SONAR warning should be triggered. */ 
 private static final double ourRetransmissionsRequestedPerMsgRcvdThreshold; 
 /** The lower limit for the number of retransmissions requested below which SONAR warnings will not be triggered even if the retransmissions requested to messages received ratio exceeds the threshold. */ 
 private static final int ourRetransmissionsRequestedLowerLimit; 
 /** The threshold for the number of multicast noTopic messages received per second. If the count of multicast noTopic messages is more than this - a SONAR warning is triggered. If the value is 0 we disable the SONAR alerts. */ 
 private static final int ourMcastNoTopicMsgsPerSecThreshold; 
 /** The threshold for the ratio of multicast noTopic messages received to the number of data messages received in a single stats collection interval. A SONAR warning is triggered if the ratio exceeds this threshold. If the value is 0 we disable the SONAR alerts. */ 
 private static final double ourMcastNoTopicMsgsPerDataMsgThreshold; 
 /** The threshold for the number of invalid header messages received after which a SONAR warning is triggered. */ 
 private static final int ourInvalidHeaderMsgsReceivedThreshold; 
 /** Used to set the SO_RCVBUF option for TCP sockets created by Swift. */ 
 private static final int ourTcpReceiveBufferSize; 
 /** Used to set the SO_SNDBUF option for TCP sockets created by Swift. */ 
 private static final int ourTcpSendBufferSize; 
 /** Each TCPSession contains two buffers of this size to cache received data until it can be processed. */ 
 private static final int ourTcpSessionReceiveBufferSize; 
 /** Size of the TCP scratch buffer. This value will be used to decide how much data to combine together into an outgoing tcp packet. */ 
 private static final int ourTcpScratchBufferSize; 
 /** The delay before making reconnect attempt when a TCP connection is closed abruptly or could not connect. */ 
 private static final long ourTcpReconnectAttemptInterval; 
 /** While making reconnect attempts - we linearly scale the reconnect attempt interval by the number of attempts made so far in order to prevent too many connection attempts. No scaling is performed if this value is zero. */ 
 private static final int ourReconnectAttemptMaxBackOff; 
 /** Numbers of milliseconds to wait for TCP connection attempts to succeed before aborting these attempts. This will never timeout if set to 0. */ 
 private static final long ourTcpConnectTimeoutMs; 
 /** Number of milliseconds to wait before closing a connection and attempting to reconnect if a TCP write is taking too long. A write timeout indicates that the connection is perhaps dead or in some sort of bad state. */ 
 private static final long ourTcpWriteTimeoutMs; 
 /** The interval in milliseconds at which periodic heartbeats are sent to each TCP remote peer. These messages are sent to check and clear any bad state of TCP connections. If this value is zero - we disable SWIFT TCP heartbeats. */ 
 private static final long ourTcpHeartbeatIntervalMs; 
 /** The interval in milliseconds at which we check for heartbeat timeout of each TCP remote peer. If no heartbeat is received from a peer within this time - we reinitialize connection with that peer. If this value is zero - we do not check for SWIFT TCP heartbeat timeouts. */ 
 private static final long ourTcpHeartbeatTimeoutMs; 
 /** The address used as lower end for the open multicast address range. This range is used when a namespace is not configured to use any specific multicast address. */ 
 private static final String ourMcastAddressLow; 
 /** The identifier for this SWIFT application that uniquely identifies it in the SWIFT network. This logical name can include different details like domain and subdomain names and application name. This will be helpful for debugging purposes where log messages can give the application identifier instead of the host:port values. Please see Prop#32609 for more details. */ 
 private static final String ourApplicationId; 
 /** The address used as higher end for the open multicast address range. This range is used when a namespace is not configured to use any specific multicast address. */ 
 private static final String ourMcastAddressHigh; 
 /** Size of the socket receive buffer for native Java based multicast sockets. We use 8MB socket buffer as default since currently a single socket is used to receive all multicast traffic. We should perhaps reduce this buffer size when we start using multiple sockets to receive multicast. */ 
 private static final int ourJavaMcastSocketReceiveBufferSize; 
 /** Size of the socket receive buffer for multicast CATS JNI SystemSockets. We use 6MB as the default instead of a much larger size since a separate socket is created for each multicast channel. Note that socket preallocates memory in blocks and not all of this value is allocated unless there is real requirement. */ 
 private static final int ourCatsJniMcastSocketReceiveBufferSize; 
 /** Size of the multicast socket send buffer. */ 
 private static final int ourMcastSocketSendBufferSize; 
 /** Maximum allowed size for the data portion of a multicast packet in bytes. The maximum packet size (data + headers) allowed over UDP is 65535 bytes. The UDP header is always 8 bytes. The IPv4 header is anywhere between 20 and 60 bytes. The IPv6 header is a fixed 40 bytes. This value should therefore be set based on the IP protocol being used. Note that this parameter defines the maximum size that can be sent over Swift multicast channels. Swift would send any bigger packet over TCP internally. We may want to try reducing this value even further in future which is why this is kept configurable. */ 
 private static final int ourMaxAllowedMulticastDataSize; 
 /** Set a property for enabling Swift stats collection. */ 
 private static final boolean ourSwiftStatsCollectionEnabled; 
 /** The maximum MWC queue size allowed before we abort the application. */ 
 private static final long ourReceiverMaxMiddlewareQueueSize; 
 /** Threshold ratio for triggering SONAR Warning alerts based on the number of events in MWC queue. Value ranges from 0.0 to 1.0. When queue size exceeds this ratio multiplied by ReceiverMaxMiddlewareQueueSize a SONAR Warning is triggered. See ReceiverMaxMiddlewareQueueSize for maximum allowed MWC queue size details. */ 
 private static final double ourMiddlewareQueueSizeWarnThresholdRatio; 
 /** True if logging of thread breakdown is enabled for <code>SwiftStatsCollector</code> false otherwise. */ 
 private static final boolean ourThreadBreakdownLogEnabled; 
 /** True if logging of transport upcall and downcall stats is enabled for <code>SwiftStatsCollector</code>- false otherwise. */ 
 private static final boolean ourTransportStatsLoggingEnabled; 
 /** The number of used memory images for <code>SwiftStatsCollector</code> to cache. */ 
 private static final int ourUsedMemoryImagesToCache; 
 /** Specifies the string that precedes the hostname. If it is data - the tick interface will be picked. If it is an empty string - the enterprise interface will be picked. */ 
 private static final String ourNetworkInterfacePrefix; 
 /** Number of milliseconds to wait before delivering FlushDoneEvent to upper layers. This value should be sufficiently large for the application to be able to resolve the namespace. For now we use timeout period of 5 seconds. We might need to fine tune this parameter. */ 
 private static final long ourFlushTimeoutMs; 
 /** Number of milliseconds to wait for the flushing of TCPNetworkLayer to finish before we report timeout. We do this so that we do not wait indefinitely for flushing to succeed. This value should be sufficiently large for the TCP layer to flush all the sockets and make sure that the messages would have been received by the remote peers. */ 
 private static final long ourTcpNetworkLayerFlushTimeoutMs; 
 /** Number of milliseconds by which the FlushDone notification is delayed after flushing the TCPNetworkLayer. We delay the FlushDone notification in cases where network bandwidth is less or network delays are more to make sure that the messages does not stay in the socket buffer for long after flushing the sockets. */ 
 private static final long ourFlushDoneNotificationDelayMs; 
 /** True if the transport is allowed to check for per-subject in-bound traffic prioritization rules and apply them. Note that checking and applying prioritization rules may have some performance impact even on traffic with no special rules. */ 
 private static final boolean ourAllowTrafficPrioritization; 
 /** True if we are supposed to ignore messages that were sent by this process. */ 
 private static final boolean ourIgnoreSelf; 
 /** Specifies the absolute path of the ChannelID registry file. This file is used by the resolver process to persist the ChannelID information. */ 
 private static final String ourChannelIDRegistryFile; 
 /** The start port number to try binding our TCP listener to. This port range configuration should be in sync with router access list rules applied for colo to NY communication. */ 
 private static final int ourTcpListenPortLow; 
 /** The end port number to try binding our TCP listener to. This port range configuration should be in sync with router access list rules applied for colo to NY communication. */ 
 private static final int ourTcpListenPortHigh; 
 /** The maximum number of messages we will attempt to flush at one time. */ 
 private static final int ourMaxMessagesPerFlush; 
 /** The maximum allowed number of bytes for outgoing messages that can be buffered over all named channels. Messages to be sent are dropped from the buffers if actual buffer size exceeds this limit. */ 
 private static final int ourMaxAllowedChannelBufferSize; 
 /** Flag to indicate if we reuse the receiver channels. When this is enabled - we disable subscription on the receiver channel instead of deleting it when applications unsubscribes and reuse the same channel when application re-subscribes. Note that this is currently enabled only for Head with on-demand subscription enabled. */ 
 private static final boolean ourReuseReceiverChannel; 
 /** Threshold for the number of clients connected to the resolver. A sonar warning is triggered if the number of clients exceeds this threshold value. */ 
 private static final int ourNumClientsThresholdForResolverMBean; 
 /** Use the SystemSocket and EventCompletionPort classes from the catsjni library instead of Java based MulticastSocket. This allows for single-thread operation regardless of the number of addresses and ports and creates less garbage. This property currently enables use of CATS JNI sockets only for multicast receives. We will likely modify this to determine send side sockets also in future. */ 
 private static final boolean ourUseCatsJniMcastSockets; 
 /** Flag indicating whether we want to use SystemSocket from the catsjni library instead of Java based MulticastSocket for sending multicast data. This property currently enables the use of catsjni sockets only for send side since we have a separate property for enabling catsjni sockets for receiving. */ 
 private static final boolean ourUseCatsJniMcastSocketsForSend; 
 /** The periodic interval in milli-seconds at which we send dummy keep-alive messages on all the published multicast addresses. These messages are sent to keep the underlying multicast network paths alive since the network routers clear multicast routes that remain inactive for sometime. The default value is set to 150 seconds - slightly lower than the 3 minute timeout period used by routers to clear inactive multicast network paths. Please see Prop#37841 for more details. */ 
 private static final long ourMulticastKeepAliveIntervalMs; 
 /** Number of milliseconds to wait for a heartbeat on a multicast channel before we issue a SONAR alert to indicate issues with multicast communication in the network. If this value is zero - we do not check for heartbeat timeouts on multicast channels. */ 
 private static final long ourMulticastKeepAliveTimeoutMs; 
 /** Size of the pool holding DurableData message instances for reuse. */ 
 private static final int ourDurableDataPoolSize; 
 /** Flag indicating if swift durable stats are enabled and should be logged. */ 
 private static final boolean ourDurableSwiftStatsEnabled; 
 /** Property indicating whether the loss simulation is enabled. When this is enabled - messages are dropped at the namespace level and not delivered to MessageSequence. This can be enabled to test SWIFT under loss conditions. */ 
 private static final boolean ourLossSimulationEnabled; 
 /** The size of the message window used when simulating loss. Loss is simulated once in every such message window. */ 
 private static final int ourLossSimulationMsgWindowSize; 
 /** The number of messages to be dropped from every message window when simulating message loss. */ 
 private static final int ourLossSizePerMsgWindow; 
 /** Flag to indicate if SWIFT stats should be exposed to SONAR via mbeans. */ 
 private static final boolean ourExposeMBeansToSonar; 
 /** The delay in milli seconds after which we start imposing limit on MWC worker queue size after the application starts. We do this especially for applications like primary feed Warehouse which may recover lot of messages after a restart. Please see Prop#43258 for more details. This is enabled by default as a temporary solution until we implement Prop#44956. */ 
 private static final long ourDelayBeforeLimitingMiddlewareQueueSizeMs; 
 /** Flag to indicate if the DomainResolver is configured to provide durable registration and snapshot lookup services. This is enabled by default and we disable this for DomainResolver running for "prod" domain. */ 
 private static final boolean ourRunResolverInDurableMode; 
 /** The fully qualified queue name that we want SWIFT to use for EventQueue processing. We use this generally to pass queues like BlockingMultiplexingSpinningQueue and BlockingMultiplexingQueue which are designed to hand off payload from multiple threads to a reader thread locklessly. BlockingMultiplexingSpinningQueue will cause the EventQueue thread to spin continuously and use almost one full core even at lower message rates. This is recommended to be enabled in high performance requirement cases where we have dedicated cores reserved. Please see Prop#41056 for details. BlockingMultiplexingQueue may not be very optimal in terms of speed but it will introduce minimal lock contention. Please use magic string 'WaitingAsync' (without quotes) in the event you want to fall back to using unbounded queue. */ 
 private static final String ourBlockingEventQueueName; 
 /** The maximum size of the EventQueue. The application will abort if it tries to enqueue events more than this threshold. */ 
 private static final int ourMaxEventQueueSize; 
 /** The warning threshold for different queue size as a percentage of maximum queue size. When the queue size exceeds this threshold the resource state in SONAR will change to WARNING. This is a generic threshold that is used as a default for triggering SONAR alerts for any SWIFT queue monitoring. Specific threshold properties might exist for specialised queues. */ 
 private static final double ourQueueSizeWarningThresholdRatio; 
 /** The maximum number of bytes that OrderedSwiftClient can buffer for sending across all ordered namespaces until the namespace UP event is received. If the buffered bytes exceed this limit the application will terminate. This config allows users to start sending messages on ordered namespaces before the namespace UP event is received. The OrderedSwiftClient buffers those messages and sends them as soon as namespace UP is received. */ 
 private static final long ourMaxOrderedNamespaceBufferedBytes; 
 /** The limit on the total number of bytes allowed in our message cache before we terminate the program. This limit applies globally to the total size of all message caches across all namespaces. It is used to prevent the program from running out of memory if our transmission are not acknowledged. We do not want to wait for the process to actually run out of memory - since it may behave in unexpected ways when it nears the out-of-memory point. */ 
 private static final long ourMessageCacheMaxBytes; 
 /** Threshold ratio for triggering SONAR warning alerts based on message cache utilization. Value ranges from 0.0 to 1.0. When cache size exceeds this ratio multiplied by MessageCacheMaxBytes a warning is triggered. Default is 0.8 (80% of max cache size). See MessageCacheMaxBytes property for maximum cache size details. */ 
 private static final double ourMsgCacheUtilizationWarnThresholdRatio; 
 /** The initial size of the message cache buffer per durable namespace. The value of this should be selected so that we minimize the number of resize operations on the message cache buffer. */ 
 private static final int ourInitPublisherMessageCacheBufferSize; 
 /** The minimum size of the message cache buffer per durable namespace. The value of this should be selected so that we minimize the number of resize operations on the message cache buffer. */ 
 private static final int ourMinPublisherMessageCacheBufferSize; 
 /** The default heart rate used until Heartbeat monitors get their first heartbeat message. */ 
 private static final long ourDefaultHeartbeatRate; 
 /** Flag to indicate if the publisher log files should be deleted in a separate daemon thread. By default we use a separate thread to delete publisher logs since deleting them seems to take longer time occasionally and we do not want to block the main thread. */ 
 private static final boolean ourDeletePublisherLogsInSeparateThread; 
 /** Flag to indicate if the publisher log files should be precreated in a separate daemon thread to avoid blocking the main thread. */ 
 private static final boolean ourPrecreatePublisherLogs; 
 /** Flag to indicate if we want to send messages in the SWIFT EventQueue thread instead of the caller thread. All user requests are executed asynchronously in the SWIFT EventQueue thread when this is enabled. By default we send messages from the caller thread. This can be enabled for high throughput send requirements. Please see Prop#41056 for more details. */ 
 private static final boolean ourSendInEventQueueThreadEnabled; 
 /** Flag indicating if this resolver should take over the responsibility for its domain even if another resolver is running already. This property is valid only for resolvers. This will be set to true for the resolvers in DR in case of DR event and when a new resolver takes over a domain - the existing resolver should abort. Please note that this property should be used carefully so talk to any SWIFT ops person before you set this to true. See Prop#52725 for more details. */ 
 private static final boolean ourForceDomainTakeOver; 
 /** The interval in milliseconds at which we want to publish SWIFT related stats to a remote stats server. If this value is zero - we disable publishing SWIFT stats. */ 
 private static final long ourSwiftStatsPublishingPeriodMs; 
 /** Offset by which the Resolver should increment the session key for a namespace when a new session is being forced on that namespace. By default we always increment session keys by one. This property should only be used by experts in emergency production issues like loss of registry. See Prop#52696 for more details. */ 
 private static final int ourSessionKeyIncrementOffset; 
 /** Flag to indicate if we want to enable the use of burning catsjni thread for receiving multicast data. We do not enable this by default since enabling this causes catsjni thread to use one full core. Use of burning catsjni thread helps to avoid interrupts and context switches due to EventCompletionPort. This is recommended to be used when we lock threads to reserved cores. */ 
 private static final boolean ourUseCatsJniBurningThread; 
 /** The number of socket poll operations after which we want to yield the CPU when using catsjni burning thread. This occasional yielding can help to prevent JVM freezing. */ 
 private static final int ourCatsJniBurningThreadYieldThreshold; 
 /** Flag to indicate that this SWIFT application is configured and allowed to connect to applications running in the enterprise network. This is generally false but will only be set to true for applications that need to communicate with applications like Head and STAR running on Windows. */ 
 private static final boolean ourAllowEnterpriseNetworkConnections; 
 /** Flag to indicate that the fds created by SWIFT should automatically get closed on fork and exec of a new subprocess. This causes SWIFT to set the close-on-exec flag for the file descriptors so that the file descriptor is closed when any of the exec family functions succeed. This is especially required to avoid the problem where a child process inherits sockets from the parent SWIFT process and keeps them open unnecessarily. Note that currently this flag only avoids multicast sockets from getting duplicated in the child process. Please see Prop#87932 for more details. */ 
 private static final boolean ourCloseFdsOnSubProcessExec; 
 /** Flag to skip TCP acceptor verification at the startup. Every SWIFT process connects to itself at the startup as a sanity check for accept/connect operations. Default is false. */ 
 private static final boolean ourSkipTcpAcceptorVerification; 
 /** Flag to disable sending periodic ClientHeartbeat messages to ourselves. */ 
 private static final boolean ourDisableSelfClientHeartbeat; 
 /** Number of milliseconds for Ace handshake to complete with a peer before we issue a SONAR alert to indicate issues with Kerberos authentication. If this value is zero - we do not check for Ace handshake timeouts for peers. */ 
 private static final long ourPeerAceHandshakeTimeoutMs; 
 /** Flag to enable Kerberos authentication for SWIFT TCP connections. Default is false. */ 
 private static final boolean ourEnableKerberosAuthentication; 
 /** The kerberos service principal name for this application. E.g. 'SWIFT/s1trd.swift.johnwick771981.com' */ 
 private static final String ourServicePrincipalName; 
 /** The patterns for kerberos service principal names that this application is allowed to connect to. E.g. '^SWIFT/.*\\.swift\\.johnwick771981\\.(com|cn)'. Static service principal name whitelist is preferred where possible. */ 
 private static final List<String> ourServicePrincipalNamePatternWhitelist; 
 /** The list of kerberos service principals that this application is allowed to connect to. */ 
 private static final List<String> ourServicePrincipalNameWhitelist; 
 /** The patterns for encrypted namespaces and it can be specified in the form of domain:app_name\\.instance_name:subdomain example: '/guas/peeqtrd/.*,/guas/jpeqtrd/ordersys/0'. */ 
 private static final List<String> ourEncryptedNamespaceList; 
 /** The patterns for MAC enabled namespaces and it can be specified in the form of domain:app_name\\.instance_name:subdomain example: '/guas/peeqtrd/.*,/guas/jpeqtrd/ordersys/0'. */ 
 private static final List<String> ourMACEnabledNamespaceList; 
 /** Vault path prefix used for generating a vault path corresponding to a GUAS domain or namespace. */ 
 private static final String ourVaultPathPrefix; 
 /** Secret key length in bytes. */ 
 private static final int ourSecretKeyLengthInBytes; 
 /** Pattern matching domains for which Vault based Swift keys are enabled. */ 
 private static final String ourVaultEnabledDomainsPattern; 
 /** Vault cluster name for reading secret keys from Vault. */ 
 private static final String ourVaultClusterName; 
 /** Threshold is milliseconds after which we reduce our logging if connection to resolver is not successful. Default is 365 days to effectively never trigger log reduction under normal circumstances. Note: This property should be used together with reducedTimeoutLogFrequencyMs for effective log control. */ 
 private static final Long ourTimeoutLogReductionThresholdMs; 
 /** Frequency at which log messages should be logged after hitting the log reduction threshold. Default is 0 to ensure all attempts are logged. Note: This property should be used together with timeoutLogReductionThresholdMs for effective log control. */ 
 private static final Long ourReducedTimeoutLogFrequencyMs; 

//# 436 "./src/java/johnwick771981/common/util/propertiesclass.h"
    /*
     * Define a Logger for this class based on the Logger namespace given by user.
     * If its not given, use the property prefix as the namespace.
     */




    /** Logger */
    private static final java.util.logging.Logger LOG = johnwick771981.common.util.LogFactory.getLogger("johnwick771981.smart.swift");


    /*
     * Generate the static initializer via MAKE_INIT.
     */
    static {
//# 462 "./src/java/johnwick771981/common/util/propertiesclass.h"
        try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "centralResolverHostNames")) { 
 ourCentralResolverHostNames = PropertiesHandler.getStringListProperty("johnwick771981.smart.swift" + "." + "centralResolverHostNames", ","); } 
 else { 
 ourCentralResolverHostNames = (List<String>) null; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "centralResolverServiceName")) { 
 ourCentralResolverServiceName = PropertiesHandler.getProperty("johnwick771981.smart.swift" + "." + "centralResolverServiceName"); } 
 else { 
 ourCentralResolverServiceName = null; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "centralResolverPort")) { 
 ourCentralResolverPort = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "centralResolverPort"); } 
 else { 
 ourCentralResolverPort = 9043; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "domainName")) { 
 ourDomainName = PropertiesHandler.getProperty("johnwick771981.smart.swift" + "." + "domainName"); } 
 else { 
 ourDomainName = null; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "heartbeatPeriodMs")) { 
 ourHeartbeatPeriodMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "heartbeatPeriodMs"); } 
 else { 
 ourHeartbeatPeriodMs = 5 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "timeoutPollPeriodMs")) { 
 ourTimeoutPollPeriodMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "timeoutPollPeriodMs"); } 
 else { 
 ourTimeoutPollPeriodMs = 10 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "heartbeatTimeoutMs")) { 
 ourHeartbeatTimeoutMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "heartbeatTimeoutMs"); } 
 else { 
 ourHeartbeatTimeoutMs = 30 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "transportProtocol")) { 
 ourTransportProtocol = PropertiesHandler.getProperty("johnwick771981.smart.swift" + "." + "transportProtocol"); } 
 else { 
 ourTransportProtocol = null; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "swiftStatsCollectionPeriod")) { 
 ourSwiftStatsCollectionPeriod = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "swiftStatsCollectionPeriod"); } 
 else { 
 ourSwiftStatsCollectionPeriod = 60 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "maxCentralResolverServiceRegistrationAttempts")) { 
 ourMaxCentralResolverServiceRegistrationAttempts = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "maxCentralResolverServiceRegistrationAttempts"); } 
 else { 
 ourMaxCentralResolverServiceRegistrationAttempts = 15; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "maxCentralResolverServiceLookUpAttempts")) { 
 ourMaxCentralResolverServiceLookUpAttempts = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "maxCentralResolverServiceLookUpAttempts"); } 
 else { 
 ourMaxCentralResolverServiceLookUpAttempts = 15; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "retransmissionRequestsRcvdThreshold")) { 
 ourRetransmissionRequestsRcvdThreshold = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "retransmissionRequestsRcvdThreshold"); } 
 else { 
 ourRetransmissionRequestsRcvdThreshold = 10 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "retransmissionRequestsRcvdPerMsgSentThreshold")) { 
 ourRetransmissionRequestsRcvdPerMsgSentThreshold = PropertiesHandler.getDoubleProperty("johnwick771981.smart.swift" + "." + "retransmissionRequestsRcvdPerMsgSentThreshold"); } 
 else { 
 ourRetransmissionRequestsRcvdPerMsgSentThreshold = 0.15; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "retransmissionRequestsRcvdLowerLimit")) { 
 ourRetransmissionRequestsRcvdLowerLimit = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "retransmissionRequestsRcvdLowerLimit"); } 
 else { 
 ourRetransmissionRequestsRcvdLowerLimit = 500; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "retransmissionsRequestedThreshold")) { 
 ourRetransmissionsRequestedThreshold = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "retransmissionsRequestedThreshold"); } 
 else { 
 ourRetransmissionsRequestedThreshold = 10 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "retransmissionsRequestedPerMsgRcvdThreshold")) { 
 ourRetransmissionsRequestedPerMsgRcvdThreshold = PropertiesHandler.getDoubleProperty("johnwick771981.smart.swift" + "." + "retransmissionsRequestedPerMsgRcvdThreshold"); } 
 else { 
 ourRetransmissionsRequestedPerMsgRcvdThreshold = 0.1; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "retransmissionsRequestedLowerLimit")) { 
 ourRetransmissionsRequestedLowerLimit = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "retransmissionsRequestedLowerLimit"); } 
 else { 
 ourRetransmissionsRequestedLowerLimit = 100; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "mcastNoTopicMsgsPerSecThreshold")) { 
 ourMcastNoTopicMsgsPerSecThreshold = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "mcastNoTopicMsgsPerSecThreshold"); } 
 else { 
 ourMcastNoTopicMsgsPerSecThreshold = 10 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "mcastNoTopicMsgsPerDataMsgThreshold")) { 
 ourMcastNoTopicMsgsPerDataMsgThreshold = PropertiesHandler.getDoubleProperty("johnwick771981.smart.swift" + "." + "mcastNoTopicMsgsPerDataMsgThreshold"); } 
 else { 
 ourMcastNoTopicMsgsPerDataMsgThreshold = 10; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "invalidHeaderMsgsReceivedThreshold")) { 
 ourInvalidHeaderMsgsReceivedThreshold = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "invalidHeaderMsgsReceivedThreshold"); } 
 else { 
 ourInvalidHeaderMsgsReceivedThreshold = 10000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "tcpReceiveBufferSize")) { 
 ourTcpReceiveBufferSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "tcpReceiveBufferSize"); } 
 else { 
 ourTcpReceiveBufferSize = 1024 * 1024; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "tcpSendBufferSize")) { 
 ourTcpSendBufferSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "tcpSendBufferSize"); } 
 else { 
 ourTcpSendBufferSize = 256 * 1024; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "tcpSessionReceiveBufferSize")) { 
 ourTcpSessionReceiveBufferSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "tcpSessionReceiveBufferSize"); } 
 else { 
 ourTcpSessionReceiveBufferSize = 128 * 1024; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "tcpScratchBufferSize")) { 
 ourTcpScratchBufferSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "tcpScratchBufferSize"); } 
 else { 
 ourTcpScratchBufferSize = 32 * 1024; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "tcpReconnectAttemptInterval")) { 
 ourTcpReconnectAttemptInterval = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "tcpReconnectAttemptInterval"); } 
 else { 
 ourTcpReconnectAttemptInterval = 5000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "reconnectAttemptMaxBackOff")) { 
 ourReconnectAttemptMaxBackOff = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "reconnectAttemptMaxBackOff"); } 
 else { 
 ourReconnectAttemptMaxBackOff = 6; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "tcpConnectTimeoutMs")) { 
 ourTcpConnectTimeoutMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "tcpConnectTimeoutMs"); } 
 else { 
 ourTcpConnectTimeoutMs = 0; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "tcpWriteTimeoutMs")) { 
 ourTcpWriteTimeoutMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "tcpWriteTimeoutMs"); } 
 else { 
 ourTcpWriteTimeoutMs = 60 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "tcpHeartbeatIntervalMs")) { 
 ourTcpHeartbeatIntervalMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "tcpHeartbeatIntervalMs"); } 
 else { 
 ourTcpHeartbeatIntervalMs = 30 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "tcpHeartbeatTimeoutMs")) { 
 ourTcpHeartbeatTimeoutMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "tcpHeartbeatTimeoutMs"); } 
 else { 
 ourTcpHeartbeatTimeoutMs = 120 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "mcastAddressLow")) { 
 ourMcastAddressLow = PropertiesHandler.getProperty("johnwick771981.smart.swift" + "." + "mcastAddressLow"); } 
 else { 
 ourMcastAddressLow = "239.193.254.130"; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "applicationId")) { 
 ourApplicationId = PropertiesHandler.getProperty("johnwick771981.smart.swift" + "." + "applicationId"); } 
 else { 
 ourApplicationId = "AnonymousApp"; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "mcastAddressHigh")) { 
 ourMcastAddressHigh = PropertiesHandler.getProperty("johnwick771981.smart.swift" + "." + "mcastAddressHigh"); } 
 else { 
 ourMcastAddressHigh = "239.193.254.134"; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "javaMcastSocketReceiveBufferSize")) { 
 ourJavaMcastSocketReceiveBufferSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "javaMcastSocketReceiveBufferSize"); } 
 else { 
 ourJavaMcastSocketReceiveBufferSize = 8 * 1024 * 1024; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "catsJniMcastSocketReceiveBufferSize")) { 
 ourCatsJniMcastSocketReceiveBufferSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "catsJniMcastSocketReceiveBufferSize"); } 
 else { 
 ourCatsJniMcastSocketReceiveBufferSize = 6 * 1024 * 1024; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "mcastSocketSendBufferSize")) { 
 ourMcastSocketSendBufferSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "mcastSocketSendBufferSize"); } 
 else { 
 ourMcastSocketSendBufferSize = 2 * 1024 * 1024; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "maxAllowedMulticastDataSize")) { 
 ourMaxAllowedMulticastDataSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "maxAllowedMulticastDataSize"); } 
 else { 
 ourMaxAllowedMulticastDataSize = 65466; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "swiftStatsCollectionEnabled")) { 
 ourSwiftStatsCollectionEnabled = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "swiftStatsCollectionEnabled"); } 
 else { 
 ourSwiftStatsCollectionEnabled = true; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "receiverMaxMiddlewareQueueSize")) { 
 ourReceiverMaxMiddlewareQueueSize = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "receiverMaxMiddlewareQueueSize"); } 
 else { 
 ourReceiverMaxMiddlewareQueueSize = 300000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "middlewareQueueSizeWarnThresholdRatio")) { 
 ourMiddlewareQueueSizeWarnThresholdRatio = PropertiesHandler.getDoubleProperty("johnwick771981.smart.swift" + "." + "middlewareQueueSizeWarnThresholdRatio"); } 
 else { 
 ourMiddlewareQueueSizeWarnThresholdRatio = 0.8; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "threadBreakdownLogEnabled")) { 
 ourThreadBreakdownLogEnabled = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "threadBreakdownLogEnabled"); } 
 else { 
 ourThreadBreakdownLogEnabled = true; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "transportStatsLoggingEnabled")) { 
 ourTransportStatsLoggingEnabled = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "transportStatsLoggingEnabled"); } 
 else { 
 ourTransportStatsLoggingEnabled = true; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "usedMemoryImagesToCache")) { 
 ourUsedMemoryImagesToCache = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "usedMemoryImagesToCache"); } 
 else { 
 ourUsedMemoryImagesToCache = 10; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "networkInterfacePrefix")) { 
 ourNetworkInterfacePrefix = PropertiesHandler.getProperty("johnwick771981.smart.swift" + "." + "networkInterfacePrefix"); } 
 else { 
 ourNetworkInterfacePrefix = "data."; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "flushTimeoutMs")) { 
 ourFlushTimeoutMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "flushTimeoutMs"); } 
 else { 
 ourFlushTimeoutMs = 5 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "tcpNetworkLayerFlushTimeoutMs")) { 
 ourTcpNetworkLayerFlushTimeoutMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "tcpNetworkLayerFlushTimeoutMs"); } 
 else { 
 ourTcpNetworkLayerFlushTimeoutMs = 1 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "flushDoneNotificationDelayMs")) { 
 ourFlushDoneNotificationDelayMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "flushDoneNotificationDelayMs"); } 
 else { 
 ourFlushDoneNotificationDelayMs = 0; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "allowTrafficPrioritization")) { 
 ourAllowTrafficPrioritization = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "allowTrafficPrioritization"); } 
 else { 
 ourAllowTrafficPrioritization = false; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "ignoreSelf")) { 
 ourIgnoreSelf = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "ignoreSelf"); } 
 else { 
 ourIgnoreSelf = true; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "channelIDRegistryFile")) { 
 ourChannelIDRegistryFile = PropertiesHandler.getProperty("johnwick771981.smart.swift" + "." + "channelIDRegistryFile"); } 
 else { 
 ourChannelIDRegistryFile = "ChannelIDRegistry"; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "tcpListenPortLow")) { 
 ourTcpListenPortLow = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "tcpListenPortLow"); } 
 else { 
 ourTcpListenPortLow = 58001; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "tcpListenPortHigh")) { 
 ourTcpListenPortHigh = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "tcpListenPortHigh"); } 
 else { 
 ourTcpListenPortHigh = 58500; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "maxMessagesPerFlush")) { 
 ourMaxMessagesPerFlush = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "maxMessagesPerFlush"); } 
 else { 
 ourMaxMessagesPerFlush = 100; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "maxAllowedChannelBufferSize")) { 
 ourMaxAllowedChannelBufferSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "maxAllowedChannelBufferSize"); } 
 else { 
 ourMaxAllowedChannelBufferSize = 10 * 1024 * 1024; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "reuseReceiverChannel")) { 
 ourReuseReceiverChannel = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "reuseReceiverChannel"); } 
 else { 
 ourReuseReceiverChannel = false; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "numClientsThresholdForResolverMBean")) { 
 ourNumClientsThresholdForResolverMBean = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "numClientsThresholdForResolverMBean"); } 
 else { 
 ourNumClientsThresholdForResolverMBean = 2000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "useCatsJniMcastSockets")) { 
 ourUseCatsJniMcastSockets = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "useCatsJniMcastSockets"); } 
 else { 
 ourUseCatsJniMcastSockets = false; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "useCatsJniMcastSocketsForSend")) { 
 ourUseCatsJniMcastSocketsForSend = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "useCatsJniMcastSocketsForSend"); } 
 else { 
 ourUseCatsJniMcastSocketsForSend = false; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "multicastKeepAliveIntervalMs")) { 
 ourMulticastKeepAliveIntervalMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "multicastKeepAliveIntervalMs"); } 
 else { 
 ourMulticastKeepAliveIntervalMs = 60 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "multicastKeepAliveTimeoutMs")) { 
 ourMulticastKeepAliveTimeoutMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "multicastKeepAliveTimeoutMs"); } 
 else { 
 ourMulticastKeepAliveTimeoutMs = 0; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "durableDataPoolSize")) { 
 ourDurableDataPoolSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "durableDataPoolSize"); } 
 else { 
 ourDurableDataPoolSize = 100000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "durableSwiftStatsEnabled")) { 
 ourDurableSwiftStatsEnabled = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "durableSwiftStatsEnabled"); } 
 else { 
 ourDurableSwiftStatsEnabled = true; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "lossSimulationEnabled")) { 
 ourLossSimulationEnabled = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "lossSimulationEnabled"); } 
 else { 
 ourLossSimulationEnabled = false; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "lossSimulationMsgWindowSize")) { 
 ourLossSimulationMsgWindowSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "lossSimulationMsgWindowSize"); } 
 else { 
 ourLossSimulationMsgWindowSize = 0; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "lossSizePerMsgWindow")) { 
 ourLossSizePerMsgWindow = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "lossSizePerMsgWindow"); } 
 else { 
 ourLossSizePerMsgWindow = 0; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "exposeMBeansToSonar")) { 
 ourExposeMBeansToSonar = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "exposeMBeansToSonar"); } 
 else { 
 ourExposeMBeansToSonar = true; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "delayBeforeLimitingMiddlewareQueueSizeMs")) { 
 ourDelayBeforeLimitingMiddlewareQueueSizeMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "delayBeforeLimitingMiddlewareQueueSizeMs"); } 
 else { 
 ourDelayBeforeLimitingMiddlewareQueueSizeMs = 2 * 60 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "runResolverInDurableMode")) { 
 ourRunResolverInDurableMode = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "runResolverInDurableMode"); } 
 else { 
 ourRunResolverInDurableMode = true; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "blockingEventQueueName")) { 
 ourBlockingEventQueueName = PropertiesHandler.getProperty("johnwick771981.smart.swift" + "." + "blockingEventQueueName"); } 
 else { 
 ourBlockingEventQueueName = "johnwick771981.common.util.concurrent.BlockingMultiplexingQueue"; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "maxEventQueueSize")) { 
 ourMaxEventQueueSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "maxEventQueueSize"); } 
 else { 
 ourMaxEventQueueSize = 256 * 1024; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "queueSizeWarningThresholdRatio")) { 
 ourQueueSizeWarningThresholdRatio = PropertiesHandler.getDoubleProperty("johnwick771981.smart.swift" + "." + "queueSizeWarningThresholdRatio"); } 
 else { 
 ourQueueSizeWarningThresholdRatio = 0.8; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "maxOrderedNamespaceBufferedBytes")) { 
 ourMaxOrderedNamespaceBufferedBytes = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "maxOrderedNamespaceBufferedBytes"); } 
 else { 
 ourMaxOrderedNamespaceBufferedBytes = (10 * 1024 * 1024); 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "messageCacheMaxBytes")) { 
 ourMessageCacheMaxBytes = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "messageCacheMaxBytes"); } 
 else { 
 ourMessageCacheMaxBytes = (768 * 1024 * 1024); 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "messageCacheBytesRatioThreshold")) { 
 ourMsgCacheUtilizationWarnThresholdRatio = PropertiesHandler.getDoubleProperty("johnwick771981.smart.swift" + "." + "messageCacheBytesRatioThreshold"); } 
 else { 
 ourMsgCacheUtilizationWarnThresholdRatio = 0.8; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "initPublisherMessageCacheBufferSize")) { 
 ourInitPublisherMessageCacheBufferSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "initPublisherMessageCacheBufferSize"); } 
 else { 
 ourInitPublisherMessageCacheBufferSize = 30; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "minPublisherMessageCacheBufferSize")) { 
 ourMinPublisherMessageCacheBufferSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "minPublisherMessageCacheBufferSize"); } 
 else { 
 ourMinPublisherMessageCacheBufferSize = 35; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "defaultHeartbeatRate")) { 
 ourDefaultHeartbeatRate = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "defaultHeartbeatRate"); } 
 else { 
 ourDefaultHeartbeatRate = (10 * 1000); 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "deletePublisherLogsInSeparateThread")) { 
 ourDeletePublisherLogsInSeparateThread = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "deletePublisherLogsInSeparateThread"); } 
 else { 
 ourDeletePublisherLogsInSeparateThread = true; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "precreatePublisherLogs")) { 
 ourPrecreatePublisherLogs = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "precreatePublisherLogs"); } 
 else { 
 ourPrecreatePublisherLogs = true; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "sendInEventQueueThreadEnabled")) { 
 ourSendInEventQueueThreadEnabled = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "sendInEventQueueThreadEnabled"); } 
 else { 
 ourSendInEventQueueThreadEnabled = false; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "forceDomainTakeOver")) { 
 ourForceDomainTakeOver = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "forceDomainTakeOver"); } 
 else { 
 ourForceDomainTakeOver = false; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "swiftStatsPublishingPeriodMs")) { 
 ourSwiftStatsPublishingPeriodMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "swiftStatsPublishingPeriodMs"); } 
 else { 
 ourSwiftStatsPublishingPeriodMs = 0; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "sessionKeyIncrementOffset")) { 
 ourSessionKeyIncrementOffset = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "sessionKeyIncrementOffset"); } 
 else { 
 ourSessionKeyIncrementOffset = 1; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "useCatsJniBurningThread")) { 
 ourUseCatsJniBurningThread = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "useCatsJniBurningThread"); } 
 else { 
 ourUseCatsJniBurningThread = false; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "catsJniBurningThreadYieldThreshold")) { 
 ourCatsJniBurningThreadYieldThreshold = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "catsJniBurningThreadYieldThreshold"); } 
 else { 
 ourCatsJniBurningThreadYieldThreshold = 10000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "allowEnterpriseNetworkConnections")) { 
 ourAllowEnterpriseNetworkConnections = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "allowEnterpriseNetworkConnections"); } 
 else { 
 ourAllowEnterpriseNetworkConnections = false; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "closeFdsOnSubProcessExec")) { 
 ourCloseFdsOnSubProcessExec = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "closeFdsOnSubProcessExec"); } 
 else { 
 ourCloseFdsOnSubProcessExec = true; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "skipTcpAcceptorVerification")) { 
 ourSkipTcpAcceptorVerification = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "skipTcpAcceptorVerification"); } 
 else { 
 ourSkipTcpAcceptorVerification = false; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "disableSelfClientHeartbeat")) { 
 ourDisableSelfClientHeartbeat = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "disableSelfClientHeartbeat"); } 
 else { 
 ourDisableSelfClientHeartbeat = false; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "peerAceHandshakeTimeoutMs")) { 
 ourPeerAceHandshakeTimeoutMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "peerAceHandshakeTimeoutMs"); } 
 else { 
 ourPeerAceHandshakeTimeoutMs = 5 * 60 * 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "enableKerberosAuthentication")) { 
 ourEnableKerberosAuthentication = PropertiesHandler.getBooleanProperty("johnwick771981.smart.swift" + "." + "enableKerberosAuthentication"); } 
 else { 
 ourEnableKerberosAuthentication = false; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "servicePrincipalName")) { 
 ourServicePrincipalName = PropertiesHandler.getProperty("johnwick771981.smart.swift" + "." + "servicePrincipalName"); } 
 else { 
 ourServicePrincipalName = null; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "servicePrincipalNamePatternWhitelist")) { 
 ourServicePrincipalNamePatternWhitelist = PropertiesHandler.getStringListProperty("johnwick771981.smart.swift" + "." + "servicePrincipalNamePatternWhitelist", ","); } 
 else { 
 ourServicePrincipalNamePatternWhitelist = (List<String>) null; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "servicePrincipalNameWhitelist")) { 
 ourServicePrincipalNameWhitelist = PropertiesHandler.getStringListProperty("johnwick771981.smart.swift" + "." + "servicePrincipalNameWhitelist", ","); } 
 else { 
 ourServicePrincipalNameWhitelist = (List<String>) null; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "encryptedNamespaceList")) { 
 ourEncryptedNamespaceList = PropertiesHandler.getStringListProperty("johnwick771981.smart.swift" + "." + "encryptedNamespaceList", ","); } 
 else { 
 ourEncryptedNamespaceList = (List<String>) null; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "MACEnabledNamespaceList")) { 
 ourMACEnabledNamespaceList = PropertiesHandler.getStringListProperty("johnwick771981.smart.swift" + "." + "MACEnabledNamespaceList", ","); } 
 else { 
 ourMACEnabledNamespaceList = (List<String>) null; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "vaultPathPrefix")) { 
 ourVaultPathPrefix = PropertiesHandler.getProperty("johnwick771981.smart.swift" + "." + "vaultPathPrefix"); } 
 else { 
 ourVaultPathPrefix = "/secret/swift/staging"; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "secretKeyLengthInBytes")) { 
 ourSecretKeyLengthInBytes = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift" + "." + "secretKeyLengthInBytes"); } 
 else { 
 ourSecretKeyLengthInBytes = 16; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "vaultEnabledDomainsPattern")) { 
 ourVaultEnabledDomainsPattern = PropertiesHandler.getProperty("johnwick771981.smart.swift" + "." + "vaultEnabledDomainsPattern"); } 
 else { 
 ourVaultEnabledDomainsPattern = null; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "vaultClusterName")) { 
 ourVaultClusterName = PropertiesHandler.getProperty("johnwick771981.smart.swift" + "." + "vaultClusterName"); } 
 else { 
 ourVaultClusterName = "prod"; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "timeoutLogReductionThresholdMs")) { 
 ourTimeoutLogReductionThresholdMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "timeoutLogReductionThresholdMs"); } 
 else { 
 ourTimeoutLogReductionThresholdMs = 365 * 24 * 3600 * 1000L; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift" + "." + "reducedTimeoutLogFrequencyMs")) { 
 ourReducedTimeoutLogFrequencyMs = PropertiesHandler.getLongProperty("johnwick771981.smart.swift" + "." + "reducedTimeoutLogFrequencyMs"); } 
 else { 
 ourReducedTimeoutLogFrequencyMs = 0L; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 

//# 473 "./src/java/johnwick771981/common/util/propertiesclass.h"
    }


    /* ********************** Class Methods ******************** */

    /*
     * Generate the various gettor methods via MAKE_GETTOR.
     */
//# 491 "./src/java/johnwick771981/common/util/propertiesclass.h"
    /** The list of central resolver hostnames. This normally includes primary and backup central resolvers. Note that actually only one CentralResolver should be running at any time on one of these hosts. All client applications and domain resolvers normally connect to first central resolver in the list. In case this central resolver goes down - these clients automatically fail over to the next central resolver from configured list. */ 
 public static List<String> getCentralResolverHostNames() { return ourCentralResolverHostNames; } 
 
 /** The service name used to register Central Resolver with Service Director. SWIFT client applications use this service name to discover and connect to Central Resolver. In case the central resolver goes down - these clients will automatically retry locating it. */ 
 public static String getCentralResolverServiceName() { return ourCentralResolverServiceName; } 
 
 /** The port on which the CentralResolver would be listening. Clients would talk to CentralResolver by connecting to this port. */ 
 public static int getCentralResolverPort() { return ourCentralResolverPort; } 
 
 /** The domain name on which the Domain Resolver need to be launched. */ 
 public static String getDomainName() { return ourDomainName; } 
 
 /** Milliseconds between generation of outgoing heartbeats to be sent to the Resolver. */ 
 public static long getHeartbeatPeriodMs() { return ourHeartbeatPeriodMs; } 
 
 /** Milliseconds between polling for timeout of incoming heartbeats from the Resolver. */ 
 public static long getTimeoutPollPeriodMs() { return ourTimeoutPollPeriodMs; } 
 
 /** The time within which if single heartbeat is not received the heartbeat timeout is triggered. */ 
 public static long getHeartbeatTimeoutMs() { return ourHeartbeatTimeoutMs; } 
 
 /** Specifies the underlying transport protocol for Swift. */ 
 public static String getTransportProtocol() { return ourTransportProtocol; } 
 
 /** The time period for Swift stats collector. */ 
 public static long getSwiftStatsCollectionPeriod() { return ourSwiftStatsCollectionPeriod; } 
 
 /** The maximum number of service registration attempts with Service Director before Central Resolver exits. */ 
 public static int getMaxCentralResolverServiceRegistrationAttempts() { return ourMaxCentralResolverServiceRegistrationAttempts; } 
 
 /** The maximum attempts for Central Resolver service look up before newly launched client gives up. */ 
 public static int getMaxCentralResolverServiceLookUpAttempts() { return ourMaxCentralResolverServiceLookUpAttempts; } 
 
 /** The threshold for the number of retransmission requests received in a single stats collection interval. If the count of restransmmissions received is greater than this - a SONAR warning will be triggered. */ 
 public static int getRetransmissionRequestsRcvdThreshold() { return ourRetransmissionRequestsRcvdThreshold; } 
 
 /** The maximum allowed ratio of the number of retransmissions requested to the total number of messages sent. If the ratio is greater than this threshold - a SONAR warning will be triggered. */ 
 public static double getRetransmissionRequestsRcvdPerMsgSentThreshold() { return ourRetransmissionRequestsRcvdPerMsgSentThreshold; } 
 
 /** The lower limit for the number of retransmission requests received below which we do not trigger a warning even if the retransmissions requested to messages sent ratio exceeds the threshold. */ 
 public static int getRetransmissionRequestsRcvdLowerLimit() { return ourRetransmissionRequestsRcvdLowerLimit; } 
 
 /** The threshold for the number of retransmissions requested in a single stats collection interval. If the count of restransmmissions requested is greater than this - a SONAR warning will be triggered. */ 
 public static int getRetransmissionsRequestedThreshold() { return ourRetransmissionsRequestedThreshold; } 
 
 /** The threshold ratio of the number of retransmissions requested to the number of messages received after which a SONAR warning should be triggered. */ 
 public static double getRetransmissionsRequestedPerMsgRcvdThreshold() { return ourRetransmissionsRequestedPerMsgRcvdThreshold; } 
 
 /** The lower limit for the number of retransmissions requested below which SONAR warnings will not be triggered even if the retransmissions requested to messages received ratio exceeds the threshold. */ 
 public static int getRetransmissionsRequestedLowerLimit() { return ourRetransmissionsRequestedLowerLimit; } 
 
 /** The threshold for the number of multicast noTopic messages received per second. If the count of multicast noTopic messages is more than this - a SONAR warning is triggered. If the value is 0 we disable the SONAR alerts. */ 
 public static int getMcastNoTopicMsgsPerSecThreshold() { return ourMcastNoTopicMsgsPerSecThreshold; } 
 
 /** The threshold for the ratio of multicast noTopic messages received to the number of data messages received in a single stats collection interval. A SONAR warning is triggered if the ratio exceeds this threshold. If the value is 0 we disable the SONAR alerts. */ 
 public static double getMcastNoTopicMsgsPerDataMsgThreshold() { return ourMcastNoTopicMsgsPerDataMsgThreshold; } 
 
 /** The threshold for the number of invalid header messages received after which a SONAR warning is triggered. */ 
 public static int getInvalidHeaderMsgsReceivedThreshold() { return ourInvalidHeaderMsgsReceivedThreshold; } 
 
 /** Used to set the SO_RCVBUF option for TCP sockets created by Swift. */ 
 public static int getTcpReceiveBufferSize() { return ourTcpReceiveBufferSize; } 
 
 /** Used to set the SO_SNDBUF option for TCP sockets created by Swift. */ 
 public static int getTcpSendBufferSize() { return ourTcpSendBufferSize; } 
 
 /** Each TCPSession contains two buffers of this size to cache received data until it can be processed. */ 
 public static int getTcpSessionReceiveBufferSize() { return ourTcpSessionReceiveBufferSize; } 
 
 /** Size of the TCP scratch buffer. This value will be used to decide how much data to combine together into an outgoing tcp packet. */ 
 public static int getTcpScratchBufferSize() { return ourTcpScratchBufferSize; } 
 
 /** The delay before making reconnect attempt when a TCP connection is closed abruptly or could not connect. */ 
 public static long getTcpReconnectAttemptInterval() { return ourTcpReconnectAttemptInterval; } 
 
 /** While making reconnect attempts - we linearly scale the reconnect attempt interval by the number of attempts made so far in order to prevent too many connection attempts. No scaling is performed if this value is zero. */ 
 public static int getReconnectAttemptMaxBackOff() { return ourReconnectAttemptMaxBackOff; } 
 
 /** Numbers of milliseconds to wait for TCP connection attempts to succeed before aborting these attempts. This will never timeout if set to 0. */ 
 public static long getTcpConnectTimeoutMs() { return ourTcpConnectTimeoutMs; } 
 
 /** Number of milliseconds to wait before closing a connection and attempting to reconnect if a TCP write is taking too long. A write timeout indicates that the connection is perhaps dead or in some sort of bad state. */ 
 public static long getTcpWriteTimeoutMs() { return ourTcpWriteTimeoutMs; } 
 
 /** The interval in milliseconds at which periodic heartbeats are sent to each TCP remote peer. These messages are sent to check and clear any bad state of TCP connections. If this value is zero - we disable SWIFT TCP heartbeats. */ 
 public static long getTcpHeartbeatIntervalMs() { return ourTcpHeartbeatIntervalMs; } 
 
 /** The interval in milliseconds at which we check for heartbeat timeout of each TCP remote peer. If no heartbeat is received from a peer within this time - we reinitialize connection with that peer. If this value is zero - we do not check for SWIFT TCP heartbeat timeouts. */ 
 public static long getTcpHeartbeatTimeoutMs() { return ourTcpHeartbeatTimeoutMs; } 
 
 /** The address used as lower end for the open multicast address range. This range is used when a namespace is not configured to use any specific multicast address. */ 
 public static String getMcastAddressLow() { return ourMcastAddressLow; } 
 
 /** The identifier for this SWIFT application that uniquely identifies it in the SWIFT network. This logical name can include different details like domain and subdomain names and application name. This will be helpful for debugging purposes where log messages can give the application identifier instead of the host:port values. Please see Prop#32609 for more details. */ 
 public static String getApplicationId() { return ourApplicationId; } 
 
 /** The address used as higher end for the open multicast address range. This range is used when a namespace is not configured to use any specific multicast address. */ 
 public static String getMcastAddressHigh() { return ourMcastAddressHigh; } 
 
 /** Size of the socket receive buffer for native Java based multicast sockets. We use 8MB socket buffer as default since currently a single socket is used to receive all multicast traffic. We should perhaps reduce this buffer size when we start using multiple sockets to receive multicast. */ 
 public static int getJavaMcastSocketReceiveBufferSize() { return ourJavaMcastSocketReceiveBufferSize; } 
 
 /** Size of the socket receive buffer for multicast CATS JNI SystemSockets. We use 6MB as the default instead of a much larger size since a separate socket is created for each multicast channel. Note that socket preallocates memory in blocks and not all of this value is allocated unless there is real requirement. */ 
 public static int getCatsJniMcastSocketReceiveBufferSize() { return ourCatsJniMcastSocketReceiveBufferSize; } 
 
 /** Size of the multicast socket send buffer. */ 
 public static int getMcastSocketSendBufferSize() { return ourMcastSocketSendBufferSize; } 
 
 /** Maximum allowed size for the data portion of a multicast packet in bytes. The maximum packet size (data + headers) allowed over UDP is 65535 bytes. The UDP header is always 8 bytes. The IPv4 header is anywhere between 20 and 60 bytes. The IPv6 header is a fixed 40 bytes. This value should therefore be set based on the IP protocol being used. Note that this parameter defines the maximum size that can be sent over Swift multicast channels. Swift would send any bigger packet over TCP internally. We may want to try reducing this value even further in future which is why this is kept configurable. */ 
 public static int getMaxAllowedMulticastDataSize() { return ourMaxAllowedMulticastDataSize; } 
 
 /** Set a property for enabling Swift stats collection. */ 
 public static boolean isSwiftStatsCollectionEnabled() { return ourSwiftStatsCollectionEnabled; } 
 
 /** The maximum MWC queue size allowed before we abort the application. */ 
 public static long getReceiverMaxMiddlewareQueueSize() { return ourReceiverMaxMiddlewareQueueSize; } 
 
 /** Threshold ratio for triggering SONAR Warning alerts based on the number of events in MWC queue. Value ranges from 0.0 to 1.0. When queue size exceeds this ratio multiplied by ReceiverMaxMiddlewareQueueSize a SONAR Warning is triggered. See ReceiverMaxMiddlewareQueueSize for maximum allowed MWC queue size details. */ 
 public static double getMiddlewareQueueSizeWarnThresholdRatio() { return ourMiddlewareQueueSizeWarnThresholdRatio; } 
 
 /** True if logging of thread breakdown is enabled for <code>SwiftStatsCollector</code> false otherwise. */ 
 public static boolean isThreadBreakdownLogEnabled() { return ourThreadBreakdownLogEnabled; } 
 
 /** True if logging of transport upcall and downcall stats is enabled for <code>SwiftStatsCollector</code>- false otherwise. */ 
 public static boolean isTransportStatsLoggingEnabled() { return ourTransportStatsLoggingEnabled; } 
 
 /** The number of used memory images for <code>SwiftStatsCollector</code> to cache. */ 
 public static int getUsedMemoryImagesToCache() { return ourUsedMemoryImagesToCache; } 
 
 /** Specifies the string that precedes the hostname. If it is data - the tick interface will be picked. If it is an empty string - the enterprise interface will be picked. */ 
 public static String getNetworkInterfacePrefix() { return ourNetworkInterfacePrefix; } 
 
 /** Number of milliseconds to wait before delivering FlushDoneEvent to upper layers. This value should be sufficiently large for the application to be able to resolve the namespace. For now we use timeout period of 5 seconds. We might need to fine tune this parameter. */ 
 public static long getFlushTimeoutMs() { return ourFlushTimeoutMs; } 
 
 /** Number of milliseconds to wait for the flushing of TCPNetworkLayer to finish before we report timeout. We do this so that we do not wait indefinitely for flushing to succeed. This value should be sufficiently large for the TCP layer to flush all the sockets and make sure that the messages would have been received by the remote peers. */ 
 public static long getTcpNetworkLayerFlushTimeoutMs() { return ourTcpNetworkLayerFlushTimeoutMs; } 
 
 /** Number of milliseconds by which the FlushDone notification is delayed after flushing the TCPNetworkLayer. We delay the FlushDone notification in cases where network bandwidth is less or network delays are more to make sure that the messages does not stay in the socket buffer for long after flushing the sockets. */ 
 public static long getFlushDoneNotificationDelayMs() { return ourFlushDoneNotificationDelayMs; } 
 
 /** True if the transport is allowed to check for per-subject in-bound traffic prioritization rules and apply them. Note that checking and applying prioritization rules may have some performance impact even on traffic with no special rules. */ 
 public static boolean isAllowTrafficPrioritization() { return ourAllowTrafficPrioritization; } 
 
 /** True if we are supposed to ignore messages that were sent by this process. */ 
 public static boolean isIgnoreSelf() { return ourIgnoreSelf; } 
 
 /** Specifies the absolute path of the ChannelID registry file. This file is used by the resolver process to persist the ChannelID information. */ 
 public static String getChannelIDRegistryFile() { return ourChannelIDRegistryFile; } 
 
 /** The start port number to try binding our TCP listener to. This port range configuration should be in sync with router access list rules applied for colo to NY communication. */ 
 public static int getTcpListenPortLow() { return ourTcpListenPortLow; } 
 
 /** The end port number to try binding our TCP listener to. This port range configuration should be in sync with router access list rules applied for colo to NY communication. */ 
 public static int getTcpListenPortHigh() { return ourTcpListenPortHigh; } 
 
 /** The maximum number of messages we will attempt to flush at one time. */ 
 public static int getMaxMessagesPerFlush() { return ourMaxMessagesPerFlush; } 
 
 /** The maximum allowed number of bytes for outgoing messages that can be buffered over all named channels. Messages to be sent are dropped from the buffers if actual buffer size exceeds this limit. */ 
 public static int getMaxAllowedChannelBufferSize() { return ourMaxAllowedChannelBufferSize; } 
 
 /** Flag to indicate if we reuse the receiver channels. When this is enabled - we disable subscription on the receiver channel instead of deleting it when applications unsubscribes and reuse the same channel when application re-subscribes. Note that this is currently enabled only for Head with on-demand subscription enabled. */ 
 public static boolean isReuseReceiverChannel() { return ourReuseReceiverChannel; } 
 
 /** Threshold for the number of clients connected to the resolver. A sonar warning is triggered if the number of clients exceeds this threshold value. */ 
 public static int getNumClientsThresholdForResolverMBean() { return ourNumClientsThresholdForResolverMBean; } 
 
 /** Use the SystemSocket and EventCompletionPort classes from the catsjni library instead of Java based MulticastSocket. This allows for single-thread operation regardless of the number of addresses and ports and creates less garbage. This property currently enables use of CATS JNI sockets only for multicast receives. We will likely modify this to determine send side sockets also in future. */ 
 public static boolean isUseCatsJniMcastSockets() { return ourUseCatsJniMcastSockets; } 
 
 /** Flag indicating whether we want to use SystemSocket from the catsjni library instead of Java based MulticastSocket for sending multicast data. This property currently enables the use of catsjni sockets only for send side since we have a separate property for enabling catsjni sockets for receiving. */ 
 public static boolean isUseCatsJniMcastSocketsForSend() { return ourUseCatsJniMcastSocketsForSend; } 
 
 /** The periodic interval in milli-seconds at which we send dummy keep-alive messages on all the published multicast addresses. These messages are sent to keep the underlying multicast network paths alive since the network routers clear multicast routes that remain inactive for sometime. The default value is set to 150 seconds - slightly lower than the 3 minute timeout period used by routers to clear inactive multicast network paths. Please see Prop#37841 for more details. */ 
 public static long getMulticastKeepAliveIntervalMs() { return ourMulticastKeepAliveIntervalMs; } 
 
 /** Number of milliseconds to wait for a heartbeat on a multicast channel before we issue a SONAR alert to indicate issues with multicast communication in the network. If this value is zero - we do not check for heartbeat timeouts on multicast channels. */ 
 public static long getMulticastKeepAliveTimeoutMs() { return ourMulticastKeepAliveTimeoutMs; } 
 
 /** Size of the pool holding DurableData message instances for reuse. */ 
 public static int getDurableDataPoolSize() { return ourDurableDataPoolSize; } 
 
 /** Flag indicating if swift durable stats are enabled and should be logged. */ 
 public static boolean isDurableSwiftStatsEnabled() { return ourDurableSwiftStatsEnabled; } 
 
 /** Property indicating whether the loss simulation is enabled. When this is enabled - messages are dropped at the namespace level and not delivered to MessageSequence. This can be enabled to test SWIFT under loss conditions. */ 
 public static boolean isLossSimulationEnabled() { return ourLossSimulationEnabled; } 
 
 /** The size of the message window used when simulating loss. Loss is simulated once in every such message window. */ 
 public static int getLossSimulationMsgWindowSize() { return ourLossSimulationMsgWindowSize; } 
 
 /** The number of messages to be dropped from every message window when simulating message loss. */ 
 public static int getLossSizePerMsgWindow() { return ourLossSizePerMsgWindow; } 
 
 /** Flag to indicate if SWIFT stats should be exposed to SONAR via mbeans. */ 
 public static boolean isExposeMBeansToSonar() { return ourExposeMBeansToSonar; } 
 
 /** The delay in milli seconds after which we start imposing limit on MWC worker queue size after the application starts. We do this especially for applications like primary feed Warehouse which may recover lot of messages after a restart. Please see Prop#43258 for more details. This is enabled by default as a temporary solution until we implement Prop#44956. */ 
 public static long getDelayBeforeLimitingMiddlewareQueueSizeMs() { return ourDelayBeforeLimitingMiddlewareQueueSizeMs; } 
 
 /** Flag to indicate if the DomainResolver is configured to provide durable registration and snapshot lookup services. This is enabled by default and we disable this for DomainResolver running for "prod" domain. */ 
 public static boolean isRunResolverInDurableMode() { return ourRunResolverInDurableMode; } 
 
 /** The fully qualified queue name that we want SWIFT to use for EventQueue processing. We use this generally to pass queues like BlockingMultiplexingSpinningQueue and BlockingMultiplexingQueue which are designed to hand off payload from multiple threads to a reader thread locklessly. BlockingMultiplexingSpinningQueue will cause the EventQueue thread to spin continuously and use almost one full core even at lower message rates. This is recommended to be enabled in high performance requirement cases where we have dedicated cores reserved. Please see Prop#41056 for details. BlockingMultiplexingQueue may not be very optimal in terms of speed but it will introduce minimal lock contention. Please use magic string 'WaitingAsync' (without quotes) in the event you want to fall back to using unbounded queue. */ 
 public static String getBlockingEventQueueName() { return ourBlockingEventQueueName; } 
 
 /** The maximum size of the EventQueue. The application will abort if it tries to enqueue events more than this threshold. */ 
 public static int getMaxEventQueueSize() { return ourMaxEventQueueSize; } 
 
 /** The warning threshold for different queue size as a percentage of maximum queue size. When the queue size exceeds this threshold the resource state in SONAR will change to WARNING. This is a generic threshold that is used as a default for triggering SONAR alerts for any SWIFT queue monitoring. Specific threshold properties might exist for specialised queues. */ 
 public static double getQueueSizeWarningThresholdRatio() { return ourQueueSizeWarningThresholdRatio; } 
 
 /** The maximum number of bytes that OrderedSwiftClient can buffer for sending across all ordered namespaces until the namespace UP event is received. If the buffered bytes exceed this limit the application will terminate. This config allows users to start sending messages on ordered namespaces before the namespace UP event is received. The OrderedSwiftClient buffers those messages and sends them as soon as namespace UP is received. */ 
 public static long getMaxOrderedNamespaceBufferedBytes() { return ourMaxOrderedNamespaceBufferedBytes; } 
 
 /** The limit on the total number of bytes allowed in our message cache before we terminate the program. This limit applies globally to the total size of all message caches across all namespaces. It is used to prevent the program from running out of memory if our transmission are not acknowledged. We do not want to wait for the process to actually run out of memory - since it may behave in unexpected ways when it nears the out-of-memory point. */ 
 public static long getMessageCacheMaxBytes() { return ourMessageCacheMaxBytes; } 
 
 /** Threshold ratio for triggering SONAR warning alerts based on message cache utilization. Value ranges from 0.0 to 1.0. When cache size exceeds this ratio multiplied by MessageCacheMaxBytes a warning is triggered. Default is 0.8 (80% of max cache size). See MessageCacheMaxBytes property for maximum cache size details. */ 
 public static double getMsgCacheUtilizationWarnThresholdRatio() { return ourMsgCacheUtilizationWarnThresholdRatio; } 
 
 /** The initial size of the message cache buffer per durable namespace. The value of this should be selected so that we minimize the number of resize operations on the message cache buffer. */ 
 public static int getInitPublisherMessageCacheBufferSize() { return ourInitPublisherMessageCacheBufferSize; } 
 
 /** The minimum size of the message cache buffer per durable namespace. The value of this should be selected so that we minimize the number of resize operations on the message cache buffer. */ 
 public static int getMinPublisherMessageCacheBufferSize() { return ourMinPublisherMessageCacheBufferSize; } 
 
 /** The default heart rate used until Heartbeat monitors get their first heartbeat message. */ 
 public static long getDefaultHeartbeatRate() { return ourDefaultHeartbeatRate; } 
 
 /** Flag to indicate if the publisher log files should be deleted in a separate daemon thread. By default we use a separate thread to delete publisher logs since deleting them seems to take longer time occasionally and we do not want to block the main thread. */ 
 public static boolean isDeletePublisherLogsInSeparateThread() { return ourDeletePublisherLogsInSeparateThread; } 
 
 /** Flag to indicate if the publisher log files should be precreated in a separate daemon thread to avoid blocking the main thread. */ 
 public static boolean isPrecreatePublisherLogs() { return ourPrecreatePublisherLogs; } 
 
 /** Flag to indicate if we want to send messages in the SWIFT EventQueue thread instead of the caller thread. All user requests are executed asynchronously in the SWIFT EventQueue thread when this is enabled. By default we send messages from the caller thread. This can be enabled for high throughput send requirements. Please see Prop#41056 for more details. */ 
 public static boolean isSendInEventQueueThreadEnabled() { return ourSendInEventQueueThreadEnabled; } 
 
 /** Flag indicating if this resolver should take over the responsibility for its domain even if another resolver is running already. This property is valid only for resolvers. This will be set to true for the resolvers in DR in case of DR event and when a new resolver takes over a domain - the existing resolver should abort. Please note that this property should be used carefully so talk to any SWIFT ops person before you set this to true. See Prop#52725 for more details. */ 
 public static boolean isForceDomainTakeOver() { return ourForceDomainTakeOver; } 
 
 /** The interval in milliseconds at which we want to publish SWIFT related stats to a remote stats server. If this value is zero - we disable publishing SWIFT stats. */ 
 public static long getSwiftStatsPublishingPeriodMs() { return ourSwiftStatsPublishingPeriodMs; } 
 
 /** Offset by which the Resolver should increment the session key for a namespace when a new session is being forced on that namespace. By default we always increment session keys by one. This property should only be used by experts in emergency production issues like loss of registry. See Prop#52696 for more details. */ 
 public static int getSessionKeyIncrementOffset() { return ourSessionKeyIncrementOffset; } 
 
 /** Flag to indicate if we want to enable the use of burning catsjni thread for receiving multicast data. We do not enable this by default since enabling this causes catsjni thread to use one full core. Use of burning catsjni thread helps to avoid interrupts and context switches due to EventCompletionPort. This is recommended to be used when we lock threads to reserved cores. */ 
 public static boolean isUseCatsJniBurningThread() { return ourUseCatsJniBurningThread; } 
 
 /** The number of socket poll operations after which we want to yield the CPU when using catsjni burning thread. This occasional yielding can help to prevent JVM freezing. */ 
 public static int getCatsJniBurningThreadYieldThreshold() { return ourCatsJniBurningThreadYieldThreshold; } 
 
 /** Flag to indicate that this SWIFT application is configured and allowed to connect to applications running in the enterprise network. This is generally false but will only be set to true for applications that need to communicate with applications like Head and STAR running on Windows. */ 
 public static boolean isAllowEnterpriseNetworkConnections() { return ourAllowEnterpriseNetworkConnections; } 
 
 /** Flag to indicate that the fds created by SWIFT should automatically get closed on fork and exec of a new subprocess. This causes SWIFT to set the close-on-exec flag for the file descriptors so that the file descriptor is closed when any of the exec family functions succeed. This is especially required to avoid the problem where a child process inherits sockets from the parent SWIFT process and keeps them open unnecessarily. Note that currently this flag only avoids multicast sockets from getting duplicated in the child process. Please see Prop#87932 for more details. */ 
 public static boolean isCloseFdsOnSubProcessExec() { return ourCloseFdsOnSubProcessExec; } 
 
 /** Flag to skip TCP acceptor verification at the startup. Every SWIFT process connects to itself at the startup as a sanity check for accept/connect operations. Default is false. */ 
 public static boolean isSkipTcpAcceptorVerification() { return ourSkipTcpAcceptorVerification; } 
 
 /** Flag to disable sending periodic ClientHeartbeat messages to ourselves. */ 
 public static boolean isDisableSelfClientHeartbeat() { return ourDisableSelfClientHeartbeat; } 
 
 /** Number of milliseconds for Ace handshake to complete with a peer before we issue a SONAR alert to indicate issues with Kerberos authentication. If this value is zero - we do not check for Ace handshake timeouts for peers. */ 
 public static long getPeerAceHandshakeTimeoutMs() { return ourPeerAceHandshakeTimeoutMs; } 
 
 /** Flag to enable Kerberos authentication for SWIFT TCP connections. Default is false. */ 
 public static boolean isEnableKerberosAuthentication() { return ourEnableKerberosAuthentication; } 
 
 /** The kerberos service principal name for this application. E.g. 'SWIFT/s1trd.swift.johnwick771981.com' */ 
 public static String getServicePrincipalName() { return ourServicePrincipalName; } 
 
 /** The patterns for kerberos service principal names that this application is allowed to connect to. E.g. '^SWIFT/.*\\.swift\\.johnwick771981\\.(com|cn)'. Static service principal name whitelist is preferred where possible. */ 
 public static List<String> getServicePrincipalNamePatternWhitelist() { return ourServicePrincipalNamePatternWhitelist; } 
 
 /** The list of kerberos service principals that this application is allowed to connect to. */ 
 public static List<String> getServicePrincipalNameWhitelist() { return ourServicePrincipalNameWhitelist; } 
 
 /** The patterns for encrypted namespaces and it can be specified in the form of domain:app_name\\.instance_name:subdomain example: '/guas/peeqtrd/.*,/guas/jpeqtrd/ordersys/0'. */ 
 public static List<String> getEncryptedNamespaceList() { return ourEncryptedNamespaceList; } 
 
 /** The patterns for MAC enabled namespaces and it can be specified in the form of domain:app_name\\.instance_name:subdomain example: '/guas/peeqtrd/.*,/guas/jpeqtrd/ordersys/0'. */ 
 public static List<String> getMACEnabledNamespaceList() { return ourMACEnabledNamespaceList; } 
 
 /** Vault path prefix used for generating a vault path corresponding to a GUAS domain or namespace. */ 
 public static String getVaultPathPrefix() { return ourVaultPathPrefix; } 
 
 /** Secret key length in bytes. */ 
 public static int getSecretKeyLengthInBytes() { return ourSecretKeyLengthInBytes; } 
 
 /** Pattern matching domains for which Vault based Swift keys are enabled. */ 
 public static String getVaultEnabledDomainsPattern() { return ourVaultEnabledDomainsPattern; } 
 
 /** Vault cluster name for reading secret keys from Vault. */ 
 public static String getVaultClusterName() { return ourVaultClusterName; } 
 
 /** Threshold is milliseconds after which we reduce our logging if connection to resolver is not successful. Default is 365 days to effectively never trigger log reduction under normal circumstances. Note: This property should be used together with reducedTimeoutLogFrequencyMs for effective log control. */ 
 public static Long getTimeoutLogReductionThresholdMs() { return ourTimeoutLogReductionThresholdMs; } 
 
 /** Frequency at which log messages should be logged after hitting the log reduction threshold. Default is 0 to ensure all attempts are logged. Note: This property should be used together with timeoutLogReductionThresholdMs for effective log control. */ 
 public static Long getReducedTimeoutLogFrequencyMs() { return ourReducedTimeoutLogFrequencyMs; } 
 

//# 503 "./src/java/johnwick771981/common/util/propertiesclass.h"
    /* ********************** Pretty Printing ******************** */

    /**
     * Log all property settings to the given logger at the given level.
     */
    public static void logProperties(java.util.logging.Logger logger,
                                     java.util.logging.Level level)
    {
//# 521 "./src/java/johnwick771981/common/util/propertiesclass.h"
        logger.log(level, "CentralResolverHostNames" + ": " + ourCentralResolverHostNames); 
 logger.log(level, "CentralResolverServiceName" + ": " + ourCentralResolverServiceName); 
 logger.log(level, "CentralResolverPort" + ": " + ourCentralResolverPort); 
 logger.log(level, "DomainName" + ": " + ourDomainName); 
 logger.log(level, "HeartbeatPeriodMs" + ": " + ourHeartbeatPeriodMs); 
 logger.log(level, "TimeoutPollPeriodMs" + ": " + ourTimeoutPollPeriodMs); 
 logger.log(level, "HeartbeatTimeoutMs" + ": " + ourHeartbeatTimeoutMs); 
 logger.log(level, "TransportProtocol" + ": " + ourTransportProtocol); 
 logger.log(level, "SwiftStatsCollectionPeriod" + ": " + ourSwiftStatsCollectionPeriod); 
 logger.log(level, "MaxCentralResolverServiceRegistrationAttempts" + ": " + ourMaxCentralResolverServiceRegistrationAttempts); 
 logger.log(level, "MaxCentralResolverServiceLookUpAttempts" + ": " + ourMaxCentralResolverServiceLookUpAttempts); 
 logger.log(level, "RetransmissionRequestsRcvdThreshold" + ": " + ourRetransmissionRequestsRcvdThreshold); 
 logger.log(level, "RetransmissionRequestsRcvdPerMsgSentThreshold" + ": " + ourRetransmissionRequestsRcvdPerMsgSentThreshold); 
 logger.log(level, "RetransmissionRequestsRcvdLowerLimit" + ": " + ourRetransmissionRequestsRcvdLowerLimit); 
 logger.log(level, "RetransmissionsRequestedThreshold" + ": " + ourRetransmissionsRequestedThreshold); 
 logger.log(level, "RetransmissionsRequestedPerMsgRcvdThreshold" + ": " + ourRetransmissionsRequestedPerMsgRcvdThreshold); 
 logger.log(level, "RetransmissionsRequestedLowerLimit" + ": " + ourRetransmissionsRequestedLowerLimit); 
 logger.log(level, "McastNoTopicMsgsPerSecThreshold" + ": " + ourMcastNoTopicMsgsPerSecThreshold); 
 logger.log(level, "McastNoTopicMsgsPerDataMsgThreshold" + ": " + ourMcastNoTopicMsgsPerDataMsgThreshold); 
 logger.log(level, "InvalidHeaderMsgsReceivedThreshold" + ": " + ourInvalidHeaderMsgsReceivedThreshold); 
 logger.log(level, "TcpReceiveBufferSize" + ": " + ourTcpReceiveBufferSize); 
 logger.log(level, "TcpSendBufferSize" + ": " + ourTcpSendBufferSize); 
 logger.log(level, "TcpSessionReceiveBufferSize" + ": " + ourTcpSessionReceiveBufferSize); 
 logger.log(level, "TcpScratchBufferSize" + ": " + ourTcpScratchBufferSize); 
 logger.log(level, "TcpReconnectAttemptInterval" + ": " + ourTcpReconnectAttemptInterval); 
 logger.log(level, "ReconnectAttemptMaxBackOff" + ": " + ourReconnectAttemptMaxBackOff); 
 logger.log(level, "TcpConnectTimeoutMs" + ": " + ourTcpConnectTimeoutMs); 
 logger.log(level, "TcpWriteTimeoutMs" + ": " + ourTcpWriteTimeoutMs); 
 logger.log(level, "TcpHeartbeatIntervalMs" + ": " + ourTcpHeartbeatIntervalMs); 
 logger.log(level, "TcpHeartbeatTimeoutMs" + ": " + ourTcpHeartbeatTimeoutMs); 
 logger.log(level, "McastAddressLow" + ": " + ourMcastAddressLow); 
 logger.log(level, "ApplicationId" + ": " + ourApplicationId); 
 logger.log(level, "McastAddressHigh" + ": " + ourMcastAddressHigh); 
 logger.log(level, "JavaMcastSocketReceiveBufferSize" + ": " + ourJavaMcastSocketReceiveBufferSize); 
 logger.log(level, "CatsJniMcastSocketReceiveBufferSize" + ": " + ourCatsJniMcastSocketReceiveBufferSize); 
 logger.log(level, "McastSocketSendBufferSize" + ": " + ourMcastSocketSendBufferSize); 
 logger.log(level, "MaxAllowedMulticastDataSize" + ": " + ourMaxAllowedMulticastDataSize); 
 logger.log(level, "SwiftStatsCollectionEnabled" + ": " + ourSwiftStatsCollectionEnabled); 
 logger.log(level, "ReceiverMaxMiddlewareQueueSize" + ": " + ourReceiverMaxMiddlewareQueueSize); 
 logger.log(level, "MiddlewareQueueSizeWarnThresholdRatio" + ": " + ourMiddlewareQueueSizeWarnThresholdRatio); 
 logger.log(level, "ThreadBreakdownLogEnabled" + ": " + ourThreadBreakdownLogEnabled); 
 logger.log(level, "TransportStatsLoggingEnabled" + ": " + ourTransportStatsLoggingEnabled); 
 logger.log(level, "UsedMemoryImagesToCache" + ": " + ourUsedMemoryImagesToCache); 
 logger.log(level, "NetworkInterfacePrefix" + ": " + ourNetworkInterfacePrefix); 
 logger.log(level, "FlushTimeoutMs" + ": " + ourFlushTimeoutMs); 
 logger.log(level, "TcpNetworkLayerFlushTimeoutMs" + ": " + ourTcpNetworkLayerFlushTimeoutMs); 
 logger.log(level, "FlushDoneNotificationDelayMs" + ": " + ourFlushDoneNotificationDelayMs); 
 logger.log(level, "AllowTrafficPrioritization" + ": " + ourAllowTrafficPrioritization); 
 logger.log(level, "IgnoreSelf" + ": " + ourIgnoreSelf); 
 logger.log(level, "ChannelIDRegistryFile" + ": " + ourChannelIDRegistryFile); 
 logger.log(level, "TcpListenPortLow" + ": " + ourTcpListenPortLow); 
 logger.log(level, "TcpListenPortHigh" + ": " + ourTcpListenPortHigh); 
 logger.log(level, "MaxMessagesPerFlush" + ": " + ourMaxMessagesPerFlush); 
 logger.log(level, "MaxAllowedChannelBufferSize" + ": " + ourMaxAllowedChannelBufferSize); 
 logger.log(level, "ReuseReceiverChannel" + ": " + ourReuseReceiverChannel); 
 logger.log(level, "NumClientsThresholdForResolverMBean" + ": " + ourNumClientsThresholdForResolverMBean); 
 logger.log(level, "UseCatsJniMcastSockets" + ": " + ourUseCatsJniMcastSockets); 
 logger.log(level, "UseCatsJniMcastSocketsForSend" + ": " + ourUseCatsJniMcastSocketsForSend); 
 logger.log(level, "MulticastKeepAliveIntervalMs" + ": " + ourMulticastKeepAliveIntervalMs); 
 logger.log(level, "MulticastKeepAliveTimeoutMs" + ": " + ourMulticastKeepAliveTimeoutMs); 
 logger.log(level, "DurableDataPoolSize" + ": " + ourDurableDataPoolSize); 
 logger.log(level, "DurableSwiftStatsEnabled" + ": " + ourDurableSwiftStatsEnabled); 
 logger.log(level, "LossSimulationEnabled" + ": " + ourLossSimulationEnabled); 
 logger.log(level, "LossSimulationMsgWindowSize" + ": " + ourLossSimulationMsgWindowSize); 
 logger.log(level, "LossSizePerMsgWindow" + ": " + ourLossSizePerMsgWindow); 
 logger.log(level, "ExposeMBeansToSonar" + ": " + ourExposeMBeansToSonar); 
 logger.log(level, "DelayBeforeLimitingMiddlewareQueueSizeMs" + ": " + ourDelayBeforeLimitingMiddlewareQueueSizeMs); 
 logger.log(level, "RunResolverInDurableMode" + ": " + ourRunResolverInDurableMode); 
 logger.log(level, "BlockingEventQueueName" + ": " + ourBlockingEventQueueName); 
 logger.log(level, "MaxEventQueueSize" + ": " + ourMaxEventQueueSize); 
 logger.log(level, "QueueSizeWarningThresholdRatio" + ": " + ourQueueSizeWarningThresholdRatio); 
 logger.log(level, "MaxOrderedNamespaceBufferedBytes" + ": " + ourMaxOrderedNamespaceBufferedBytes); 
 logger.log(level, "MessageCacheMaxBytes" + ": " + ourMessageCacheMaxBytes); 
 logger.log(level, "MsgCacheUtilizationWarnThresholdRatio" + ": " + ourMsgCacheUtilizationWarnThresholdRatio); 
 logger.log(level, "InitPublisherMessageCacheBufferSize" + ": " + ourInitPublisherMessageCacheBufferSize); 
 logger.log(level, "MinPublisherMessageCacheBufferSize" + ": " + ourMinPublisherMessageCacheBufferSize); 
 logger.log(level, "DefaultHeartbeatRate" + ": " + ourDefaultHeartbeatRate); 
 logger.log(level, "DeletePublisherLogsInSeparateThread" + ": " + ourDeletePublisherLogsInSeparateThread); 
 logger.log(level, "PrecreatePublisherLogs" + ": " + ourPrecreatePublisherLogs); 
 logger.log(level, "SendInEventQueueThreadEnabled" + ": " + ourSendInEventQueueThreadEnabled); 
 logger.log(level, "ForceDomainTakeOver" + ": " + ourForceDomainTakeOver); 
 logger.log(level, "SwiftStatsPublishingPeriodMs" + ": " + ourSwiftStatsPublishingPeriodMs); 
 logger.log(level, "SessionKeyIncrementOffset" + ": " + ourSessionKeyIncrementOffset); 
 logger.log(level, "UseCatsJniBurningThread" + ": " + ourUseCatsJniBurningThread); 
 logger.log(level, "CatsJniBurningThreadYieldThreshold" + ": " + ourCatsJniBurningThreadYieldThreshold); 
 logger.log(level, "AllowEnterpriseNetworkConnections" + ": " + ourAllowEnterpriseNetworkConnections); 
 logger.log(level, "CloseFdsOnSubProcessExec" + ": " + ourCloseFdsOnSubProcessExec); 
 logger.log(level, "SkipTcpAcceptorVerification" + ": " + ourSkipTcpAcceptorVerification); 
 logger.log(level, "DisableSelfClientHeartbeat" + ": " + ourDisableSelfClientHeartbeat); 
 logger.log(level, "PeerAceHandshakeTimeoutMs" + ": " + ourPeerAceHandshakeTimeoutMs); 
 logger.log(level, "EnableKerberosAuthentication" + ": " + ourEnableKerberosAuthentication); 
 logger.log(level, "ServicePrincipalName" + ": " + ourServicePrincipalName); 
 logger.log(level, "ServicePrincipalNamePatternWhitelist" + ": " + ourServicePrincipalNamePatternWhitelist); 
 logger.log(level, "ServicePrincipalNameWhitelist" + ": " + ourServicePrincipalNameWhitelist); 
 logger.log(level, "EncryptedNamespaceList" + ": " + ourEncryptedNamespaceList); 
 logger.log(level, "MACEnabledNamespaceList" + ": " + ourMACEnabledNamespaceList); 
 logger.log(level, "VaultPathPrefix" + ": " + ourVaultPathPrefix); 
 logger.log(level, "SecretKeyLengthInBytes" + ": " + ourSecretKeyLengthInBytes); 
 logger.log(level, "VaultEnabledDomainsPattern" + ": " + ourVaultEnabledDomainsPattern); 
 logger.log(level, "VaultClusterName" + ": " + ourVaultClusterName); 
 logger.log(level, "TimeoutLogReductionThresholdMs" + ": " + ourTimeoutLogReductionThresholdMs); 
 logger.log(level, "ReducedTimeoutLogFrequencyMs" + ": " + ourReducedTimeoutLogFrequencyMs); 

//# 536 "./src/java/johnwick771981/common/util/propertiesclass.h"
    }
//# 625 "src/java/johnwick771981/smart/swift/SwiftProperties.prejava" 2



    /**
     * The SWIFT version being used.
     */
    public static final byte SWIFT_VERSION = 4;

    /**
     * The address of the network interface used for sending and
     * receiving SWIFT's unicast and multicast traffic.
     */
    private static final InetAddress ourNetworkInterfaceAddress;

    /**
     * The list of our configured CentralResolver addresses.
     */
    private static final List<InetSocketAddress> ourCentralResolverAddresses;

    /**
     * Flag indicating if the localhost has tick interface. This will
     * generally be true except for Windows machines, in which case SWIFT
     * uses enterprise interface for all communication.
     */
    private static final boolean ourIsTickInterfacePresent;

    /**
     * The kerberos service principal names that this application is
     * allowed to connect to.
     */
    private static final String[] ourAllowedServicePrincipalNames;

    /**
     * The patterns for kerberos service principal names that this
     * application is allowed to connect to.
     */
    private static final Pattern[] ourAllowedServicePrincipalNamePatterns;

    static {
        // Make sure that the MWC receiver queue limit is greater than
        // the sender limit.  If not, we have a configuration error.
        long rcvLimit = ourReceiverMaxMiddlewareQueueSize;
        long sendLimit = MiddlewareProperties.getMaxUpdateQueueSize();
        if (sendLimit > 0 && rcvLimit > 0 && sendLimit >= rcvLimit) {
            throw new RuntimeException(
                "Receiver MWC queue limit " + rcvLimit +
                " must be greater than sender limit " + sendLimit +
                "; current configuration can starve the receiver."
            );
        }

        final InetAddress addr = ProcessInfo.getLocalHost();
        if (addr == null) {
            throw new RuntimeException("Failed to get the local host address "
                                       + "by ProcessInfo.getLocalHost().");
        }

        final String hostname = addr.getCanonicalHostName();

        //
        // Set network interface address to be used for sending and receiving
        // SWIFT traffic. By default, we set it to the tick network interface.
        //
        ourNetworkInterfaceAddress = getHostAddress(hostname);

        LOG.config("Network interface: "
                   + ourNetworkInterfaceAddress.getHostAddress());

        ArrayList<InetSocketAddress> addresses =
            new ArrayList<InetSocketAddress>();

        if (getCentralResolverHostNames() != null) {

            for (String host : getCentralResolverHostNames()) {
                addresses.add(
                    new InetSocketAddress(getHostAddress(host),
                                          getCentralResolverPort()));
            }
        }
        ourCentralResolverAddresses = Collections.unmodifiableList(addresses);

        // Check if our network interface starts with the tick interface prefix.
        ourIsTickInterfacePresent =
            ourNetworkInterfaceAddress.getCanonicalHostName()
                .startsWith(getNetworkInterfacePrefix());

        // Get allowed kerberos service principal names array.
        final List<String> whitelistedPrincipals =
            getServicePrincipalNameWhitelist();

        if (whitelistedPrincipals == null || whitelistedPrincipals.isEmpty()) {
            ourAllowedServicePrincipalNames = new String[0];
        }
        else {
            ourAllowedServicePrincipalNames =
                whitelistedPrincipals.toArray(new String[0]);
        }

        // Get allowed kerberos service principal name patterns array.
        final List<String> whitelistedPatternsList =
            getServicePrincipalNamePatternWhitelist();
        String[] whitelistedPatterns;

        if (whitelistedPatternsList == null || whitelistedPatternsList.isEmpty()) {
            whitelistedPatterns = new String[0];
        }
        else {
            whitelistedPatterns = whitelistedPatternsList.toArray(new String[0]);
        }

        ourAllowedServicePrincipalNamePatterns =
            new Pattern [whitelistedPatterns.length];

        for (int i = 0; i < whitelistedPatterns.length; i++) {
            ourAllowedServicePrincipalNamePatterns[i] =
                Pattern.compile(whitelistedPatterns[i]);
        }
    }

    /**
     * Returns the IP address, given the host name. Note that if the network
     * interface prefix is set to "data." (e.g., data.desb0123.nyc.johnwick771981.com
     * and data.prod03.car.johnwick771981.com), it resolves to tick network interface.
     * Otherwise (if the host name is canonical and network interface prefix is
     * an empty string), it resolves to the enterprise network interface.
     */
    public static InetAddress getHostAddress(String hostname)
    {
        if (hostname == null) {
            return null;
        }

        final String networkPrefix = getNetworkInterfacePrefix();
        InetAddress addr = null;

        //
        // Check if the user has already specified the network
        // interface prefix as part of the hostname.
        //
        if (! hostname.startsWith(networkPrefix)) {

            // Use the tick network interface if available.
            addr = ProcessInfo.getHostAddress(networkPrefix + hostname);

            if (addr != null) {
                return addr;
            }

            // Two legitimate cases to fall here are the Head running on a PC
            // and a test application running on the DESH cluster. We log a
            // warning here and use canonical host name.
            LOG.warning(
                "Failed to resolve the name \"" + networkPrefix + hostname
                + "\" possibly because the host doesn't have tick interface. "
                + "\"" + hostname + "\" will be used instead."
            );
        }

        addr = ProcessInfo.getHostAddress(hostname);

        if (addr == null) {
            throw new RuntimeException(
                "Failed to resolve the name \"" + hostname + "\". " +
                "Aborting because no interface is available."
            );
        }

        return addr;
    }

    /**
     * Returns the interface address to be used for sending
     * and receiving SWIFT traffic.
     */
    public static InetAddress getNetworkInterfaceAddress()
    {
        return ourNetworkInterfaceAddress;
    }

    /**
     * Returns the list of addresses of our configured CentralResolvers.
     */
    public static List<InetSocketAddress> getCentralResolverAddresses()
    {
        return ourCentralResolverAddresses;
    }

    /**
     * Returns true if the localhost has tick interface installed and this
     * application can use it for SWIFT communication. False, otherwise.
     */
    public static boolean isTickInterfacePresentLocally()
    {
        return ourIsTickInterfacePresent;
    }

    /**
     * Returns the kerberos service principal names that this application
     * is allowed to connect to.
     *
     * @return An array of kerberos service principal names.
     */
    public static String[] getAllowedServicePrincipalNames()
    {
        return Arrays.copyOf(ourAllowedServicePrincipalNames,
                             ourAllowedServicePrincipalNames.length);
    }

    /**
     * Returns the patterns for service principal names that this
     * application is allowed to connect to.
     *
     * @return An array of kerberos service principal name patterns.
     */
    public static Pattern[] getAllowedServicePrincipalNamePatterns()
    {
        return Arrays.copyOf(ourAllowedServicePrincipalNamePatterns,
                             ourAllowedServicePrincipalNamePatterns.length);
    }
}
