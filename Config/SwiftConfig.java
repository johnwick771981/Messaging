//# 1 "src/java/johnwick771981/smart/swift/SwiftConfig.prejava"
//# 1 "<built-in>"
//# 1 "<command-line>"
//# 1 "/usr/include/stdc-predef.h" 1 3 4

//# 1 "/usr/include/stdc-predef.h" 3 4
/*The GNU C Library is free software; you can redistribute it and/or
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
//# 1 "src/java/johnwick771981/smart/swift/SwiftConfig.prejava"

//# 1 "src/java/johnwick771981/smart/swift/SwiftConfig.prejava"

package johnwick771981.smart.swift;

import johnwick771981.common.util.PrioritizingWorker.Priority;

import johnwick771981.smart.swift.heartbeats.HeartbeatMonitorType;
import johnwick771981.smart.util.AbstractNamespaceConfig;
import johnwick771981.smart.util.TrafficType;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;

import java.util.Collections;

/*
 * We need to include the imports required by the template.
 */
//# 1 "./src/java/johnwick771981/smart/util/namespaceconfigimport.h" 1
/*
 * namespaceconfigimport.java
 *
 */

/*
 * This file contains the import statements for all classes used in the
 * namespaceconfig.h macro-generated class template.  If a new class
 * is used in namespaceconfig.h, the corresponding import statement should
 * be added to this file so that all NamespaceConfig instance classes
 * include the proper imports.
 */
import johnwick771981.common.util.LogFactory;
import johnwick771981.common.util.PropertiesHandler;
import johnwick771981.common.util.ThreadLocalStringBuilder;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;
import java.util.logging.Level;
//# 28 "src/java/johnwick771981/smart/swift/SwiftConfig.prejava" 2

/*
 * The configuration fields for SwiftTransport.
 *
 * BEWARE: You cannot use commas or parentheses in the description,
 *         since doing so will confuse the macro.
 */
//# 281 "src/java/johnwick771981/smart/swift/SwiftConfig.prejava"
/*
 * Properties for this configuration have prefix "johnwick771981.smart.swift.".
 * We also need to define the special gettors for non-standard types, if any.
 */
//# 293 "src/java/johnwick771981/smart/swift/SwiftConfig.prejava"
/**
 * This class represents relevant configuration information about
 * a particular swift namespace.  It is a global for the program,
 * and generally thread-safe.  SwiftConfig instances pop into existence
 * the first time they are used and stick around throughout the life
 * of the program.  They may be initialized from properties, but clients
 * are free to use the settor methods to programmatically modify the
 * configuration.  Note that modifications to the configuration after the
 * namespace has been published or subscribed to may not necessarily take
 * effect -- in general, you should only modify the configuration prior to
 * publishing or subscribing to the namespace.
 *
 * <p>Like other {@link johnwick771981.smart.util.AbstractNamespaceConfig} subclasses,
 * SwiftConfig supports setting parameters for a particular namespace
 * using a hierarchy of properties.  However, because SWIFT namespaces have
 * special forms, the pattern matching rules are slightly different.  See
 * {@link #loadProperties()}.
 *
 * <p>A note on thread safety: this class is thread-safe in that each
 * configuration object can be accessed simultaneously from multiple
 * threads without fear of ConcurrentModificationExceptions.  However,
 * the configuration objects themselves are not synchronized.  The
 * reason for this is that configurations generally shouldn't be
 * modified after publish/subscribe is called, so this synchronization
 * isn't really necessary.
 */
public class SwiftConfig extends AbstractNamespaceConfig
{
    /* ********************** Global Configuration ******************** */

    /**
     * The local host name in canonical format.
     */
    private static String ourHostName;

    /**
     * A flag indicating whether we are on a Windows host.
     */
    private static final boolean ourIsWindows=
        System.getProperty("os.name").toUpperCase().contains("WINDOWS");

    static {
        try {
            ourHostName = InetAddress.getLocalHost().getCanonicalHostName();
        }
        catch (UnknownHostException uex) {
            throw new RuntimeException(uex);
        }
    }

    /* ********************** Template ******************** */

//  Set up the definition for the template, and then include it.



//# 1 "./src/java/johnwick771981/smart/util/namespaceconfig.h" 1

/*
 * The namespaceconfig.h file is a template for generating
 * per-namespace configuration objects for individual Transport
 * implementations.  Transport configurations only need to define
 * their individual fields using CONFIG_* macros and this template
 * will construct the corresponding class with the appropriate fields.
 *
 * The configuration macros are defined via:
 *
 *   NSCONFIG_FIELD_SIMPLE(field, type, default, description)
 *   NSCONFIG_FIELD_BOOLEAN(field, default, description)
 *
 * BEWARE: You cannot use commas or parentheses in the description,
 *         since doing so will confuse the macro.
 *
 * The user needs to define the following macros before including
 * this template:
 *
 *   NSCONFIG_FIELDS          - the list of NSCONFIG_* field
 *   NSCONFIG_CLASS           - the name of the class we're generating
 *   NSCONFIG_PROPERTY_PREFIX - the prefix for properties for this class
 *
 * Note that for non-standard field types, you may also need to define
 * a property gettor macro 'NSCONFIG_GET_PROPERTY_type'.
 */

/*
 * These are some useful macros that are stolen from gmacros.h.
 * Note that we're using the simple expansion for these which works
 * for an ANSI compliant C++ preprocessor (which is what we use).
 * If we changed our preprocessor, we may have to redefine these.
 */






/*
 * These macros generate the member fields.
 */
//# 60 "./src/java/johnwick771981/smart/util/namespaceconfig.h"
/*
 * These macros generate the "wildcard overlay" maps, which are
 * explained below.
 */
//# 73 "./src/java/johnwick771981/smart/util/namespaceconfig.h"
/*
 * These macros generate the gettor and settor methods for each field.
 */
//# 108 "./src/java/johnwick771981/smart/util/namespaceconfig.h"
/*
 * These macros generate the pretty log message for each field.
 * They expect that 'logger' and 'level' are available in the scope.
 */
//# 135 "./src/java/johnwick771981/smart/util/namespaceconfig.h"
/*
 * For reading from properties, we're going to generate a sequence
 * of code that looks like:
 *
 * for (String suffix : namespacePropertySuffixes) {
 *     String prop = NSCONFIG_PROPERTY_PREFIX + field + suffix;
 *     if (ourWildcardField.containsKey(suffix)) {
 *         field = ourWildcardField.get(suffix).getField();
 *         break;
 *     }
 *     else if (PropertiesHandler.hasProperty(prop)) {
 *         try {
 *             field = getXXXProperty(prop);
 *         }
 *         catch (Exception e) {
 *             throw RuntimeException(e);
 *         }
 *         break;
 *     }
 * }
 *
 * The getXXXProperty() call is typed based on the field type itself.
 * We use the NSCONFIG_GET_PROPERTY_type macro, which is predefined
 * for all primitive types (plus standard types like String).  However,
 * the user is expected to define NSCONFIG_GET_PROPERTY_type for any
 * non-standard types used as configuration fields.  For example, if
 * a field is an enumeration called AnEnumType, then the user is
 * expected to define a macro something like the following:
 *
 * #define NSCONFIG_GET_PROPERTY_AnEnumType(prop)  *     AnEnumType.valueOf(getProperty(prop))
)
 *
 */
//# 230 "./src/java/johnwick771981/smart/util/namespaceconfig.h"
/*
 * ======================== The Class Template ===========================
 */


    /* ********************** Constants ******************** */

    /**
     * The logger.
     */
    private static final Logger LOG = LogFactory.getLogger(
        SwiftConfig.class.getName()
    );

    /* ********************** Class Members ******************** */

    /**
     * A map of configuration info by namespace.
     */
    private static final ConcurrentHashMap<String, SwiftConfig> ourConfigs =
        new ConcurrentHashMap<>();

    /**
    * A ThreadLocalStringBuilder we use to construct property prefixes for
    * different fields. We use one StringBuilder instance for constructing
    * properties across different methods in order to avoid creating garbage.
    */
    private static final ThreadLocalStringBuilder ourStringBuilder =
        new ThreadLocalStringBuilder(64);

     /*
     * For each field, we also generate the "wildcard overlay" map,
     * which is used to programmatically set values for "wildcard"
     * namespaces.  When a Config field for a "wildcard" namespace
     * (which is any namespace containing a wildcard) is set
     * programmatically (i.e. via a settor method), the config object
     * is added to the field's "overlay" map.
     *
     * <p>The loadProperties() method looks in this map for an entry
     * before checking the properties file itself.  This allows us to
     * make changes to wildcard namespace settings and have them
     * propagate to matching namespace.  Note that loadProperties() is
     * only used when the NamespaceConfig is initialized, so entries
     * in this map only affect namespaces that have not loaded their
     * config yet.
     *
     * <p>This whole thing is kinda ugly and hacky, but the goal is to
     * allow individual wildcard settings -- that is, each field is
     * independent.
     */


private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardTransport = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardMulticastAddress = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardMulticastPort = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardTrafficType = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardTrafficPriority = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardDefaultTrafficPriority = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardDelayBeforeSendMs = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardDurable = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardOrdered = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardPublisherLogDir = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardPublisherLogFilePrefix = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardPublisherLogCacheNumMessages = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardRetransmitMessages = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardPersistMessages = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardMakeCleanSessionChanges = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardSelfAckPeriodMs = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardSelfAckWindowNumMsgs = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardMaxRegistrationAttempts = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardRegistrationTimeoutMs = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardForceNewSession = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardSendHeartbeats = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardHeartRateMs = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardAllowSessionChange = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardRequireSequenceNum = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardNumRetransmissionAttempts = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardRetransmissionCapacity = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardRetransmissionTimeoutMs = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardRetransmissionMaxBackOff = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardHeartbeatMonitorType = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardHeartbeatTimeoutMult = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardHeartbeatAdditionalTimeoutMs = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardHeartbeatValidTime = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardSubscribeFromMessageNum = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardReportRecoveredGaps = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardRequireRegistration = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardSnapshotLocation = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardUnicastRetransmission = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardFirstRetransmissionAttemptSuppressPeriodMs = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardMaxGapSizeToAllowRecovery = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardCipherAlgorithm = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardMacAlgorithm = new ConcurrentHashMap<>(); 
 private static final ConcurrentHashMap<String, SwiftConfig> ourWildcardEnableOpenSSLCrypto = new ConcurrentHashMap<>(); 





    /* ********************** Class Methods ******************** */

    /**
     * Get the config object associated with the given namespace.
     *
     * <p>Config objects pop into existence when needed and persist
     * throughout the life of the program.
     */
    public static SwiftConfig getConfig(String namespace)
    {
        SwiftConfig config = ourConfigs.get(namespace);

        if (config == null) {
            config = new SwiftConfig(namespace);
            SwiftConfig quicker = ourConfigs.putIfAbsent(namespace, config);
            if (quicker != null) {
                config = quicker;
            }
        }

        return config;
    }

    /* ********************** Constructors ******************** */

    /**
     * CTOR.
     *
     * Clients should use {@link #getConfig(String)} instead.
     */
    private SwiftConfig(String namespace)
    {
        super(namespace);
        setDefaults();
        setFromProperties();
    }

    /* ********************** Members ******************** */

    /*
     * Generate the various members via MAKE_MEMBER.
     */


/** The Swift Transport type to use for this namespace. If null - then the default transport for the context will be used. */ 
 private String myTransport = null; 
 /** The multicast address for the namespace - in AAA.BBB.CCC.DDD form. If null - the context will select an address from its available range using round-robin assignment. */ 
 private String myMulticastAddress = null; 
 /** The port used to receive the multicast traffic for this namespace. */ 
 private int myMulticastPort = 9020; 
 /** The priority level at which to send messages. Note that receivers may not necessarily use prioritization. */ 
 private TrafficType myTrafficType = TrafficType.DEFAULT; 
 /** The mapping of TrafficType to Worker priority for messages received on this namespace. This field is only respected when traffic prioritization is enabled for this application. */ 
 private String myTrafficPriority = null; 
 /** The default priority with which to enqueue messages received on this namespace. This field is only respected when traffic prioritization is enabled for this application. */ 
 private Priority myDefaultTrafficPriority = Priority.DEFAULT; 
 /** Specifies the number of milliseconds to wait before sending messages for a namespace after receiving the ChannelId from the resolver. This delay provides sufficient time for the receivers to start the channels and make required TCP connection or join the source multicast address. This helps in reducing head loss. */ 
 private long myDelayBeforeSendMs = 1000; 
 /** True if this namespace should be durable. */ 
 private boolean myIsDurable = false; 
 /** True if this namespace should support the message order. An ordered namespace should use OrderedSwiftClient to get the message ordering features. */ 
 private boolean myIsOrdered = false; 
 /** The directory for publisher log files. Note that this is valid only for durable namespaces. */ 
 private String myPublisherLogDir = "./"; 
 /** The prefix for publisher log files. Note that this is valid only for durable namespaces. */ 
 private String myPublisherLogFilePrefix = ""; 
 /** The number of *acknowledged* messages to cache for potential retransmission before purging them from memory. We always keep unacknowledged messages in memory -- this parameter specifies how many additional messages to cache in the window. We usually need to cache at least one message in the window - most recovery protocols rely on the ability to request retransmission of the most recent message. Note that the in-memory cache of unacknowledged messages will grow unbounded; to control memory growth - acknowledge transmissions more frequently. Note that this is valid only for durable namespaces. */ 
 private int myPublisherLogCacheNumMessages = 1; 
 /** True if this namespace should support retransmission of messages upon request - for Durable publishers. */ 
 private boolean myIsRetransmitMessages = true; 
 /** True if this namespace should save messages to persistent storage so that we can recover them for possible retransmission after a crash or unpublication. Note that namespaces for which this setting is false will always force a new session when registering with the Resolver. Only used by Durable publishers. */ 
 private boolean myIsPersistMessages = false; 
 /** True if this namespace should cleanly transition from one session to the next without clients treating the new session as an unrecoverable gap in the message sequence. This feature is only appropriate if subscribers can safely tolerate loss of messages prior to the session change. It is generally used with non-persistent durable namespaces since these namespaces transition to a new session with every publication or restart. Only used by Durable publishers. */ 
 private boolean myIsMakeCleanSessionChanges = false; 
 /** The number of milliseconds to wait between periodic self-acknowledgment of transmissions. Self-acknowledgment should normally only be used for non-stateful namespaces since it may cause unrecoverable message loss. Self-acknowledgment can be disabled by setting this parameters to zero - which is the default. Be careful when using self-acknowledgment! */ 
 private long mySelfAckPeriodMs = 0L; 
 /** The number of messages to retain unacknowledged when using self-acknowledgment of transmissions. For example - if this value is 10 - then all messages except the last 10 will be acknowledged by the self-acknowledge callback. Note that this is valid only for durable namespaces. */ 
 private int mySelfAckWindowNumMsgs = 1000; 
 /** Maximum number of attempts to register a namespace before we consider our registration to have failed. Note that this is valid only for durable namespaces. */ 
 private int myMaxRegistrationAttempts = 5; 
 /** Number of milliseconds to wait for a response from the Resolver before retrying our request. Note that this is valid only for durable namespaces. */ 
 private long myRegistrationTimeoutMs = (30 * 1000L); 
 /** True if we should force a new session onto this namespace. Note that this is valid only for durable namespaces. */ 
 private boolean myIsForceNewSession = false; 
 /** True if this namespace should publish in-channel heartbeats. */ 
 private boolean myIsSendHeartbeats = false; 
 /** The heart rate in milliseconds between in-channel heartbeats. Note that this is valid only for durable namsepaces. */ 
 private long myHeartRateMs = (10 * 1000L); 
 /** True if we should allow this namespace to change sessions when we receive a message with a higher session. Note that this is valid only for durable namespaces. */ 
 private boolean myIsAllowSessionChange = true; 
 /** True if we should require sequence number for messages received on this namespace. If not - we only require a session key. Note that this is valid only for durable namespaces. */ 
 private boolean myIsRequireSequenceNum = true; 
 /** The number of retransmission requests to send before giving up and considering a gap in the message sequence unrecoverable. If this number is non-positive - no retransmission attempts are ever made. Note that this is valid only for durable namespaces. */ 
 private int myNumRetransmissionAttempts = 6; 
 /** This property is only relevant for durable publisher. Total number of retransmitted messages publisher can send for single retransmission request. It can be disabled by setting the number to non-positive. Note that this is valid only for durable namespaces. */ 
 private int myRetransmissionCapacity = 0; 
 /** The number of milliseconds to wait for a response to a retransmission request before considering the request to have failed - and then possibly resending. Note that this is valid only for durable namespaces. */ 
 private long myRetransmissionTimeoutMs = 5000L; 
 /** When requesting retransmission - we linearly scale the timeout period by the number of attempts made so far in order to prevent a storm of requests when a publisher is down. This value represents the maximum multiple of the timeout period that the scaled back value may reach. If this value is zero - then no scaling is performed at all. Note that this is valid only for durable namespaces. */ 
 private int myRetransmissionMaxBackOff = 6; 
 /** The type of heartbeat monitoring to use when subscribing to this namespace. Note that this is valid only for durable namespaces. */ 
 private HeartbeatMonitorType myHeartbeatMonitorType = HeartbeatMonitorType.NONE; 
 /** The multiplier for heart-rate used to compute the timeout period for the namespace heartbeats. Note that this is valid only for durable namespaces. */ 
 private int myHeartbeatTimeoutMult = 2; 
 /** The additive number of milliseconds used to compute the timeout period for the namespace heartbeats. Note that this is valid only for durable namespaces. */ 
 private long myHeartbeatAdditionalTimeoutMs = 1000L; 
 /** The number of milliseconds a heartbeat can be delayed before we consider it to be invalid based on the creation time. Heartbeats are never considered invalid if this value is zero. Note that this is valid only for durable namespaces. */ 
 private long myHeartbeatValidTime = 0L; 
 /** The message number to start subscribing from [the first message we expect to receive on this namespace]. If this value is MessageNum.NULL - we start with the first message number that is received on the namespace. Note that this is valid only for durable namespaces. */ 
 private int mySubscribeFromMessageNum = MessageNum.NULL; 
 /** True if we should deliver GAP_DETECTED and GAP_RECOVERED NamespaceStatusEvents when a gap in the message stream is detected and recovered. Most applications do not care about successfully-recovered GAPs - so this value is false by default. Note that GAP_UNRECOVERABLE messages are not affected by this parameter and will always be delivered when an unrecoverable gap in the message sequence - or a session change - is encountered. Note that this is valid only for durable namespaces. */ 
 private boolean myIsReportRecoveredGaps = false; 
 /** True if we are required to register this namespace with the Resolver. By default - we are always required to register each durable namespace. This setting can be used to skip registration for testing purposes. */ 
 private boolean myIsRequireRegistration = true; 
 /** Snapshot location for this namespace. This property is used only by publishers. Note that this is valid only for durable namespaces. */ 
 private String mySnapshotLocation = null; 
 /** True if we request retransmission using unicast as COMMAND_WITH_REPLY. False if we do it using WRITE. Note that this is valid only for durable namespaces. */ 
 private boolean myIsUnicastRetransmission = true; 
 /** The interval for which we suppress the the first retransmission request when a gap is detected in message sequence. By default - we send the retransmission request immediately. If this parameter is configured to be non-zero - we send the retransmission request after this delay if the gap is not yet filled. This behavior reduces unnecessary retransmission requests in cases when lower transport layer delivers messages out of order - which is observed sometimes over SWIFT. Note that this is valid only for durable namespaces. */ 
 private long myFirstRetransmissionAttemptSuppressPeriodMs = 0L; 
 /** The maximum number of gaps that are allowed to be recovered via retransmissions. If we see a gap larger than this threshold - we immediately report it unrecoverable without sending retransmission requests. This helps not to overwhelm the publisher with retransmission requests in case of huge loss especially when there are network problems. Note that this is valid only for durable namespaces. */ 
 private long myMaxGapSizeToAllowRecovery = 0L; 
 /** The cipher algorithm used for encrypting the data */ 
 private String myCipherAlgorithm = "AES/GCM/NoPadding"; 
 /** The MAC algorithm used for generating message authentication code */ 
 private String myMacAlgorithm = "HmacSHA256"; 
 /** Flag to enable OpenSSL implementation of encryption or decryption or MAC algorithms. */ 
 private boolean myIsEnableOpenSSLCrypto = true; 





    /* ********************** Gettors/Settors ******************** */

    /*
     * Generate the various gettor and settor methods via MAKE_GETSET.
     */


/** The Swift Transport type to use for this namespace. If null - then the default transport for the context will be used. */ 
 public String getTransport() { return myTransport; } 
 
 /** The Swift Transport type to use for this namespace. If null - then the default transport for the context will be used. */ 
 public void setTransport(String v) { myTransport = v; if (isWildcard()) { ourWildcardTransport.put( "@" + getNamespace(), this ); } } 
 /** The multicast address for the namespace - in AAA.BBB.CCC.DDD form. If null - the context will select an address from its available range using round-robin assignment. */ 
 public String getMulticastAddress() { return myMulticastAddress; } 
 
 /** The multicast address for the namespace - in AAA.BBB.CCC.DDD form. If null - the context will select an address from its available range using round-robin assignment. */ 
 public void setMulticastAddress(String v) { myMulticastAddress = v; if (isWildcard()) { ourWildcardMulticastAddress.put( "@" + getNamespace(), this ); } } 
 /** The port used to receive the multicast traffic for this namespace. */ 
 public int getMulticastPort() { return myMulticastPort; } 
 
 /** The port used to receive the multicast traffic for this namespace. */ 
 public void setMulticastPort(int v) { myMulticastPort = v; if (isWildcard()) { ourWildcardMulticastPort.put( "@" + getNamespace(), this ); } } 
 /** The priority level at which to send messages. Note that receivers may not necessarily use prioritization. */ 
 public TrafficType getTrafficType() { return myTrafficType; } 
 
 /** The priority level at which to send messages. Note that receivers may not necessarily use prioritization. */ 
 public void setTrafficType(TrafficType v) { myTrafficType = v; if (isWildcard()) { ourWildcardTrafficType.put( "@" + getNamespace(), this ); } } 
 /** The mapping of TrafficType to Worker priority for messages received on this namespace. This field is only respected when traffic prioritization is enabled for this application. */ 
 public String getTrafficPriority() { return myTrafficPriority; } 
 
 /** The mapping of TrafficType to Worker priority for messages received on this namespace. This field is only respected when traffic prioritization is enabled for this application. */ 
 public void setTrafficPriority(String v) { myTrafficPriority = v; if (isWildcard()) { ourWildcardTrafficPriority.put( "@" + getNamespace(), this ); } } 
 /** The default priority with which to enqueue messages received on this namespace. This field is only respected when traffic prioritization is enabled for this application. */ 
 public Priority getDefaultTrafficPriority() { return myDefaultTrafficPriority; } 
 
 /** The default priority with which to enqueue messages received on this namespace. This field is only respected when traffic prioritization is enabled for this application. */ 
 public void setDefaultTrafficPriority(Priority v) { myDefaultTrafficPriority = v; if (isWildcard()) { ourWildcardDefaultTrafficPriority.put( "@" + getNamespace(), this ); } } 
 /** Specifies the number of milliseconds to wait before sending messages for a namespace after receiving the ChannelId from the resolver. This delay provides sufficient time for the receivers to start the channels and make required TCP connection or join the source multicast address. This helps in reducing head loss. */ 
 public long getDelayBeforeSendMs() { return myDelayBeforeSendMs; } 
 
 /** Specifies the number of milliseconds to wait before sending messages for a namespace after receiving the ChannelId from the resolver. This delay provides sufficient time for the receivers to start the channels and make required TCP connection or join the source multicast address. This helps in reducing head loss. */ 
 public void setDelayBeforeSendMs(long v) { myDelayBeforeSendMs = v; if (isWildcard()) { ourWildcardDelayBeforeSendMs.put( "@" + getNamespace(), this ); } } 
 /** True if this namespace should be durable. */ 
 public boolean isDurable() { return myIsDurable; } 
 
 /** True if this namespace should be durable. */ 
 public void setDurable(boolean v) { myIsDurable = v; if (isWildcard()) { ourWildcardDurable.put( "@" + getNamespace(), this ); } } 
 /** True if this namespace should support the message order. An ordered namespace should use OrderedSwiftClient to get the message ordering features. */ 
 public boolean isOrdered() { return myIsOrdered; } 
 
 /** True if this namespace should support the message order. An ordered namespace should use OrderedSwiftClient to get the message ordering features. */ 
 public void setOrdered(boolean v) { myIsOrdered = v; if (isWildcard()) { ourWildcardOrdered.put( "@" + getNamespace(), this ); } } 
 /** The directory for publisher log files. Note that this is valid only for durable namespaces. */ 
 public String getPublisherLogDir() { return myPublisherLogDir; } 
 
 /** The directory for publisher log files. Note that this is valid only for durable namespaces. */ 
 public void setPublisherLogDir(String v) { myPublisherLogDir = v; if (isWildcard()) { ourWildcardPublisherLogDir.put( "@" + getNamespace(), this ); } } 
 /** The prefix for publisher log files. Note that this is valid only for durable namespaces. */ 
 public String getPublisherLogFilePrefix() { return myPublisherLogFilePrefix; } 
 
 /** The prefix for publisher log files. Note that this is valid only for durable namespaces. */ 
 public void setPublisherLogFilePrefix(String v) { myPublisherLogFilePrefix = v; if (isWildcard()) { ourWildcardPublisherLogFilePrefix.put( "@" + getNamespace(), this ); } } 
 /** The number of *acknowledged* messages to cache for potential retransmission before purging them from memory. We always keep unacknowledged messages in memory -- this parameter specifies how many additional messages to cache in the window. We usually need to cache at least one message in the window - most recovery protocols rely on the ability to request retransmission of the most recent message. Note that the in-memory cache of unacknowledged messages will grow unbounded; to control memory growth - acknowledge transmissions more frequently. Note that this is valid only for durable namespaces. */ 
 public int getPublisherLogCacheNumMessages() { return myPublisherLogCacheNumMessages; } 
 
 /** The number of *acknowledged* messages to cache for potential retransmission before purging them from memory. We always keep unacknowledged messages in memory -- this parameter specifies how many additional messages to cache in the window. We usually need to cache at least one message in the window - most recovery protocols rely on the ability to request retransmission of the most recent message. Note that the in-memory cache of unacknowledged messages will grow unbounded; to control memory growth - acknowledge transmissions more frequently. Note that this is valid only for durable namespaces. */ 
 public void setPublisherLogCacheNumMessages(int v) { myPublisherLogCacheNumMessages = v; if (isWildcard()) { ourWildcardPublisherLogCacheNumMessages.put( "@" + getNamespace(), this ); } } 
 /** True if this namespace should support retransmission of messages upon request - for Durable publishers. */ 
 public boolean isRetransmitMessages() { return myIsRetransmitMessages; } 
 
 /** True if this namespace should support retransmission of messages upon request - for Durable publishers. */ 
 public void setRetransmitMessages(boolean v) { myIsRetransmitMessages = v; if (isWildcard()) { ourWildcardRetransmitMessages.put( "@" + getNamespace(), this ); } } 
 /** True if this namespace should save messages to persistent storage so that we can recover them for possible retransmission after a crash or unpublication. Note that namespaces for which this setting is false will always force a new session when registering with the Resolver. Only used by Durable publishers. */ 
 public boolean isPersistMessages() { return myIsPersistMessages; } 
 
 /** True if this namespace should save messages to persistent storage so that we can recover them for possible retransmission after a crash or unpublication. Note that namespaces for which this setting is false will always force a new session when registering with the Resolver. Only used by Durable publishers. */ 
 public void setPersistMessages(boolean v) { myIsPersistMessages = v; if (isWildcard()) { ourWildcardPersistMessages.put( "@" + getNamespace(), this ); } } 
 /** True if this namespace should cleanly transition from one session to the next without clients treating the new session as an unrecoverable gap in the message sequence. This feature is only appropriate if subscribers can safely tolerate loss of messages prior to the session change. It is generally used with non-persistent durable namespaces since these namespaces transition to a new session with every publication or restart. Only used by Durable publishers. */ 
 public boolean isMakeCleanSessionChanges() { return myIsMakeCleanSessionChanges; } 
 
 /** True if this namespace should cleanly transition from one session to the next without clients treating the new session as an unrecoverable gap in the message sequence. This feature is only appropriate if subscribers can safely tolerate loss of messages prior to the session change. It is generally used with non-persistent durable namespaces since these namespaces transition to a new session with every publication or restart. Only used by Durable publishers. */ 
 public void setMakeCleanSessionChanges(boolean v) { myIsMakeCleanSessionChanges = v; if (isWildcard()) { ourWildcardMakeCleanSessionChanges.put( "@" + getNamespace(), this ); } } 
 /** The number of milliseconds to wait between periodic self-acknowledgment of transmissions. Self-acknowledgment should normally only be used for non-stateful namespaces since it may cause unrecoverable message loss. Self-acknowledgment can be disabled by setting this parameters to zero - which is the default. Be careful when using self-acknowledgment! */ 
 public long getSelfAckPeriodMs() { return mySelfAckPeriodMs; } 
 
 /** The number of milliseconds to wait between periodic self-acknowledgment of transmissions. Self-acknowledgment should normally only be used for non-stateful namespaces since it may cause unrecoverable message loss. Self-acknowledgment can be disabled by setting this parameters to zero - which is the default. Be careful when using self-acknowledgment! */ 
 public void setSelfAckPeriodMs(long v) { mySelfAckPeriodMs = v; if (isWildcard()) { ourWildcardSelfAckPeriodMs.put( "@" + getNamespace(), this ); } } 
 /** The number of messages to retain unacknowledged when using self-acknowledgment of transmissions. For example - if this value is 10 - then all messages except the last 10 will be acknowledged by the self-acknowledge callback. Note that this is valid only for durable namespaces. */ 
 public int getSelfAckWindowNumMsgs() { return mySelfAckWindowNumMsgs; } 
 
 /** The number of messages to retain unacknowledged when using self-acknowledgment of transmissions. For example - if this value is 10 - then all messages except the last 10 will be acknowledged by the self-acknowledge callback. Note that this is valid only for durable namespaces. */ 
 public void setSelfAckWindowNumMsgs(int v) { mySelfAckWindowNumMsgs = v; if (isWildcard()) { ourWildcardSelfAckWindowNumMsgs.put( "@" + getNamespace(), this ); } } 
 /** Maximum number of attempts to register a namespace before we consider our registration to have failed. Note that this is valid only for durable namespaces. */ 
 public int getMaxRegistrationAttempts() { return myMaxRegistrationAttempts; } 
 
 /** Maximum number of attempts to register a namespace before we consider our registration to have failed. Note that this is valid only for durable namespaces. */ 
 public void setMaxRegistrationAttempts(int v) { myMaxRegistrationAttempts = v; if (isWildcard()) { ourWildcardMaxRegistrationAttempts.put( "@" + getNamespace(), this ); } } 
 /** Number of milliseconds to wait for a response from the Resolver before retrying our request. Note that this is valid only for durable namespaces. */ 
 public long getRegistrationTimeoutMs() { return myRegistrationTimeoutMs; } 
 
 /** Number of milliseconds to wait for a response from the Resolver before retrying our request. Note that this is valid only for durable namespaces. */ 
 public void setRegistrationTimeoutMs(long v) { myRegistrationTimeoutMs = v; if (isWildcard()) { ourWildcardRegistrationTimeoutMs.put( "@" + getNamespace(), this ); } } 
 /** True if we should force a new session onto this namespace. Note that this is valid only for durable namespaces. */ 
 public boolean isForceNewSession() { return myIsForceNewSession; } 
 
 /** True if we should force a new session onto this namespace. Note that this is valid only for durable namespaces. */ 
 public void setForceNewSession(boolean v) { myIsForceNewSession = v; if (isWildcard()) { ourWildcardForceNewSession.put( "@" + getNamespace(), this ); } } 
 /** True if this namespace should publish in-channel heartbeats. */ 
 public boolean isSendHeartbeats() { return myIsSendHeartbeats; } 
 
 /** True if this namespace should publish in-channel heartbeats. */ 
 public void setSendHeartbeats(boolean v) { myIsSendHeartbeats = v; if (isWildcard()) { ourWildcardSendHeartbeats.put( "@" + getNamespace(), this ); } } 
 /** The heart rate in milliseconds between in-channel heartbeats. Note that this is valid only for durable namsepaces. */ 
 public long getHeartRateMs() { return myHeartRateMs; } 
 
 /** The heart rate in milliseconds between in-channel heartbeats. Note that this is valid only for durable namsepaces. */ 
 public void setHeartRateMs(long v) { myHeartRateMs = v; if (isWildcard()) { ourWildcardHeartRateMs.put( "@" + getNamespace(), this ); } } 
 /** True if we should allow this namespace to change sessions when we receive a message with a higher session. Note that this is valid only for durable namespaces. */ 
 public boolean isAllowSessionChange() { return myIsAllowSessionChange; } 
 
 /** True if we should allow this namespace to change sessions when we receive a message with a higher session. Note that this is valid only for durable namespaces. */ 
 public void setAllowSessionChange(boolean v) { myIsAllowSessionChange = v; if (isWildcard()) { ourWildcardAllowSessionChange.put( "@" + getNamespace(), this ); } } 
 /** True if we should require sequence number for messages received on this namespace. If not - we only require a session key. Note that this is valid only for durable namespaces. */ 
 public boolean isRequireSequenceNum() { return myIsRequireSequenceNum; } 
 
 /** True if we should require sequence number for messages received on this namespace. If not - we only require a session key. Note that this is valid only for durable namespaces. */ 
 public void setRequireSequenceNum(boolean v) { myIsRequireSequenceNum = v; if (isWildcard()) { ourWildcardRequireSequenceNum.put( "@" + getNamespace(), this ); } } 
 /** The number of retransmission requests to send before giving up and considering a gap in the message sequence unrecoverable. If this number is non-positive - no retransmission attempts are ever made. Note that this is valid only for durable namespaces. */ 
 public int getNumRetransmissionAttempts() { return myNumRetransmissionAttempts; } 
 
 /** The number of retransmission requests to send before giving up and considering a gap in the message sequence unrecoverable. If this number is non-positive - no retransmission attempts are ever made. Note that this is valid only for durable namespaces. */ 
 public void setNumRetransmissionAttempts(int v) { myNumRetransmissionAttempts = v; if (isWildcard()) { ourWildcardNumRetransmissionAttempts.put( "@" + getNamespace(), this ); } } 
 /** This property is only relevant for durable publisher. Total number of retransmitted messages publisher can send for single retransmission request. It can be disabled by setting the number to non-positive. Note that this is valid only for durable namespaces. */ 
 public int getRetransmissionCapacity() { return myRetransmissionCapacity; } 
 
 /** This property is only relevant for durable publisher. Total number of retransmitted messages publisher can send for single retransmission request. It can be disabled by setting the number to non-positive. Note that this is valid only for durable namespaces. */ 
 public void setRetransmissionCapacity(int v) { myRetransmissionCapacity = v; if (isWildcard()) { ourWildcardRetransmissionCapacity.put( "@" + getNamespace(), this ); } } 
 /** The number of milliseconds to wait for a response to a retransmission request before considering the request to have failed - and then possibly resending. Note that this is valid only for durable namespaces. */ 
 public long getRetransmissionTimeoutMs() { return myRetransmissionTimeoutMs; } 
 
 /** The number of milliseconds to wait for a response to a retransmission request before considering the request to have failed - and then possibly resending. Note that this is valid only for durable namespaces. */ 
 public void setRetransmissionTimeoutMs(long v) { myRetransmissionTimeoutMs = v; if (isWildcard()) { ourWildcardRetransmissionTimeoutMs.put( "@" + getNamespace(), this ); } } 
 /** When requesting retransmission - we linearly scale the timeout period by the number of attempts made so far in order to prevent a storm of requests when a publisher is down. This value represents the maximum multiple of the timeout period that the scaled back value may reach. If this value is zero - then no scaling is performed at all. Note that this is valid only for durable namespaces. */ 
 public int getRetransmissionMaxBackOff() { return myRetransmissionMaxBackOff; } 
 
 /** When requesting retransmission - we linearly scale the timeout period by the number of attempts made so far in order to prevent a storm of requests when a publisher is down. This value represents the maximum multiple of the timeout period that the scaled back value may reach. If this value is zero - then no scaling is performed at all. Note that this is valid only for durable namespaces. */ 
 public void setRetransmissionMaxBackOff(int v) { myRetransmissionMaxBackOff = v; if (isWildcard()) { ourWildcardRetransmissionMaxBackOff.put( "@" + getNamespace(), this ); } } 
 /** The type of heartbeat monitoring to use when subscribing to this namespace. Note that this is valid only for durable namespaces. */ 
 public HeartbeatMonitorType getHeartbeatMonitorType() { return myHeartbeatMonitorType; } 
 
 /** The type of heartbeat monitoring to use when subscribing to this namespace. Note that this is valid only for durable namespaces. */ 
 public void setHeartbeatMonitorType(HeartbeatMonitorType v) { myHeartbeatMonitorType = v; if (isWildcard()) { ourWildcardHeartbeatMonitorType.put( "@" + getNamespace(), this ); } } 
 /** The multiplier for heart-rate used to compute the timeout period for the namespace heartbeats. Note that this is valid only for durable namespaces. */ 
 public int getHeartbeatTimeoutMult() { return myHeartbeatTimeoutMult; } 
 
 /** The multiplier for heart-rate used to compute the timeout period for the namespace heartbeats. Note that this is valid only for durable namespaces. */ 
 public void setHeartbeatTimeoutMult(int v) { myHeartbeatTimeoutMult = v; if (isWildcard()) { ourWildcardHeartbeatTimeoutMult.put( "@" + getNamespace(), this ); } } 
 /** The additive number of milliseconds used to compute the timeout period for the namespace heartbeats. Note that this is valid only for durable namespaces. */ 
 public long getHeartbeatAdditionalTimeoutMs() { return myHeartbeatAdditionalTimeoutMs; } 
 
 /** The additive number of milliseconds used to compute the timeout period for the namespace heartbeats. Note that this is valid only for durable namespaces. */ 
 public void setHeartbeatAdditionalTimeoutMs(long v) { myHeartbeatAdditionalTimeoutMs = v; if (isWildcard()) { ourWildcardHeartbeatAdditionalTimeoutMs.put( "@" + getNamespace(), this ); } } 
 /** The number of milliseconds a heartbeat can be delayed before we consider it to be invalid based on the creation time. Heartbeats are never considered invalid if this value is zero. Note that this is valid only for durable namespaces. */ 
 public long getHeartbeatValidTime() { return myHeartbeatValidTime; } 
 
 /** The number of milliseconds a heartbeat can be delayed before we consider it to be invalid based on the creation time. Heartbeats are never considered invalid if this value is zero. Note that this is valid only for durable namespaces. */ 
 public void setHeartbeatValidTime(long v) { myHeartbeatValidTime = v; if (isWildcard()) { ourWildcardHeartbeatValidTime.put( "@" + getNamespace(), this ); } } 
 /** The message number to start subscribing from [the first message we expect to receive on this namespace]. If this value is MessageNum.NULL - we start with the first message number that is received on the namespace. Note that this is valid only for durable namespaces. */ 
 public int getSubscribeFromMessageNum() { return mySubscribeFromMessageNum; } 
 
 /** The message number to start subscribing from [the first message we expect to receive on this namespace]. If this value is MessageNum.NULL - we start with the first message number that is received on the namespace. Note that this is valid only for durable namespaces. */ 
 public void setSubscribeFromMessageNum(int v) { mySubscribeFromMessageNum = v; if (isWildcard()) { ourWildcardSubscribeFromMessageNum.put( "@" + getNamespace(), this ); } } 
 /** True if we should deliver GAP_DETECTED and GAP_RECOVERED NamespaceStatusEvents when a gap in the message stream is detected and recovered. Most applications do not care about successfully-recovered GAPs - so this value is false by default. Note that GAP_UNRECOVERABLE messages are not affected by this parameter and will always be delivered when an unrecoverable gap in the message sequence - or a session change - is encountered. Note that this is valid only for durable namespaces. */ 
 public boolean isReportRecoveredGaps() { return myIsReportRecoveredGaps; } 
 
 /** True if we should deliver GAP_DETECTED and GAP_RECOVERED NamespaceStatusEvents when a gap in the message stream is detected and recovered. Most applications do not care about successfully-recovered GAPs - so this value is false by default. Note that GAP_UNRECOVERABLE messages are not affected by this parameter and will always be delivered when an unrecoverable gap in the message sequence - or a session change - is encountered. Note that this is valid only for durable namespaces. */ 
 public void setReportRecoveredGaps(boolean v) { myIsReportRecoveredGaps = v; if (isWildcard()) { ourWildcardReportRecoveredGaps.put( "@" + getNamespace(), this ); } } 
 /** True if we are required to register this namespace with the Resolver. By default - we are always required to register each durable namespace. This setting can be used to skip registration for testing purposes. */ 
 public boolean isRequireRegistration() { return myIsRequireRegistration; } 
 
 /** True if we are required to register this namespace with the Resolver. By default - we are always required to register each durable namespace. This setting can be used to skip registration for testing purposes. */ 
 public void setRequireRegistration(boolean v) { myIsRequireRegistration = v; if (isWildcard()) { ourWildcardRequireRegistration.put( "@" + getNamespace(), this ); } } 
 /** Snapshot location for this namespace. This property is used only by publishers. Note that this is valid only for durable namespaces. */ 
 public String getSnapshotLocation() { return mySnapshotLocation; } 
 
 /** Snapshot location for this namespace. This property is used only by publishers. Note that this is valid only for durable namespaces. */ 
 public void setSnapshotLocation(String v) { mySnapshotLocation = v; if (isWildcard()) { ourWildcardSnapshotLocation.put( "@" + getNamespace(), this ); } } 
 /** True if we request retransmission using unicast as COMMAND_WITH_REPLY. False if we do it using WRITE. Note that this is valid only for durable namespaces. */ 
 public boolean isUnicastRetransmission() { return myIsUnicastRetransmission; } 
 
 /** True if we request retransmission using unicast as COMMAND_WITH_REPLY. False if we do it using WRITE. Note that this is valid only for durable namespaces. */ 
 public void setUnicastRetransmission(boolean v) { myIsUnicastRetransmission = v; if (isWildcard()) { ourWildcardUnicastRetransmission.put( "@" + getNamespace(), this ); } } 
 /** The interval for which we suppress the the first retransmission request when a gap is detected in message sequence. By default - we send the retransmission request immediately. If this parameter is configured to be non-zero - we send the retransmission request after this delay if the gap is not yet filled. This behavior reduces unnecessary retransmission requests in cases when lower transport layer delivers messages out of order - which is observed sometimes over SWIFT. Note that this is valid only for durable namespaces. */ 
 public long getFirstRetransmissionAttemptSuppressPeriodMs() { return myFirstRetransmissionAttemptSuppressPeriodMs; } 
 
 /** The interval for which we suppress the the first retransmission request when a gap is detected in message sequence. By default - we send the retransmission request immediately. If this parameter is configured to be non-zero - we send the retransmission request after this delay if the gap is not yet filled. This behavior reduces unnecessary retransmission requests in cases when lower transport layer delivers messages out of order - which is observed sometimes over SWIFT. Note that this is valid only for durable namespaces. */ 
 public void setFirstRetransmissionAttemptSuppressPeriodMs(long v) { myFirstRetransmissionAttemptSuppressPeriodMs = v; if (isWildcard()) { ourWildcardFirstRetransmissionAttemptSuppressPeriodMs.put( "@" + getNamespace(), this ); } } 
 /** The maximum number of gaps that are allowed to be recovered via retransmissions. If we see a gap larger than this threshold - we immediately report it unrecoverable without sending retransmission requests. This helps not to overwhelm the publisher with retransmission requests in case of huge loss especially when there are network problems. Note that this is valid only for durable namespaces. */ 
 public long getMaxGapSizeToAllowRecovery() { return myMaxGapSizeToAllowRecovery; } 
 
 /** The maximum number of gaps that are allowed to be recovered via retransmissions. If we see a gap larger than this threshold - we immediately report it unrecoverable without sending retransmission requests. This helps not to overwhelm the publisher with retransmission requests in case of huge loss especially when there are network problems. Note that this is valid only for durable namespaces. */ 
 public void setMaxGapSizeToAllowRecovery(long v) { myMaxGapSizeToAllowRecovery = v; if (isWildcard()) { ourWildcardMaxGapSizeToAllowRecovery.put( "@" + getNamespace(), this ); } } 
 /** The cipher algorithm used for encrypting the data */ 
 public String getCipherAlgorithm() { return myCipherAlgorithm; } 
 
 /** The cipher algorithm used for encrypting the data */ 
 public void setCipherAlgorithm(String v) { myCipherAlgorithm = v; if (isWildcard()) { ourWildcardCipherAlgorithm.put( "@" + getNamespace(), this ); } } 
 /** The MAC algorithm used for generating message authentication code */ 
 public String getMacAlgorithm() { return myMacAlgorithm; } 
 
 /** The MAC algorithm used for generating message authentication code */ 
 public void setMacAlgorithm(String v) { myMacAlgorithm = v; if (isWildcard()) { ourWildcardMacAlgorithm.put( "@" + getNamespace(), this ); } } 
 /** Flag to enable OpenSSL implementation of encryption or decryption or MAC algorithms. */ 
 public boolean isEnableOpenSSLCrypto() { return myIsEnableOpenSSLCrypto; } 
 
 /** Flag to enable OpenSSL implementation of encryption or decryption or MAC algorithms. */ 
 public void setEnableOpenSSLCrypto(boolean v) { myIsEnableOpenSSLCrypto = v; if (isWildcard()) { ourWildcardEnableOpenSSLCrypto.put( "@" + getNamespace(), this ); } } 




    /* ********************** Pretty Printing ******************** */

    /**
     * Log this configuration to the given logger at the given level.
     */
    public void logConfig(Logger logger, Level level)
    {
        StringBuilder sb;


sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("Transport") .append(": ") .append(myTransport); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("MulticastAddress") .append(": ") .append(myMulticastAddress); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("MulticastPort") .append(": ") .append(myMulticastPort); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("TrafficType") .append(": ") .append(myTrafficType); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("TrafficPriority") .append(": ") .append(myTrafficPriority); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("DefaultTrafficPriority") .append(": ") .append(myDefaultTrafficPriority); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("DelayBeforeSendMs") .append(": ") .append(myDelayBeforeSendMs); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("Durable") .append(": ") .append(myIsDurable); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("Ordered") .append(": ") .append(myIsOrdered); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("PublisherLogDir") .append(": ") .append(myPublisherLogDir); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("PublisherLogFilePrefix") .append(": ") .append(myPublisherLogFilePrefix); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("PublisherLogCacheNumMessages") .append(": ") .append(myPublisherLogCacheNumMessages); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("RetransmitMessages") .append(": ") .append(myIsRetransmitMessages); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("PersistMessages") .append(": ") .append(myIsPersistMessages); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("MakeCleanSessionChanges") .append(": ") .append(myIsMakeCleanSessionChanges); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("SelfAckPeriodMs") .append(": ") .append(mySelfAckPeriodMs); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("SelfAckWindowNumMsgs") .append(": ") .append(mySelfAckWindowNumMsgs); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("MaxRegistrationAttempts") .append(": ") .append(myMaxRegistrationAttempts); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("RegistrationTimeoutMs") .append(": ") .append(myRegistrationTimeoutMs); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("ForceNewSession") .append(": ") .append(myIsForceNewSession); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("SendHeartbeats") .append(": ") .append(myIsSendHeartbeats); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("HeartRateMs") .append(": ") .append(myHeartRateMs); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("AllowSessionChange") .append(": ") .append(myIsAllowSessionChange); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("RequireSequenceNum") .append(": ") .append(myIsRequireSequenceNum); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("NumRetransmissionAttempts") .append(": ") .append(myNumRetransmissionAttempts); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("RetransmissionCapacity") .append(": ") .append(myRetransmissionCapacity); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("RetransmissionTimeoutMs") .append(": ") .append(myRetransmissionTimeoutMs); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("RetransmissionMaxBackOff") .append(": ") .append(myRetransmissionMaxBackOff); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("HeartbeatMonitorType") .append(": ") .append(myHeartbeatMonitorType); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("HeartbeatTimeoutMult") .append(": ") .append(myHeartbeatTimeoutMult); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("HeartbeatAdditionalTimeoutMs") .append(": ") .append(myHeartbeatAdditionalTimeoutMs); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("HeartbeatValidTime") .append(": ") .append(myHeartbeatValidTime); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("SubscribeFromMessageNum") .append(": ") .append(mySubscribeFromMessageNum); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("ReportRecoveredGaps") .append(": ") .append(myIsReportRecoveredGaps); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("RequireRegistration") .append(": ") .append(myIsRequireRegistration); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("SnapshotLocation") .append(": ") .append(mySnapshotLocation); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("UnicastRetransmission") .append(": ") .append(myIsUnicastRetransmission); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("FirstRetransmissionAttemptSuppressPeriodMs") .append(": ") .append(myFirstRetransmissionAttemptSuppressPeriodMs); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("MaxGapSizeToAllowRecovery") .append(": ") .append(myMaxGapSizeToAllowRecovery); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("CipherAlgorithm") .append(": ") .append(myCipherAlgorithm); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("MacAlgorithm") .append(": ") .append(myMacAlgorithm); logger.log(level, sb.toString()); 
 sb = ourStringBuilder.get(); sb.append(getNamespace()) .append(" ") .append("EnableOpenSSLCrypto") .append(": ") .append(myIsEnableOpenSSLCrypto); logger.log(level, sb.toString()); 



    }


    /* ********************** Properties ******************** */


    /**
     * {@inheritDoc}
     */
    @Override
    protected void loadProperties()
    {
        List<String> namespacePropertySuffixes =
            getNamespacePropertySuffixes(getNamespace());

        StringBuilder sb;


for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("Transport") .append(suffix); String prop = sb.toString(); if (ourWildcardTransport.containsKey(suffix)) { myTransport = ourWildcardTransport.get(suffix) .getTransport(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myTransport = PropertiesHandler.getProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("MulticastAddress") .append(suffix); String prop = sb.toString(); if (ourWildcardMulticastAddress.containsKey(suffix)) { myMulticastAddress = ourWildcardMulticastAddress.get(suffix) .getMulticastAddress(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myMulticastAddress = PropertiesHandler.getProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("MulticastPort") .append(suffix); String prop = sb.toString(); if (ourWildcardMulticastPort.containsKey(suffix)) { myMulticastPort = ourWildcardMulticastPort.get(suffix) .getMulticastPort(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myMulticastPort = PropertiesHandler.getIntegerProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("TrafficType") .append(suffix); String prop = sb.toString(); if (ourWildcardTrafficType.containsKey(suffix)) { myTrafficType = ourWildcardTrafficType.get(suffix) .getTrafficType(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myTrafficType = TrafficType.valueOf(PropertiesHandler.getProperty(prop)); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("TrafficPriority") .append(suffix); String prop = sb.toString(); if (ourWildcardTrafficPriority.containsKey(suffix)) { myTrafficPriority = ourWildcardTrafficPriority.get(suffix) .getTrafficPriority(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myTrafficPriority = PropertiesHandler.getProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("DefaultTrafficPriority") .append(suffix); String prop = sb.toString(); if (ourWildcardDefaultTrafficPriority.containsKey(suffix)) { myDefaultTrafficPriority = ourWildcardDefaultTrafficPriority.get(suffix) .getDefaultTrafficPriority(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myDefaultTrafficPriority = Priority.valueOf(PropertiesHandler.getProperty(prop)); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("DelayBeforeSendMs") .append(suffix); String prop = sb.toString(); if (ourWildcardDelayBeforeSendMs.containsKey(suffix)) { myDelayBeforeSendMs = ourWildcardDelayBeforeSendMs.get(suffix) .getDelayBeforeSendMs(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myDelayBeforeSendMs = PropertiesHandler.getLongProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("Is") .append("Durable") .append(suffix); String prop = sb.toString(); if (ourWildcardDurable.containsKey(suffix)) { myIsDurable = ourWildcardDurable.get(suffix) .isDurable(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myIsDurable = PropertiesHandler.getBooleanProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("Is") .append("Ordered") .append(suffix); String prop = sb.toString(); if (ourWildcardOrdered.containsKey(suffix)) { myIsOrdered = ourWildcardOrdered.get(suffix) .isOrdered(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myIsOrdered = PropertiesHandler.getBooleanProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("PublisherLogDir") .append(suffix); String prop = sb.toString(); if (ourWildcardPublisherLogDir.containsKey(suffix)) { myPublisherLogDir = ourWildcardPublisherLogDir.get(suffix) .getPublisherLogDir(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myPublisherLogDir = PropertiesHandler.getProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("PublisherLogFilePrefix") .append(suffix); String prop = sb.toString(); if (ourWildcardPublisherLogFilePrefix.containsKey(suffix)) { myPublisherLogFilePrefix = ourWildcardPublisherLogFilePrefix.get(suffix) .getPublisherLogFilePrefix(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myPublisherLogFilePrefix = PropertiesHandler.getProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("PublisherLogCacheNumMessages") .append(suffix); String prop = sb.toString(); if (ourWildcardPublisherLogCacheNumMessages.containsKey(suffix)) { myPublisherLogCacheNumMessages = ourWildcardPublisherLogCacheNumMessages.get(suffix) .getPublisherLogCacheNumMessages(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myPublisherLogCacheNumMessages = PropertiesHandler.getIntegerProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("Is") .append("RetransmitMessages") .append(suffix); String prop = sb.toString(); if (ourWildcardRetransmitMessages.containsKey(suffix)) { myIsRetransmitMessages = ourWildcardRetransmitMessages.get(suffix) .isRetransmitMessages(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myIsRetransmitMessages = PropertiesHandler.getBooleanProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("Is") .append("PersistMessages") .append(suffix); String prop = sb.toString(); if (ourWildcardPersistMessages.containsKey(suffix)) { myIsPersistMessages = ourWildcardPersistMessages.get(suffix) .isPersistMessages(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myIsPersistMessages = PropertiesHandler.getBooleanProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("Is") .append("MakeCleanSessionChanges") .append(suffix); String prop = sb.toString(); if (ourWildcardMakeCleanSessionChanges.containsKey(suffix)) { myIsMakeCleanSessionChanges = ourWildcardMakeCleanSessionChanges.get(suffix) .isMakeCleanSessionChanges(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myIsMakeCleanSessionChanges = PropertiesHandler.getBooleanProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("SelfAckPeriodMs") .append(suffix); String prop = sb.toString(); if (ourWildcardSelfAckPeriodMs.containsKey(suffix)) { mySelfAckPeriodMs = ourWildcardSelfAckPeriodMs.get(suffix) .getSelfAckPeriodMs(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { mySelfAckPeriodMs = PropertiesHandler.getLongProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("SelfAckWindowNumMsgs") .append(suffix); String prop = sb.toString(); if (ourWildcardSelfAckWindowNumMsgs.containsKey(suffix)) { mySelfAckWindowNumMsgs = ourWildcardSelfAckWindowNumMsgs.get(suffix) .getSelfAckWindowNumMsgs(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { mySelfAckWindowNumMsgs = PropertiesHandler.getIntegerProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("MaxRegistrationAttempts") .append(suffix); String prop = sb.toString(); if (ourWildcardMaxRegistrationAttempts.containsKey(suffix)) { myMaxRegistrationAttempts = ourWildcardMaxRegistrationAttempts.get(suffix) .getMaxRegistrationAttempts(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myMaxRegistrationAttempts = PropertiesHandler.getIntegerProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("RegistrationTimeoutMs") .append(suffix); String prop = sb.toString(); if (ourWildcardRegistrationTimeoutMs.containsKey(suffix)) { myRegistrationTimeoutMs = ourWildcardRegistrationTimeoutMs.get(suffix) .getRegistrationTimeoutMs(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myRegistrationTimeoutMs = PropertiesHandler.getLongProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("Is") .append("ForceNewSession") .append(suffix); String prop = sb.toString(); if (ourWildcardForceNewSession.containsKey(suffix)) { myIsForceNewSession = ourWildcardForceNewSession.get(suffix) .isForceNewSession(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myIsForceNewSession = PropertiesHandler.getBooleanProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("Is") .append("SendHeartbeats") .append(suffix); String prop = sb.toString(); if (ourWildcardSendHeartbeats.containsKey(suffix)) { myIsSendHeartbeats = ourWildcardSendHeartbeats.get(suffix) .isSendHeartbeats(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myIsSendHeartbeats = PropertiesHandler.getBooleanProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("HeartRateMs") .append(suffix); String prop = sb.toString(); if (ourWildcardHeartRateMs.containsKey(suffix)) { myHeartRateMs = ourWildcardHeartRateMs.get(suffix) .getHeartRateMs(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myHeartRateMs = PropertiesHandler.getLongProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("Is") .append("AllowSessionChange") .append(suffix); String prop = sb.toString(); if (ourWildcardAllowSessionChange.containsKey(suffix)) { myIsAllowSessionChange = ourWildcardAllowSessionChange.get(suffix) .isAllowSessionChange(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myIsAllowSessionChange = PropertiesHandler.getBooleanProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("Is") .append("RequireSequenceNum") .append(suffix); String prop = sb.toString(); if (ourWildcardRequireSequenceNum.containsKey(suffix)) { myIsRequireSequenceNum = ourWildcardRequireSequenceNum.get(suffix) .isRequireSequenceNum(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myIsRequireSequenceNum = PropertiesHandler.getBooleanProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("NumRetransmissionAttempts") .append(suffix); String prop = sb.toString(); if (ourWildcardNumRetransmissionAttempts.containsKey(suffix)) { myNumRetransmissionAttempts = ourWildcardNumRetransmissionAttempts.get(suffix) .getNumRetransmissionAttempts(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myNumRetransmissionAttempts = PropertiesHandler.getIntegerProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("RetransmissionCapacity") .append(suffix); String prop = sb.toString(); if (ourWildcardRetransmissionCapacity.containsKey(suffix)) { myRetransmissionCapacity = ourWildcardRetransmissionCapacity.get(suffix) .getRetransmissionCapacity(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myRetransmissionCapacity = PropertiesHandler.getIntegerProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("RetransmissionTimeoutMs") .append(suffix); String prop = sb.toString(); if (ourWildcardRetransmissionTimeoutMs.containsKey(suffix)) { myRetransmissionTimeoutMs = ourWildcardRetransmissionTimeoutMs.get(suffix) .getRetransmissionTimeoutMs(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myRetransmissionTimeoutMs = PropertiesHandler.getLongProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("RetransmissionMaxBackOff") .append(suffix); String prop = sb.toString(); if (ourWildcardRetransmissionMaxBackOff.containsKey(suffix)) { myRetransmissionMaxBackOff = ourWildcardRetransmissionMaxBackOff.get(suffix) .getRetransmissionMaxBackOff(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myRetransmissionMaxBackOff = PropertiesHandler.getIntegerProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("HeartbeatMonitorType") .append(suffix); String prop = sb.toString(); if (ourWildcardHeartbeatMonitorType.containsKey(suffix)) { myHeartbeatMonitorType = ourWildcardHeartbeatMonitorType.get(suffix) .getHeartbeatMonitorType(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myHeartbeatMonitorType = HeartbeatMonitorType.valueOf(PropertiesHandler.getProperty(prop)); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("HeartbeatTimeoutMult") .append(suffix); String prop = sb.toString(); if (ourWildcardHeartbeatTimeoutMult.containsKey(suffix)) { myHeartbeatTimeoutMult = ourWildcardHeartbeatTimeoutMult.get(suffix) .getHeartbeatTimeoutMult(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myHeartbeatTimeoutMult = PropertiesHandler.getIntegerProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("HeartbeatAdditionalTimeoutMs") .append(suffix); String prop = sb.toString(); if (ourWildcardHeartbeatAdditionalTimeoutMs.containsKey(suffix)) { myHeartbeatAdditionalTimeoutMs = ourWildcardHeartbeatAdditionalTimeoutMs.get(suffix) .getHeartbeatAdditionalTimeoutMs(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myHeartbeatAdditionalTimeoutMs = PropertiesHandler.getLongProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("HeartbeatValidTime") .append(suffix); String prop = sb.toString(); if (ourWildcardHeartbeatValidTime.containsKey(suffix)) { myHeartbeatValidTime = ourWildcardHeartbeatValidTime.get(suffix) .getHeartbeatValidTime(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myHeartbeatValidTime = PropertiesHandler.getLongProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("SubscribeFromMessageNum") .append(suffix); String prop = sb.toString(); if (ourWildcardSubscribeFromMessageNum.containsKey(suffix)) { mySubscribeFromMessageNum = ourWildcardSubscribeFromMessageNum.get(suffix) .getSubscribeFromMessageNum(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { mySubscribeFromMessageNum = PropertiesHandler.getIntegerProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("Is") .append("ReportRecoveredGaps") .append(suffix); String prop = sb.toString(); if (ourWildcardReportRecoveredGaps.containsKey(suffix)) { myIsReportRecoveredGaps = ourWildcardReportRecoveredGaps.get(suffix) .isReportRecoveredGaps(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myIsReportRecoveredGaps = PropertiesHandler.getBooleanProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("Is") .append("RequireRegistration") .append(suffix); String prop = sb.toString(); if (ourWildcardRequireRegistration.containsKey(suffix)) { myIsRequireRegistration = ourWildcardRequireRegistration.get(suffix) .isRequireRegistration(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myIsRequireRegistration = PropertiesHandler.getBooleanProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("SnapshotLocation") .append(suffix); String prop = sb.toString(); if (ourWildcardSnapshotLocation.containsKey(suffix)) { mySnapshotLocation = ourWildcardSnapshotLocation.get(suffix) .getSnapshotLocation(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { mySnapshotLocation = PropertiesHandler.getProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("Is") .append("UnicastRetransmission") .append(suffix); String prop = sb.toString(); if (ourWildcardUnicastRetransmission.containsKey(suffix)) { myIsUnicastRetransmission = ourWildcardUnicastRetransmission.get(suffix) .isUnicastRetransmission(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myIsUnicastRetransmission = PropertiesHandler.getBooleanProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("FirstRetransmissionAttemptSuppressPeriodMs") .append(suffix); String prop = sb.toString(); if (ourWildcardFirstRetransmissionAttemptSuppressPeriodMs.containsKey(suffix)) { myFirstRetransmissionAttemptSuppressPeriodMs = ourWildcardFirstRetransmissionAttemptSuppressPeriodMs.get(suffix) .getFirstRetransmissionAttemptSuppressPeriodMs(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myFirstRetransmissionAttemptSuppressPeriodMs = PropertiesHandler.getLongProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("MaxGapSizeToAllowRecovery") .append(suffix); String prop = sb.toString(); if (ourWildcardMaxGapSizeToAllowRecovery.containsKey(suffix)) { myMaxGapSizeToAllowRecovery = ourWildcardMaxGapSizeToAllowRecovery.get(suffix) .getMaxGapSizeToAllowRecovery(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myMaxGapSizeToAllowRecovery = PropertiesHandler.getLongProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("CipherAlgorithm") .append(suffix); String prop = sb.toString(); if (ourWildcardCipherAlgorithm.containsKey(suffix)) { myCipherAlgorithm = ourWildcardCipherAlgorithm.get(suffix) .getCipherAlgorithm(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myCipherAlgorithm = PropertiesHandler.getProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("MacAlgorithm") .append(suffix); String prop = sb.toString(); if (ourWildcardMacAlgorithm.containsKey(suffix)) { myMacAlgorithm = ourWildcardMacAlgorithm.get(suffix) .getMacAlgorithm(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myMacAlgorithm = PropertiesHandler.getProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 
 for (String suffix : namespacePropertySuffixes) { sb = ourStringBuilder.get(); sb.append("johnwick771981.smart.swift.") .append("Is") .append("EnableOpenSSLCrypto") .append(suffix); String prop = sb.toString(); if (ourWildcardEnableOpenSSLCrypto.containsKey(suffix)) { myIsEnableOpenSSLCrypto = ourWildcardEnableOpenSSLCrypto.get(suffix) .isEnableOpenSSLCrypto(); break; } else if (PropertiesHandler.hasProperty(prop)) { try { myIsEnableOpenSSLCrypto = PropertiesHandler.getBooleanProperty(prop); break; } catch (Exception e) { throw new RuntimeException(e); } } } 




    }
//# 352 "src/java/johnwick771981/smart/swift/SwiftConfig.prejava" 2




    /** The TrafficType as a byte we can include in a message header. */
    private byte myTrafficTypeHeaderByte = 0;

    /** The priority list (mapping of TrafficType.value -> Priority) */
    private final Priority[] myPriorityList =
        new Priority[TrafficType.getByteTypeMapLength()];

    /* ************ Traffic Prioritization Address Cache ***************** */

    /**
     * Sets our traffic type byte to include in the header.
     */
    private void setTrafficTypeHeaderByte()
    {
        myTrafficTypeHeaderByte = myTrafficType.getByte();
    }

    /**
     * Returns the header byte to include for our namespace traffic type.
     */
    public byte getTrafficTypeHeaderByte()
    {
        return myTrafficTypeHeaderByte;
    }

    /**
     * Returns the priority for the given traffic type.
     *
     * @param type traffic type header byte
     */
    public Priority getPriority(int type)
    {
        // Check that the type is valid.
        if (type < 0 || type >= myPriorityList.length)
        {
            // We don't want to die because of a bad header byte, but
            // make sure to log this.
            LOG.warning("Invalid traffic type header byte: " + type +
                        ", using default priority "
                        + myDefaultTrafficPriority
                        + " for a message received on namespace: "
                        + getNamespace());

            return myDefaultTrafficPriority;
        }

        Priority pri = myPriorityList[type];
        if (pri == null) {
            // We don't want to die because of a bad header byte, but
            // make sure to log this.
            LOG.warning("Invalid traffic type header byte: " + type +
                        ", using default priority "
                        + myDefaultTrafficPriority
                        + " for a message received on namespace: "
                        + getNamespace());

            return myDefaultTrafficPriority;
        }
        else {
            return pri;
        }
    }

    /**
     * Sets the list (pseudo-map) of TrafficType -> Priority.
     */
    private void setPriorityList()
    {
        // Fill the list with default values.
        for (TrafficType type : TrafficType.values()) {
            myPriorityList[type.getByte()] = myDefaultTrafficPriority;
        }

        if (myTrafficPriority != null) {

            // Parse the property. We expect it in this form:
            // TRAFFIC_TYPE=PRIORITY, TRAFFIC_TYPE=PRIORITY
            String[] assignments = myTrafficPriority.split(",");
            for (String assign : assignments) {

                int pos = assign.indexOf('=');
                if (pos < 0) {
                    throw new RuntimeException("Malformed property for " +
                        "johnwick771981.smart.swift.TrafficPriority: \"" +
                        assign + "\", expecting TYPE=PRIORITY format");
                }

                String type = assign.substring(0, pos).trim();
                String priority = assign.substring(pos + 1).trim();
                TrafficType swiftTrafficType = TrafficType.valueOf(type);
                Priority swiftTrafficPriority = Priority.valueOf(priority);

                myPriorityList[swiftTrafficType.getByte()] =
                    swiftTrafficPriority;
            }
        }
    }

    /************************ OpenSSL Crypto Property ******************/
    /**
     * Returns true if OpenSSL based implementation should be used for Cipher
     * and MAC. As this implementation depends on swiftjni shared library
     * -which is not built for Windows- we disable it on Windows host.
     */
    public boolean shouldUseOpenSSLCrypto()
    {
        if (ourIsWindows) {
            return false;
        }

        return isEnableOpenSSLCrypto();
    }

    /************************ MulticastAddress Resolution ******************/

    /**
     * Returns the multicast address configured to be used for this
     * namespace. If no address is configured, it returns null.
     */
    public InetSocketAddress getMulticastSocketAddress()
    {
        if (myMulticastAddress == null) {
            return null;
        }
        return new InetSocketAddress(myMulticastAddress, myMulticastPort);
    }

    /**
     * Sets the multicast address for this namespace from the open address
     * range.
     */
    public void setMulticastAddressFromOpenRange()
    {
        String openMulticastAddress =
            OpenMulticastAddressDirectory.
                getOpenMulticastAddress(getNamespace());
        setMulticastAddress(openMulticastAddress);
    }

    /* ********************** Resolution ******************** */

    /**
     * {@inheritDoc}
     */
    @Override
    protected void setFromProperties()
    {
        super.setFromProperties();

        setPriorityList();
        setTrafficTypeHeaderByte();

        mySnapshotLocation =
            makeCanonicalHostSnapshotLocation(mySnapshotLocation);
    }

    /**
     * Makes the canonical host name based snapshot location,
     * if the snapshot location contains "localhost".
     */
    private static String makeCanonicalHostSnapshotLocation(
        String snapshotLocation)
    {
        if (snapshotLocation != null) {
            String[] strTokens = snapshotLocation.split(":");

            if (strTokens[0].equalsIgnoreCase("localhost")) {
                snapshotLocation = ourHostName;

                if (strTokens.length > 1) {
                    snapshotLocation += ":" + strTokens[1];
                }
            }
        }

        return snapshotLocation;
    }

    /* ********************** Defaults ******************** */

    /**
     * We use our namespace in property form (i.e. separated by
     * periods instead of slashes) as the default log file prefix.
     */
    @Override
    protected void setDefaults()
    {
        // Default to using the property form of the namespace
        // as the log file prefix.
        myPublisherLogFilePrefix = namespaceToProperty(getNamespace());
    }

    /**
     * Note that the visibility of this method has been increased in order to
     * use it in unit tests.
     */
    @Override
    public List<String> getNamespacePropertySuffixes(final String namespace)
    {
        if (namespace == null || namespace.isEmpty()) {
            return Collections.emptyList();
        }
        else {
            return super.getNamespacePropertySuffixes(namespace);
        }
    }

    /**
     * Returns true if cipher algorithm corresponding to the given
     * namespace is AES GCM.
     */
    public static boolean isGCMAlgorithm(String namespace)
    {
        return "AES/GCM/NoPadding".equals(getConfig(namespace).getCipherAlgorithm());
    }
}
