# Overview of Central Resolver

**CentralResolver** is the heart of Swift's distributed messaging architecture. It differs from DomainResolver by handling the root namespace "/", acting as the main registration, routing, and master election authority for all client and resolver interactions.

## Key Responsibilities:

**Namespace Management**: Owns "/", maps namespaces to physical channels.

**Client Coordination**: Registers clients, manages connections and heartbeats.

**Domain Resolver Arbitration**: Assigns domains, detects/takes over duplicates.

**Presence Management**: Monitors master/backup states to avoid split-brain.

**High Availability**: Master/backup via Service Director; handles fails/handovers.

---

## Major Architectural Layers:

**Application Layer**:   CentralResolver (client, domain & master coordination)
                    ↓
**Service Layer**:      HeartbeatScheduler, EventDispatcher, Worker
                    ↓
**Transport Layer**:    TCPNetworkChannel, SubscriberChannel, PublisherChannel
                    ↓
**Network Layer**:      TCPNetworkLayer (low-level TCP comms)


---

## Core Components:
 **Logging**
- Uses LogFactory.getLogger() for systemwide observability.

**Network Channels**

- myRootChannel: Subscribes to "/" for client requests.
- myClientReplyChannel: Dedicated TCP replies to clients (outside NamedChannel).
- myCRConnectingChannel: TCP link to other CentralResolvers.

**Client Management**

- myClientIdToHbSessionMap: Tracks clients' heartbeat sessions.
- Heartbeat protocol for connection health; timeout triggers cleanups.

**Domain Coordination**

- mySnapshotLocationServerAddressMap: Domain ➞ snapshot server location.
- Prevents and resolves duplicate DomainResolvers.

**Presence Handling**
- myConfiguredRemoteCRs: List of peer CentralResolvers.
- myIsLookingOutForMasterCR: Detects/coordinates master status.

**Service Discovery Integration**
- Registers with Service Director for service identity, failover, and lookup.




## Primary Classes:
**CRPreprocessor**: Routes root channel "/" messages to the proper domain channels (for use by base Resolver).

**CRConnectHandler**: Accepts CRConnect (client) messages, checks Swift versions, sets up heartbeat sessions.

**TimeoutHandler**: Chained handler that manages heartbeat timeouts and disconnects inactive clients.

**ClientDisconnectHandler**: Removes clients from TCP channel on disconnect notices.

**RegisterDomainResolverHandler**: Handles domain resolver registration, detects duplicates, manages takeovers.

**SnapshotLocationServerInfoHandler**: Forwards snapshot location info to clients.

**CRPresenceHandler**: Handles master/backup negotiation and peer presence.


## Core Workflows:

Client sends a CRConnect w/ version.
CentralResolver checks for version compatibility.
Registers client, adds to reply channel.
Heartbeat session created for health monitoring.
Sends snapshot location server info (if available) to client.


**2. Presence Management and Master Election**

Multiple CRs try to register; only one becomes master.
Failed ones send CRPresence, coordinate with master.
Master elected based on config, uptime, priorities.
Backups either wait, retry, or exit per policy.


**3. Domain Resolver Registration**

DomainResolver asks to register for a domain regex.
CentralResolver checks for conflicts, duplicate domain control.
Takeover logic depends on resolver priorities/force flags.
RegexChannelId assigned, SubscribeRegex invoked for base Resolver.
Notification sent to DomainResolver.


**4. Heartbeat Monitoring and Cleanup**

Clients send heartbeats at regular intervals.
HeartbeatScheduler updates client sessions.
Missed heartbeats trigger timeout handler.
Client forcibly removed, resources cleaned up.
