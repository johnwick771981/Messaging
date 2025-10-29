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

<img width="962" height="1238" alt="Screenshot 2025-09-18 100708" src="https://github.com/user-attachments/assets/b200ffb8-cfb6-48a8-aed6-4a0e74963631" />

