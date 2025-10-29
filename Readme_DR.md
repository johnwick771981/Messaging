# Overview of Domain Resolver:
Domain Resolver is a distributed messaging system component for managing namespace registrations and client connections within a domain. It extends Resolver, adding support for durable message publishing, heartbeat monitoring, and registration lifecycle management. It provides reliable and fault-tolerant management of domain namespace registrations, leveraging solid architectural patterns. It offers persistent storage, automated heartbeat-based state management, robust error handling, and clear layering and extensibility. Integration with the SHARP database and PJRmi supports enterprise-scale reliability and observability.

## Key Components:
**Logging**: General and stats loggers for observability.

**Persistent Storage**: Uses a SHARP-based `Registry` for durable, transactional namespace registration.

**Heartbeat Scheduler**: Monitors client health and triggers registration expiration/cleanup.

**Message Handlers**: Uses chained handlers to add durable-specific logic atop the base class.

**PJRmi Remote**: Allows remote clients to interact with the registry via RMI.

**Lifecycle Management**: Ensures clean startup/shutdown via atomic flags.


## Architectural Layers:
**Application:** Domain Resolver (business logic)

**Service:** Registry, Heartbeat Scheduler

**Persistence:** SHARP-backed Registry Database

**Transport:** Network and remote (PJRmi)




## Major Classes:
**NamespaceStatusHandler**: Handles status changes, aiding state recovery after connection loss.

**DomainResolverRmi**: Exposes the registry interface for remote method calls.

## Core Workflows:
1. **Durable Publish Registration**: Registers clients durably in persistent storage.





2. **Heartbeat Monitoring**: Tracks state transitions (ACTIVE, STALE, INACTIVE) for connected clients.





3. **Recovery**: On startup, resumes management for any existing durable registrations.





4. **Cleanup**: Timely cleanup of stale/inactive registrations.



