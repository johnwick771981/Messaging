# Overview of Domain Resolver:
Domain Resolver is a distributed messaging system component for managing namespace registrations and client connections within a domain. It extends Resolver, adding support for durable message publishing, heartbeat monitoring, and registration lifecycle management. It provides reliable and fault-tolerant management of domain namespace registrations, leveraging solid architectural patterns. It offers persistent storage, automated heartbeat-based state management, robust error handling, and clear layering and extensibility. Integration with the SHARP database and PJRmi supports enterprise-scale reliability and observability.

<img width="1724" height="748" alt="DR_HLD" src="https://github.com/user-attachments/assets/52870ac1-2c08-4515-921f-86c3aa7dc42f" />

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


<img width="1208" height="1040" alt="DR_DurablePublish" src="https://github.com/user-attachments/assets/71c3ba54-e926-42d4-b713-3122af55fc5b" />



2. **Heartbeat Monitoring**: Tracks state transitions (ACTIVE, STALE, INACTIVE) for connected clients.

<img width="1149" height="1000" alt="DR_Heartbeat" src="https://github.com/user-attachments/assets/bf606eec-e8a4-423f-ba99-ea67a40b809f" />




3. **Recovery**: On startup, resumes management for any existing durable registrations.

<img width="951" height="997" alt="DR_recovery" src="https://github.com/user-attachments/assets/7d3b5f46-d45d-40ae-bf2c-5ef3d146461f" />




4. **Cleanup**: Timely cleanup of stale/inactive registrations.

<img width="1297" height="854" alt="DR_Cleanup" src="https://github.com/user-attachments/assets/420f0fdd-baaa-43b4-b1a8-d6a0a77141ea" />



