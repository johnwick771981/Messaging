# SWIFT Architecture Overview

**SWIFT** is my high-performance messaging system designed for fast, reliable communication between distributed applications. It supports both TCP (unicast) and UDP Multicast transports with an advanced resolver system for namespace management.

## 1. Core Architectural Design

<img width="2363" height="1157" alt="Screenshot 2025-07-17 160123" src="https://github.com/user-attachments/assets/d5be89b2-9c04-4935-8580-288511afe8c2" />


### Key Components of SWIFT

#### **SwiftClient**
- **Role**: Main API interface for applications
- **Responsibilities**:
  - Manages publish/subscribe operations
  - Handles message sending/receiving
  - Manages connections to resolvers
  - Provides both TCP and multicast transport
  - Supports durable and non-durable messaging

#### **Resolver System**
- **Central Resolver (CR)**: Root of the resolver hierarchy; assigns namespace IDs
- **Domain Resolver (DR)**: Manages specific domains and provides durability services
- **ResolverClient**: API to communicate with resolver services

#### **Network Layers**
- **TCPNetworkLayer**: Manages reliable TCP connections
- **MulticastNetworkLayer**: Manages UDP multicast communication
- **NetworkChannel**: Abstracts network communication on a per-channel basis

#### **Channel Types**
- **PublisherChannel**: Sends messages on a namespace
- **SubscriberChannel**: Receives messages from a namespace
- **DurablePublisherChannel**: Guarantees sequencing and durability
- **DurableSubscriberChannel**: Ensures ordered message delivery


## 2. Message Flow and Protocol -  Attach necessary designs

<img width="2117" height="1353" alt="message_flow protocol" src="https://github.com/user-attachments/assets/3ebd54d7-8644-4516-9baf-945048101f7e" />

### Step-by-Step Flow:

<img width="1395" height="1297" alt="step-by-step flow" src="https://github.com/user-attachments/assets/513657a4-65a4-41ce-8c84-a4c972dcce98" />

### Control v/s Data Plane architecture

<img width="1667" height="956" alt="control vs data plane" src="https://github.com/user-attachments/assets/8d8d314c-0dfd-4f03-bdb5-b38ed1b39a5f" />



## 3. Detailed Step-by-Step SWIFT Flow

### System Initialization

1. **SwiftClient Creation**
   - Application creates a `SwiftClient` instance
   - Sets up callback (`SwiftReceiveCallback`) for message reception

2. **SwiftClient.start()**
   - Creates `EventDispatcher` for thread-safe message handling
   - Initializes `TCPNetworkLayer` on a random port
   - Creates `MulticastNetworkLayer` (Java or CatsJni-based)
   - Generates unique `ClientId` (based on TCP listener address)
   - Sets up `HeartbeatScheduler` for connection monitoring

3. **Resolver Connection**
   - Establishes connection (via `ResolverClient`) to the Central Resolver (CR)
   - Sends `CR_CONNECT` message to register client


### Publishing Flow

1. **Application Calls `publish(namespace)`**
   - `SwiftClient` creates or retrieves a `PublisherChannel` for the namespace
   - Channel wraps both TCP and Multicast `NetworkChannels`

2. **Resolver Communication**
   - Sends `PUBLISH` message to appropriate resolver (DR or CR)
   - Message includes: `ClientId`, namespace, transport type, multicast address

3. **Channel ID Assignment**
   - Resolver assigns unique `ChannelId` and (for multicast) a multicast IP address
   - Mapping stored in persistent `ChannelIdRegistry`

4. **Peer Notification**
   - Resolver notifies existing subscribers via `NOTIFY_PUBLISH`
   - Sends `SOURCE_CHANNEL_ID` to publisher with assigned ID


### Subscription Flow

1. **Application Calls `subscribe(namespace)`**
   - `SwiftClient` creates `SubscriberChannel` for the namespace
   - Registers with `ReceivingChannelRegistry` for message routing

2. **Resolver Registration**
   - Sends `SUBSCRIBE` message to resolver
   - Resolver adds subscriber to namespace's list

3. **Publisher Discovery**
   - If publishers exist, resolver sends `RECEIVER_CHANNEL_ID` with transport type and connection details
     - For TCP: includes publisher `ClientId`
     - For Multicast: includes multicast address info

4. **Network Setup**
   - For multicast: joins multicast group
   - For TCP: establishes direct connection to publisher
   - Subscriber is now ready to receive messages


### Message Sending Flow

1. **Application Calls `send(namespace, data)`**
   - Retrieves `PublisherChannel` for namespace
   - Creates `SwiftMessage.Data` with payload (adds sequence numbers for durable channels)

2. **Transport Selection**
   - **Multicast**: For one-to-many, high-throughput scenarios
   - **TCP**: For reliable point-to-point or request/response

3. **Network Transmission**
   - Message serialized with protocol header (length, type, `ChannelId`)
   - Sent via the chosen `NetworkLayer`


### Message Reception Flow

1. **Network Layer Receives Data**
   - `TCPNetworkLayer` or `MulticastNetworkLayer` receives bytes
   - Deserializes protocol header, extracts `ChannelId`

2. **Channel Routing**
   - Uses `ChannelId` to look up registered `NetworkChannel`
   - `ReceivingChannelRegistry` maps to appropriate `SubscriberChannel`

3. **Message Processing**
   - Deserializes `SwiftMessage.Data`
   - For durable channels, processes sequence numbers/ordering

4. **Application Callback**
   - Invokes `SwiftReceiveCallback.gotSwiftMessage()`
   - Delivers namespace and payload to application


### Durable Messaging Features

1. **Message Sequencing**  
   - `DurablePublisherChannel` assigns sequence numbers  
   - Message history stored for retransmission

2. **Ordered Delivery**  
   - `DurableSubscriberChannel` buffers out-of-order messages  
   - Delivers in order by sequence number

3. **Retransmission**  
   - Subscriber can request missing messages  
   - Publisher maintains message history for retransmission

4. **Persistence**  
   - Domain Resolvers provide storage and replay of message sequences


### Request/Response Pattern

1. **Request Sending**
   - Each request carries a unique **Request Token** for correlation
   - Publisher processes request with embedded token

2. **Response Handling**
   - Publisher sends response using a **Response Channel**
   - Response is routed back to requester using the request token


## 6. Control Plane vs. Data Plane Architecture

- **Control Plane**:  
  - Manages namespace registration, connection establishment, and resolver interactions

- **Data Plane**:  
  - Handles raw message transmission (sending/receiving data between publishers and subscribers)

---
