
What is Durable SWIFT?
The initial version SWIFT did not had features to provide reliable messaging services. So, GUAS applications were using DuraleTransport to provide message sequencing, detect and recover message loss. Ordersys kind of applications were also using the persistent message store provided by DurableTransport.

For the prospective users of SWIFT and to provide reliable messaging services using SWIFT, we planned to add the existing reliability services provided by DurableTransport to SWIFT. This means that SWIFT will be providing reliable messaging for namespaces having single publisher (called the ‘durable’ namespaces). For namespaces which are published by multiple publishers, SWIFT’s durability feature would be disabled.

On a high-level, this project involves the following tasks.

Adding DurableTransport functionalities to SWIFT.

Adding Namespace Registrar’s session management and single publisher guarantee services to SWIFT Domain Resolver.
Remove DurableTransport from the GUAS transport stack and stop the NamespaceRegistrar in favor of the SWIFT Domain Resolver.

DurableTransport vs Durable SWIFT

- Registrar provides the namespace registration services for publishers. It makes sure that there is only one publisher on a durable namespace at any time.
DomainResolver provides the publisher registration services. This also ensures that one durable namespace is published only by one publisher.

- Registrar uses Multicast transport to communicate with the clients.
DomainResolver uses TCP for communication with clients.

- Registrar <-> client communication itself is durable.
DomainResolver <-> Client communication is non-durable since they use TCP transport.

- NamespaceStatus and DomainStatus notifications are delivered from DurableTransport.
SWIFT itself will provide the NamespaceStatus and DomainStatus events.

- Registrar broadcasts the Snapshot location to all the clients on '/guas/prod/reg/broadcast' namespace.
CentralResolver notifies all the clients about the new Snapshot location server via TCP. This helps us to get rid of the 'prod' namespaces which are now creating an interconnected mesh between all the GUAS applications.

- Registrar in every GUAS domain is connected to the Registrar in all other domains because of 'prod' namespaces.
Two Domain Resolvers do not connect to each other.

- MWC Worker thread does all the message sequencing.
Swift EventDispatcher thread does all the message sequencing and SWIFT delivers the ordered messages to MWC.

- Warehouse acknowledges to the DurableTransport.
Warehouse acknowledges to SWIFT itself.

- Message numbers are put into the header of BinaryData event at DurableTransport layer.
Message numbers are put into the header at SWIFT transport layer.


FAQs about durable SWIFT
- Why doesn't the NamespaceRegistrar run if durable SWIFT is enabled for a GUAS domain?

When the reliable message services are enabled within SWIFT, Domain Resolver provides services for the publisher registration. Even the snapshot location services are given by the Domain Resolver. Since Domain resolver serves as replacement for the Registrar when durable SWIFT is enabled, we stop running Registrar in this case.

- What does the NamespaceRegistry contain? Who writes the NamespaceRegistry while using durable SWIFT?

NamespaceRegistry contains the information of all the registered namespaces and their session keys, registration status, Id of the publisher, etc. When using DurableTransport, NamespaceRegistrar writes the registry and DomainResolver does that while using durable SWIFT.

Note that the NamespaceRegistry written by both the Registrar and Resolver is compatible and the registry written by one process can be later read by the other process when we are switching between durable SWIFT and DurableTransport.

- How will the DomainResolver serve snapshot requests?

DomainResolver uses the sharp API to serve snapshot requests from clients, just like Registrar does. Since both the Registrar and Resolver will not be running at the same time, Resolver is also configured to run the sharp server on the same port (8874) where Registrar used to run the sharp server.
