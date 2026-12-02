MeshWeaver: Zero-Dependency P2P Async Task Broker
1. Project Overview
 
MeshWeaver is a zero-dependency, peer-to-peer (P2P) asynchronous task broker developed using Python.

The main purpose of this project is to distribute tasks among multiple nodes in a decentralized network without depending on a single central server.

In a traditional task-processing system, a central server receives tasks and assigns them to workers. If the central server fails, the entire system may stop working.

MeshWeaver overcomes this limitation by allowing multiple nodes to communicate, share tasks, discover other nodes, and execute tasks collaboratively.

The system uses asynchronous programming to handle multiple tasks efficiently. It also incorporates a Distributed Hash Table (DHT) based on the Kademlia approach to support decentralized node and task discovery.

MeshWeaver includes task scheduling, load balancing, task routing, heartbeat monitoring, failure detection, recovery mechanisms, authentication, TLS security, data serialization, and a monitoring dashboard.

The project is designed using Python's standard library wherever possible, reducing external dependencies and making the system lightweight and easy to run.


2. Project Objectives
The main objectives of MeshWeaver are:

1. Develop a decentralized task broker: Create a peer-to-peer system that distributes tasks without relying on a single central server.

2. Implement asynchronous task execution: Use Python's asynchronous programming capabilities to process multiple tasks efficiently.

3. Enable decentralized node discovery: Implement a Kademlia-based Distributed Hash Table to allow nodes to discover peers and locate distributed information.

4. Implement task scheduling: Develop a scheduler that assigns tasks to available nodes based on their availability and workload.

5. Provide load balancing: Distribute tasks across multiple nodes to avoid overloading a single node.

6. Develop task routing: Route tasks to suitable nodes and enable communication between different components of the network.

7. Detect node failures: Use heartbeat monitoring and failure detection mechanisms to identify unavailable nodes.

8. Support fault tolerance and recovery: Enable the system to respond to node failures and maintain task-processing operations where possible.

9. Ensure secure communication: Implement authentication and TLS-based communication to improve the security of interactions between nodes.

10. Provide system monitoring: Develop a dashboard to display node status, task information, system activity, and performance metrics.

11. Minimize external dependencies: Use Python standard-library modules wherever practical to keep the project lightweight and portable.

12. Improve scalability and reliability: Design the system so that additional nodes can join the network and contribute to task processing.

 
Week 1: Core Architecture and Distributed Networking

Day 1 – Project Setup and Architecture
- Defined the project objective and system requirements.
- Designed the modular architecture of MeshWeaver.
- Created the initial Python project structure.
- Planned the use of Python standard-library modules.

Day 2 – TCP Networking
- Developed TCP server and client communication.
- Implemented peer-to-peer connection establishment.
- Added JSON-based message exchange.
- Tested communication between multiple local nodes.
Day 3 – Peer Management
- Implemented peer registration and node information exchange.
- Developed peer management functionality.
- Added node identification and connection handling.

Day 4 – Kademlia DHT
- Integrated Kademlia-based distributed hash table functionality.
- Implemented DHT bootstrap and node discovery.
- Developed STORE and FIND_VALUE operations.

Day 5 – DHT Registry Integration
- Created the DHT Registry module.
- Implemented node information publishing and discovery.
- Integrated the DHT Registry with the Scheduler.
- Tested DHT communication between two nodes.



Week 2: Task Processing and Remote Execution

Day 1 – Task Serialization
- Developed the task serialization module.
- Implemented task validation and JSON serialization.
- Added task identifiers, priorities, timestamps, and status tracking.
- Implemented checksum generation and verification.

Day 2 – Asynchronous TaskWorker
- Developed the asynchronous TaskWorker module.
- Implemented task queue management.
- Added support for multiple concurrent workers.
- Implemented task execution, result storage, and statistics.

Day 3 – Scheduler and Task Routing
- Developed the TaskRouter and LoadBalancer modules.
- Implemented node registration and task assignment.
- Added task status tracking and routing tests.
Day 4 – Integrated Node Runtime
- Integrated TCP networking, Kademlia DHT, Scheduler, and DHT Registry.
- Integrated TaskWorker into the node runtime.
- Implemented task submission through TCP.
- Added task status and result retrieval operations.

Day 5 – Remote Task Execution and Testing
- Started two MeshWeaver nodes on separate local ports.
- Established TCP peer communication and DHT bootstrap.
- Submitted an addition task from a test client to Node 2.
- Verified successful asynchronous task execution.
- Confirmed the result of the calculation `10 + 20 = 30`.
- Committed the working implementation to GitHub.




 Upcoming Development
- Automatic Scheduler-based task forwarding
- CPU and memory-based load balancing across nodes
- Improved task recovery and fault tolerance
- Enhanced node authentication and secure communication
- Dashboard integration and multi-node testing

 Technologies Used
- Python
- Python asyncio
- TCP networking
- UDP networking
- Kademlia Distributed Hash Table
- JSON
- SQLite
- Git and GitHub

