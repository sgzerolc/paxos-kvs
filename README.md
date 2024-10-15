## 6.824 Spring 2015 Labs

### Lab 3: Paxos-based Key/Value Service
http://nil.csail.mit.edu/6.824/2015/labs/lab-3.html

goal: solve split-brain problem

What Paxos offers:
- replication of a kv store
- consistency on the order of all client requests
- fault tolerance: network partitions, unreliable network connections, unavailable replicas

System components:
- clients: Put(), Append(), Get() RPCs to kv servers. Retry another server if the first one
  fails
- kvpaxos servers: contains a replica of kv database; handles client Get(), Put(), Append(); a
  Paxos peer. It talks to its local Paxos peer via method calls.
- Paxos peers: talk to each other via RPCs

Paxos library's interface:
- indefinite sequence of instances, numbered with seq numbers.
- the state of instance is either decided or not yet decided
    - decided: all the Paxos peers that are aware that is decided will agree on the same value
      for that instance
    - a decided instance has a value
- allows kvpaxos to suggest a value for an instance, check the state and get the value for that
  instance

KvPaxos: using Paxos to implement a log of client ops. A Paxos instance is a log element. Paxos
will ensure that all servers agree on the order of client ops.

Limitations:
- crashes: in memory Paxos state
- fixed set of servers: cannot replace old servers
- performance: slow, many messages are exchanged for each client ops
- ...

Readings: Chubby, Paxos Made Simple, Spanner, Zookeeper, Harp, Viewstamped Replication,
Paxos RSM (Bokosky)...

Env:
go 1.23.2

Test:
$ go test

// ignore Go's many complaints such as: `rpc.Register: type Paxos has no exported methods of suitable
type`

Part A: Paxos
Objective: agreement for multiple instances at the same time
1. Multiple instances can start running Paxos at the same time. Starting instance (i+1) should not
   wait for instance i to finish.
2. Forgets instances that are no longer needed. An instance is needed when: Status(); some peer may
   not yet have reached agreement on it.


