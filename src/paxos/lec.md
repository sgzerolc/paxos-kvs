## Paxos
site:
1. http://nil.csail.mit.edu/6.824/2015/notes/l-paxos.txt
2. http://nil.csail.mit.edu/6.824/2015/notes/paxos-code.html

There are protocols such as Paxos, Raft, Viewstamped Replication, Raft, Zookeeper providing strong
consistency. Paxos is different for its simplicity and wide application. Many other protocols can
be viewed as variants of Paxos.

Two topics are:

Problem 1: How Paxos works?

Agreement is hard :(
- multiple rounds for the op, tentative initialy but don't know when agreement is permanent
- Agreement has to be able to complete even with failed servers. some servers decides a value but
  other servers don't respond. Can't distinguish between network partition (servers are running
  but cannot be reached by other partition) or failed servers.

Two main ideas in Paxos to address these problems:
- many rounds are possible but they will converge on one value
- majority rule: a key point is any two majorities overlap. At least one server with earlier
  majority is shared by the later majority.

Paxos sketch:
- each server consists of three logical entities, acceptor, proposer, learner. Maybe more than
  one proposer when multiple clients submit requests to different servers at the same time.
- Proposers contacts acceptors to assemble a majority. if not get a majority, new round.

The crucial property:
- If a value was chosen, any subsequent choice must be the same value
- chosen is system-wide property

Why n?
- It distingushes among multiple rounds. Later rounds can supersede earlier rounds.
- n = <time, server_id>, n must be unique and roughly follow time.
- round(=proposal) numbers are WITHIN a particular instance.

What's the commit point?

i.e. a point that agreement has reached or a server has executed the op

After a majority has the same (v_a, n_a). Neither v_a nor n_a is sufficient.

Thinking (discussing with Claude):
1. why does the proposer need to pick v_a with highest n_a?

The proposer needs to pick an accepted value which is associated with the highest proposal
number that acceptors have seen. It represents the most recent accepted value.

2. why does prepare handler check that n > n_p?

It picks a proposal number that is higher than current highest prepare seen. The proposer
should not send a proposal that is older than previous ones.

3. why does accept handler check n >= n_p?

The acceptor promises not to accept any proposal with number less than n_p.

4. why does accept handler update n_p = n?

The accept handler updates n_a because it's accepting a value. The real question is why n_p is
updated too. If n_p < n, then n_p < n_a. The proposal with n_p will be rejected by the
acceptor.

5. what if proposer S2 chooses n < S1's n?

It will be rejected by any acceptor that has seen S1's proposal.

6. what if an acceptor crashes after receiving accept?

Assume that an acceptor receiving accept means that states were updated but it didn't send
accept_ok, then the proposer will retry with a new proposal number and get rejected since the
acceptor is dead.

One acceptor crash will not affect the the system as long as the majority of the paxos peers
is alive. Since the paxos lab is not persistent, the peer will lost its states. It will get
updated when it is alive.

7. what if an acceptor reboots after sending prepare_ok?

The next accept will be rejected because the acceptor forgets the previous prepare which updates
n_p.

Paxos gets stuck:
- not a majority that can communicate
- propsers retry immediately after accept_reject (should retry after a random amount of time)

```
example 1 (normal operation):
  S1, S2, S3
  but S3 is dead or slow
  S1 starts proposal, n=1 v=A
S1: p1    a1A    dA
S2: p1    a1A    dA
S3: dead...
"p1" means Sx receives prepare(n=1)
"a1A" means Sx receives accept(n=1, v=A)
"dA" means Sx receives decided(v=A)
these diagrams are not specific about who the proposer is
(I like the diagram in the lecture handout, very concise)

proposer - acceptor exchange:
    prepare(n) ->
    <- prepare_ok(n, n_a, v_a)
    accept(n, v') ->
    <- accept_ok(n)
    decided(v') ->

--- Paxos Proposer ---

proposer(v):
  while not decided:
    choose n, unique and higher than any n seen so far
    send prepare(n) to all servers including self
    if prepare_ok(n, n_a, v_a) from majority:
      v' = v_a with highest n_a; choose own v otherwise   
      send accept(n, v') to all
      if accept_ok(n) from majority:
        send decided(v') to all


--- Paxos Acceptor ---

acceptor state on each node (persistent):
 n_p     --- highest prepare seen
 n_a, v_a --- highest accept seen

acceptor's prepare(n) handler:
 if n > n_p
   n_p = n
   reply prepare_ok(n, n_a, v_a)
 else
   reply prepare_reject


acceptor's accept(n, v) handler:
 if n >= n_p
   n_p = n
   n_a = n
   v_a = v
   reply accept_ok(n)
 else
   reply accept_reject
```

<u>Problem 2: How to integrate Paxos into a real system?</u>

Paxos-based replication:

Each client ops are appended to a replicated log of servers with a separate proposal number.
Log entries are numbered, called instances (seq). Paxos reaches agreement on each log entry.

Paxos provides:
- interface:
    - Start (seq, v): Propose v for seq, without waiting for agreement to complete
    - fate, v := Status(seq): find out the agreed value for seq. Only check local states, w/o
      communications between servers.
- correctness: once any agreement reached, never changes. After agreement, servers may update state
- fault tolerance: tolerate non-reachability of a minority of servers
- liveness: will reach agreement if a majority of servers can communicate for long enough

Example (context): Server Si uses Paxos to get all servers to agree that a log entry x holds a
client op (Get,  Put, Append).

Why a log is better than all replicas to agree on each op in lock-step:
- when state is small: agree on entire state -> a tie
- when state is very large: log describes changes -> win
- log helps to recover from failures: slow, miss messages, crash, start

Summary of how to use Paxos for RSM: 

A log of Paxos instances (client op). Different instances' Paxos agreements are **independent**.



