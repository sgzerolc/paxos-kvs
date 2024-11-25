package paxos

//
// Paxos library, to be included in an application.
// Multiple applications will run, each including
// a Paxos peer.
//
// Manages a sequence of agreed-on values.
// The set of peers is fixed.
// Copes with network failures (partition, msg loss, &c).
// Does not store anything persistently, so cannot handle crash+restart.
//
// The application interface:
//
// px = paxos.Make(peers []string, me string)
// px.Start(seq int, v interface{}) -- start agreement on new instance
// px.Status(seq int) (Fate, v interface{}) -- get info about an instance
// px.Done(seq int) -- ok to forget all instances <= seq
// px.Max() int -- highest instance seq known, or -1
// px.Min() int -- instances before this seq have been forgotten
//

import (
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var DDebug = false
var ForgetDebug = false
var PDebug = false

func DPrintf(format string, a ...interface{}) {
	if DDebug {
		fmt.Printf(format, a...)
	}
}

func FPrintf(format string, a ...interface{}) {
	if ForgetDebug {
		fmt.Printf(format, a...)
	}
}

func PPrintf(format string, a ...interface{}) {
	if PDebug {
		fmt.Printf(format, a...)
	}
}

// px.Status() return values, indicating
// whether an agreement has been decided,
// or Paxos has not yet reached agreement,
// or it was agreed but forgotten (i.e. < Min()).
type Fate int

const (
	Decided   Fate = iota + 1
	Pending        // not yet decided.
	Forgotten      // decided but forgotten.
)

const ReqTimeout = 500 * time.Millisecond
const HeartbeatPeriod = 3 * time.Second

type Agreement struct {
	n    int64 // proposal number that is unique
	v    interface{}
	fate Fate
}

type Acceptor struct {
	Pn   int64 // highest prepare seen
	An   int64 // highest accept seen
	Aval interface{}
}

type Proposer struct {
	Pn      int64 // current proposal number
	counter int64 // local counter of proposal number
}

type Paxos struct {
	mu         sync.Mutex
	l          net.Listener
	dead       int32 // for testing
	unreliable int32 // for testing
	rpcCount   int32 // for testing
	peers      []string
	me         int // index into peers[]

	// Your data here.
	nr      int // number of paxos peers (including itself)
	maj     int
	MaxSeq  int // the highest number of seq that peer has seen so far
	DoneSeq int // the highest number of seq that Done() has seen on the peer
	MinSeq  int // the min of all peers' DoneSeq

	lives map[int]bool // the list of peers that are alive for this peer

	// acceptor state
	proposer   Proposer
	acceptor   Acceptor
	decisions  []int             // the list of decision has been made
	agreements map[int]Agreement // a sequence of agreed-on values (seq, agreement)
}

// RPC argument/reply types for Paxos protocol messages
type PrepareArgs struct {
	Pn  int64
	Seq int
}

type PrepareReply struct {
	Pn      int64
	An      int64
	AVal    interface{}
	Ok      bool
	DoneSeq int
}

type PropagateArgs struct {
	N         int64
	Decisions []int
}

type PropagateReply struct {
	Decisions map[int]bool
}

type AcceptArgs struct {
	An     int64
	Seq    int
	AVal   interface{}
	MinSeq int
}

type AcceptReply struct {
	An int64
	Ok bool
}

type DecideArgs struct {
	Dn   int64
	Seq  int
	DVal interface{}
}

type DecideReply struct {
}

type HeartbeatArgs struct {
}

type HeartbeatReply struct {
	Is_alive bool
	Id       int // the index of the peer that replied
}

// call() sends an RPC to the rpcname handler on server srv
// with arguments args, waits for the reply, and leaves the
// reply in reply. the reply argument should be a pointer
// to a reply structure.
//
// the return value is true if the server responded, and false
// if call() was not able to contact the server. in particular,
// the replys contents are only valid if call() returned true.
//
// you should assume that call() will time out and return an
// error after a while if it does not get a reply from the server.
//
// please use call() to send all RPCs, in client.go and server.go.
// please do not change this function.
func call(srv string, name string, args interface{}, reply interface{}) bool {
	c, err := rpc.Dial("unix", srv)
	if err != nil {
		err1 := err.(*net.OpError)
		if err1.Err != syscall.ENOENT && err1.Err != syscall.ECONNREFUSED {
			DPrintf("paxos Dial() failed: %v\n", err1)
		}
		return false
	}
	defer c.Close()

	err = c.Call(name, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}

func majority(n int) int {
	return n/2 + 1
}

// client operations (proposer)
func (px *Paxos) prepare(n int64, seq int, v interface{}) (int64, interface{}) {
	PReq := PrepareArgs{Pn: n, Seq: seq}
	PResponses := make([]PrepareReply, len(px.peers))
	var done sync.WaitGroup

	// send prepare(n) to all servers including itself
	for i, p := range px.peers {
		if p == "" {
			continue
		}

		DPrintf("S%d: Sending prepare(n: %x, seq: %d) to S%d\n", px.me, n, seq, i)
		done.Add(1)
		go func(index int, peer string) {
			defer done.Done()

			ret := call(peer, "Paxos.Prepare", &PReq, &PResponses[index])
			if ret == false {
				DPrintf("S%d: Sending prepare(n: %x, seq: %d) to peers[%d] failed\n",
					px.me, n, seq, index)
			}
		}(i, p)
	}

	done.Wait()

	// prepare_ok from majority?
	PVote := 0
	an := n
	aval := v
	MinSeq := px.DoneSeq
	FPrintf("[S%d] %v: MinSeq is %d\n", px.me, n, MinSeq)
	for _, reply := range PResponses {
		if reply.Ok {
			PVote += 1
			if reply.An > an {
				aval = reply.AVal
				an = reply.An
			}

			if reply.DoneSeq < MinSeq {
				FPrintf("S%d: MinSeq %d -> %d\n", px.me, MinSeq, reply.DoneSeq)
				MinSeq = reply.DoneSeq
			}
		} else {
			if reply.AVal != nil {
				px.mu.Lock()
				px.agreements[seq] = Agreement{n: reply.Pn, v: reply.AVal, fate: Decided}
				px.mu.Unlock()
			}
		}
	}

	FPrintf("S%d: number of peers %d; votes: %d\n", px.me, px.nr, PVote)
	// Only when all peers of the group replied, the MinSeq is updated. Return 0 to indicate Min
	// request is completed.
	if PVote == px.nr && n == 0 {
		FPrintf("S%d: found that MinSeq is %d instead of %d\n", px.me, MinSeq, px.MinSeq)
		px.MinSeq = MinSeq
		return 0, nil
	}

	if PVote >= px.maj {
		return an, aval
	}

	return n, nil
}

func (px *Paxos) propagate() {
	var done sync.WaitGroup

	px.mu.Lock()
	n := getEpoch(px.me, px.proposer.counter)
	px.proposer.Pn = n
	px.proposer.counter += 1
	px.mu.Unlock()

	PPReq := PropagateArgs{N: n, Decisions: px.decisions}
	PPResponses := make([]PropagateReply, len(px.peers))

	for i, p := range px.peers {
		if p == "" {
			continue
		}

		done.Add(1)
		go func(index int, peer string) {
			defer done.Done()

			ret := call(peer, "Paxos.Propagate", &PPReq, &PPResponses[index])
			if ret == false {
				DPrintf("S%d: Sending propagate(n: %x) to peers[%d] failed\n",
					px.me, n, index)
			}
		}(i, p)
	}

	done.Wait()

	for _, reply := range PPResponses {
		for seq := range reply.Decisions {
			go px.decide(n, seq, px.agreements[seq].v)
		}
	}
}

// paxos calls the local acceptor instead of RPC
func (px *Paxos) accept(n int64, seq int, v interface{}) bool {
	AReq := AcceptArgs{An: n, AVal: v, Seq: seq, MinSeq: px.MinSeq}
	AResponses := make([]AcceptReply, len(px.peers))
	var done sync.WaitGroup

	// send accept(n, v') to all
	for i, p := range px.peers {
		if p == "" {
			continue
		}

		DPrintf("S%d: Sending accept(n: %x, seq: %d, v': %v) with MinSeq %d to S%d\n",
			px.me, n, seq, v, i, px.MinSeq)
		done.Add(1)
		go func(index int, peer string) {
			defer done.Done()
			ret := false
			// call local acceptor when it is itself
			if px.me == index {
				err := px.Accept(&AReq, &AResponses[index])
				if err == nil {
					ret = true
				}
			} else {
				ret = call(peer, "Paxos.Accept", &AReq, &AResponses[index])
			}

			if ret == false {
				DPrintf("S%d: Sending accept(n: %x, seq: %d, v: %v) to peers[%d] failed\n",
					px.me, n, seq, v, index)
			}
		}(i, p)
	}

	done.Wait()

	// accept_ok from majority?
	AVote := 0
	for _, reply := range AResponses {
		if reply.Ok && reply.An == n {
			AVote += 1
		}
	}

	if AVote >= px.maj {
		return true
	}

	return false
}

func (px *Paxos) decide(n int64, seq int, v interface{}) {
	DReq := DecideArgs{Dn: n, Seq: seq, DVal: v}
	var done sync.WaitGroup

	// Send decide(v') to all
	for i, p := range px.peers {
		if p == "" {
			continue
		}

		DPrintf("S%d: Sending decide(n: %x, seq: %d, v': %v) to S%d\n", px.me, n, seq, v, i)
		done.Add(1)
		go func(index int, peer string) {
			defer done.Done()
			ret := false
			if px.me == index {
				px.Decide(&DReq, nil)
				ret = true
			} else {
				ret = call(peer, "Paxos.Decide", &DReq, nil)
			}

			if ret == false {
				DPrintf("S%d: Sending decide(v': %v) to peers[%d] failed\n",
					px.me, v, index)
			}
		}(i, p)
	}

	done.Wait()
}

// sends messages to all peers to get all the peers that are alive in the view of this peer
func (px *Paxos) heartbeat() {
	HbReq := HeartbeatArgs{}
	HbResponses := make([]HeartbeatReply, len(px.peers))
	var done sync.WaitGroup

	for i, p := range px.peers {
		// skip itself
		if p == "" || i == px.me {
			continue
		}

		done.Add(1)
		go func(index int, peer string) {
			defer done.Done()

			call(peer, "Paxos.Heartbeat", &HbReq, &HbResponses[index])
		}(i, p)
	}

	done.Wait()

	for _, reply := range HbResponses {
		// Network partitions are deteceted if a peer becomes alive
		if reply.Is_alive && px.lives[reply.Id] == false {
			PPrintf("S%d: peer %d is alive\n", px.me, reply.Id)
			px.lives[reply.Id] = true
			// It should only pick one peer to propage the information instead of all?
			go px.propagate()
		} else {
			px.lives[reply.Id] = false
		}
	}
}

// server operations (acceptor)
func (px *Paxos) Prepare(args *PrepareArgs, reply *PrepareReply) error {
	if args.Pn == 0 {
		FPrintf("[S%d] reply DoneSeq %v\n", px.me, px.DoneSeq)
		reply.DoneSeq = px.DoneSeq
		reply.Ok = true
		return nil
	}

	if args.Pn > px.acceptor.Pn {
		// if a value has been decided or rejected, it will reject any prepare request.
		fate, v := px.Status(args.Seq)
		if fate == Decided || fate == Forgotten {
			reply.Ok = false
			reply.AVal = v

			px.mu.Lock()
			reply.Pn = px.agreements[args.Seq].n
			px.mu.Unlock()

			DPrintf("S%d: acceptor %x, prepare_reject(n: %x, v: %v)\n",
				px.me, px.acceptor.Pn, args.Pn, v)
		} else {
			px.acceptor.Pn = args.Pn
			reply.Ok = true
			reply.Pn = args.Pn
			reply.An = px.acceptor.An
			reply.AVal = px.acceptor.Aval

			DPrintf("S%d: acceptor %x, prepare_ok(n: %x)\n", px.me, px.acceptor.Pn, args.Pn)
		}
	} else {
		// Any proposal number that is less than highest prepare seen will be rejected. Return this
		// value so that the proposer can update its Pn.
		reply.Pn = px.acceptor.Pn
		reply.Ok = false
		DPrintf("S%d: acceptor %x, prepare_reject(n: %x)\n", px.me, px.acceptor.Pn, args.Pn)
	}

	return nil
}

func (px *Paxos) Propagate(args *PropagateArgs, reply *PropagateReply) error {
	if reply.Decisions == nil {
		reply.Decisions = make(map[int]bool)
	}

	px.mu.Lock()
	for _, seq := range args.Decisions {
		fate := px.agreements[seq].fate
		if !(fate == Decided || fate == Forgotten) {
			reply.Decisions[seq] = true
		}
	}
	px.mu.Unlock()
	return nil
}

func (px *Paxos) Accept(args *AcceptArgs, reply *AcceptReply) error {
	// set min for every peer in this group
	if args.An == 0 {
		DPrintf("S%d: set MinSeq %d -> %d\n", px.me, px.MinSeq, args.MinSeq)
		px.MinSeq = args.MinSeq
		FPrintf("[S%d] forgetting < %d\n", px.me, px.MinSeq+1)
		px.forget(args.MinSeq + 1)
		reply.Ok = true
		return nil
	}

	if args.An >= px.acceptor.Pn {
		px.acceptor.Pn = args.An
		px.acceptor.An = args.An
		px.acceptor.Aval = args.AVal
		reply.Ok = true
		reply.An = args.An
		DPrintf("S%d: acceptor %x, accept_ok(n: %x, v: %v)\n",
			px.me, px.acceptor.Pn, args.An, args.AVal)
	} else {
		reply.Ok = false
		DPrintf("S%d: acceptor %x, accept_reject(n: %x, v: %v)\n",
			px.me, px.acceptor.Pn, args.An, args.AVal)

	}

	return nil
}

func (px *Paxos) Decide(args *DecideArgs, reply *DecideReply) error {
	if args.Seq > px.MaxSeq {
		px.MaxSeq = args.Seq
	}

	px.mu.Lock()
	fate := px.agreements[args.Seq].fate
	if !(fate == Decided || fate == Forgotten) {
		px.agreements[args.Seq] = Agreement{n: args.Dn, v: args.DVal, fate: Decided}
		px.decisions = append(px.decisions, args.Seq)
		PPrintf("S%d: decided[%d](n: %x, v: %v)\n", px.me, args.Seq, args.Dn, args.DVal)
	}
	px.mu.Unlock()
	return nil
}

func (px *Paxos) Heartbeat(args *HeartbeatArgs, reply *HeartbeatReply) error {
	reply.Is_alive = true
	reply.Id = px.me
	return nil
}

// A proposal number n = |timestamp|server_id|. A timestamp should be golobally increasing
func getEpoch(i int, counter int64) int64 {
	timestamp := time.Now().UnixNano()
	return (timestamp+counter)<<8 | int64(i)
}

// the application wants paxos to start agreement on
// instance seq, with proposed value v.
// Start() returns right away; the application will
// call Status() to find out if/when agreement
// is reached.
// seq is the instance number to be agreed on. It is not the proposal number
func (px *Paxos) Start(seq int, v interface{}) {
	go func() {
		for {
			// stop when it is timed out or the px peer is dead?
			if px.isdead() {
				break
			}

			// generate a proposal number n which is unique and higher than any n seen so far
			fate, _ := px.Status(seq)
			// If an instance is already decided, fail any proposal with that instance. The Forgotten state
			// is decided but the value is no longer kept.
			if fate == Decided || fate == Forgotten {
				px.mu.Lock()
				DPrintf("S%d: instance seq: %d v: %v already decided at n' %v\n",
					px.me, seq, v, px.agreements[seq].n)
				px.mu.Unlock()
				break
			}

			px.mu.Lock()
			n := getEpoch(px.me, px.proposer.counter)
			px.proposer.Pn = n
			px.proposer.counter += 1
			px.agreements[seq] = Agreement{n: n, v: v, fate: Pending}
			px.mu.Unlock()

			DPrintf("S%d: Starting agreement n: %x on instance %d with value %v\n",
				px.me, n, seq, v)
			if pn, pval := px.prepare(n, seq, v); pval != nil {
				accept_ok := px.accept(pn, seq, pval)
				if accept_ok {
					px.decide(pn, seq, pval)
				} else {
					DPrintf("S%d: accept(n: %x, seq: %d, v: %v) failed\n", px.me, pn, seq, pval)
				}
			} else {
				DPrintf("S%d: prepare(n: %x) failed\n", px.me, seq)
			}

			time.Sleep(ReqTimeout)
		}
	}()
}

// Forgetting is setting the value to nil and changing the state to forgotten. It is not about
// deleting the whole instance.
func (px *Paxos) forget(MinSeq int) {
	px.mu.Lock()
	for k := range px.agreements {
		if k <= MinSeq {
			n := px.agreements[k].n
			px.agreements[k] = Agreement{n: n, v: nil, fate: Forgotten}
		}

		if k == 0 {
			FPrintf("S%d: state %v\n", px.me, px.agreements[k].fate)
		}
	}
	px.mu.Unlock()
}

// the application on this machine is done with
// all instances <= seq.
//
// see the comments for Min() for more explanation.
// applications no longer need the instances <= seq. Why it is less than seq is not the point.
func (px *Paxos) Done(seq int) {
	// Your code here.
	if seq > px.DoneSeq {
		px.DoneSeq = seq
	}

	// Find instances that are < seq
	MinSeq := px.Min()
	FPrintf("S%d deleting: < %d\n", px.me, MinSeq)
	px.forget(MinSeq)
}

// the application wants to know the
// highest instance sequence known to
// this peer.
func (px *Paxos) Max() int {
	// Your code here.
	return px.MaxSeq
}

// Min() should return one more than the minimum among z_i,
// where z_i is the highest number ever passed
// to Done() on peer i. A peer's z_i is -1 if it has
// never called Done().
//
// Paxos is required to have forgotten all information
// about any instances it knows that are < Min().
// The point is to free up memory in long-running
// Paxos-based servers.
//
// Paxos peers need to exchange their highest Done()
// arguments in order to implement Min(). These
// exchanges can be piggybacked on ordinary Paxos
// agreement protocol messages, so it is OK if one
// peer's Min does not reflect another Peer's Done()
// until after the next instance is agreed to.
//
// The fact that Min() is defined as a minimum over
// *all* Paxos peers means that Min() cannot increase until
// all peers have been heard from. So if a peer is dead
// or unreachable, other peers' Min()s will not increase
// even if all reachable peers call Done. The reason for
// this is that when the unreachable peer comes back to
// life, it will need to catch up on instances that it
// missed -- the other peers therefore cannot forget these
// instances.
func (px *Paxos) Min() int {
	// To find the minimal of all peers' DoneSeq, use prepare path to find the value of MinSeq and
	// accept path to propagate the value to all peers.
	// When the proposal number n is 0, the request is to find the MinSeq of the group. N in normal
	// cases of agreement is always greater than 0.
	if pn, _ := px.prepare(0, 0, nil); pn == 0 {
		// The acceptors can set the MinSeq or not. If it's not set, wait for the next round.
		px.accept(0, 0, nil)
	}

	return px.MinSeq + 1
}

// the application wants to know whether this
// peer thinks an instance has been decided,
// and if so what the agreed value is. Status()
// should just inspect the local peer state;
// it should not contact other Paxos peers.
func (px *Paxos) Status(seq int) (Fate, interface{}) {
	// Your code here.
	px.mu.Lock()
	fate, v := px.agreements[seq].fate, px.agreements[seq].v
	FPrintf("S%d: Checking status of instance %d state %x\n",
		px.me, seq, px.agreements[seq].fate)
	px.mu.Unlock()
	return fate, v
}

// tell the peer to shut itself down.
// for testing.
// please do not change these two functions.
func (px *Paxos) Kill() {
	atomic.StoreInt32(&px.dead, 1)
	if px.l != nil {
		px.l.Close()
	}
}

// has this peer been asked to shut down?
func (px *Paxos) isdead() bool {
	return atomic.LoadInt32(&px.dead) != 0
}

// please do not change these two functions.
func (px *Paxos) setunreliable(what bool) {
	if what {
		atomic.StoreInt32(&px.unreliable, 1)
	} else {
		atomic.StoreInt32(&px.unreliable, 0)
	}
}

func (px *Paxos) isunreliable() bool {
	return atomic.LoadInt32(&px.unreliable) != 0
}

// the application wants to create a paxos peer.
// the ports of all the paxos peers (including this one)
// are in peers[]. this server's port is peers[me].
func Make(peers []string, me int, rpcs *rpc.Server) *Paxos {
	px := &Paxos{}
	px.peers = peers
	px.me = me

	// Your initialization code here.
	agreements := make(map[int]Agreement)
	px.agreements = agreements
	lives := make(map[int]bool)
	px.lives = lives
	px.nr = len(peers)
	px.maj = majority(px.nr)
	// The name of the peer is defined by the test framework which contains the socket paths it
	// expects to use for communication.
	//	peers[me] = "S" + strconv.Itoa(me)
	px.MaxSeq = -1
	px.DoneSeq = -1 // z_i is -1
	px.MinSeq = -1

	if rpcs != nil {
		// caller will create socket &c
		rpcs.Register(px)
	} else {
		rpcs = rpc.NewServer()
		rpcs.Register(px)

		// prepare to receive connections from clients.
		// change "unix" to "tcp" to use over a network.
		os.Remove(peers[me]) // only needed for "unix"
		l, e := net.Listen("unix", peers[me])
		if e != nil {
			log.Fatal("listen error: ", e)
		}
		px.l = l

		// please do not change any of the following code,
		// or do anything to subvert it.

		// create a thread to accept RPC connections
		go func() {
			for px.isdead() == false {
				conn, err := px.l.Accept()
				if err == nil && px.isdead() == false {
					if px.isunreliable() && (rand.Int63()%1000) < 100 {
						// discard the request.
						conn.Close()
					} else if px.isunreliable() && (rand.Int63()%1000) < 200 {
						// process the request but force discard of reply.
						c1 := conn.(*net.UnixConn)
						f, _ := c1.File()
						err := syscall.Shutdown(int(f.Fd()), syscall.SHUT_WR)
						if err != nil {
							fmt.Printf("shutdown: %v\n", err)
						}
						atomic.AddInt32(&px.rpcCount, 1)
						go rpcs.ServeConn(conn)
					} else {
						atomic.AddInt32(&px.rpcCount, 1)
						go rpcs.ServeConn(conn)
					}
				} else if err == nil {
					conn.Close()
				}
				if err != nil && px.isdead() == false {
					fmt.Printf("Paxos(%v) accept: %v\n", me, err.Error())
				}
			}
		}()
	}

	// heartbeat to find the peers that are alive
	go func() {
		for {
			if px.isdead() {
				break
			}
			px.heartbeat()
			time.Sleep(HeartbeatPeriod)
		}
	}()

	return px
}
