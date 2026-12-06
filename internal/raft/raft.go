package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

var ErrNotLeader = errors.New("not the leader")

var ErrLeaderLost = errors.New("leader lost quorum before the entry committed")
var ErrLeaderTimeout = errors.New("timed out waiting for the entry to commit")

type PeerSpec struct {
	Index int    `json:"index"`
	URL   string `json:"url,omitempty"`
}

type MembershipCommand struct {
	Version uint16   `json:"version"`
	Kind    uint8    `json:"kind"`
	Spec    PeerSpec `json:"spec"`
	Voters  []bool   `json:"voters,omitempty"`
}

const membershipMagic = "mq-raft-membership:"

const (
	MemberAddNode     = uint8(1)
	MemberRemoveNode  = uint8(2)
	MemberPromoteNode = uint8(3)
	MemberJointConfig = uint8(4) // propose joint config (old + new voters)
	MemberNewConfig   = uint8(5) // commit new config after joint phase
)

func encodeMembershipCommand(cmd MembershipCommand) []byte {
	payload, _ := json.Marshal(cmd)
	out := make([]byte, 0, len(membershipMagic)+len(payload))
	out = append(out, membershipMagic...)
	out = append(out, payload...)
	return out
}

func decodeMembershipCommand(data []byte) (*MembershipCommand, bool) {
	if len(data) < len(membershipMagic) || string(data[:len(membershipMagic)]) != membershipMagic {
		return nil, false
	}
	var out MembershipCommand
	if err := json.Unmarshal(data[len(membershipMagic):], &out); err != nil {
		return nil, false
	}
	if out.Version != 1 {
		return nil, false
	}
	return &out, true
}

type Entry struct {
	Term    uint64
	Command []byte
}

type PreVoteArgs struct {
	Term         uint64
	CandidateID  int
	LastLogIndex uint64
	LastLogTerm  uint64
}

type PreVoteReply struct {
	Term        uint64
	VoteGranted bool
}

type RequestVoteArgs struct {
	Term         uint64
	CandidateID  int
	LastLogIndex uint64
	LastLogTerm  uint64
}

type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

type InstallSnapshotArgs struct {
	Term              uint64
	LeaderID          int
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Data              []byte
}

type InstallSnapshotReply struct {
	Term uint64
}

type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     int
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
}

type AppendEntriesReply struct {
	Term         uint64
	Success      bool
	MatchIndex   uint64
	LastLogIndex uint64
}

type Peer interface {
	PreVote(args PreVoteArgs) PreVoteReply
	RequestVote(args RequestVoteArgs) RequestVoteReply
	AppendEntries(args AppendEntriesArgs) AppendEntriesReply
	InstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply
	PeerURL() string
}

type FSM interface {
	Apply([]byte) error
	Snapshot() ([]byte, error)
	InstallSnapshot(data []byte, lastIncludedIndex uint64, lastIncludedTerm uint64) error
}

type Storage interface {
	LoadMeta() (uint64, int, error)
	SaveMeta(term uint64, votedFor int) error
	Load() ([]Entry, error)
	Append(entry Entry, index uint64) error
	TruncateFrom(index uint64) error
	TruncatePrefix(count uint64) error
	LoadSnapshot() (*SnapshotRecord, error)
	WriteSnapshot(record SnapshotRecord) error
	LoadMembershipSnap() (*MembershipSnap, error)
	WriteMembershipSnap(snap MembershipSnap) error
	Close() error
}

type Config struct {
	Self             int
	Storage          Storage
	Tick             time.Duration
	ElectionMinTicks uint64
	ElectionMaxTicks uint64
	HeartbeatTicks   uint64
	Random           *rand.Rand

	SnapshotThreshold uint64
	Learner           bool
	PeerFactory       func(PeerSpec) (Peer, error)
}

type Node struct {
	cfg     Config
	peers   []Peer
	fsm     FSM
	started bool
	storage Storage

	mu            sync.Mutex
	log           []Entry
	snapshotIndex uint64
	snapshotTerm  uint64
	snapshotData  []byte
	term          uint64
	votedFor      int
	role          Role
	commitIndex   uint64
	lastApplied   uint64
	nextIndex     []uint64
	matchIndex    []uint64

	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once

	voter             []bool
	leaderID          int
	membershipPending bool
	preVoteGranted    int
	configVersion     uint64
	jointConfig       bool
	jointVoters       []bool

	fatalErr    error
	ticks       uint64
	electionAt  uint64
	heartbeatAt uint64
}

func New(cfg Config, peers []Peer, fsm FSM) (*Node, error) {
	if cfg.Storage == nil {
		return nil, errors.New("raft storage is required")
	}
	if cfg.Self < 0 || cfg.Self >= len(peers) {
		return nil, fmt.Errorf("raft self index %d is outside the peer list", cfg.Self)
	}
	if peers[cfg.Self] != nil {
		return nil, errors.New("raft self must not have a peer endpoint")
	}
	if fsm == nil {
		return nil, errors.New("raft FSM is required")
	}
	if cfg.ElectionMinTicks == 0 {
		cfg.ElectionMinTicks = 10
	}
	if cfg.ElectionMaxTicks == 0 {
		cfg.ElectionMaxTicks = cfg.ElectionMinTicks * 2
	}
	if cfg.HeartbeatTicks == 0 {
		cfg.HeartbeatTicks = 1
	}
	if cfg.Tick == 0 {
		cfg.Tick = 10 * time.Millisecond
	}
	if cfg.Random == nil {
		cfg.Random = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	term, votedFor, err := cfg.Storage.LoadMeta()
	if err != nil {
		return nil, err
	}
	entries, err := cfg.Storage.Load()
	if err != nil {
		return nil, err
	}
	n := &Node{
		cfg:            cfg,
		peers:          peers,
		fsm:            fsm,
		storage:        cfg.Storage,
		term:           term,
		votedFor:       votedFor,
		log:            entries,
		nextIndex:      make([]uint64, len(peers)),
		matchIndex:     make([]uint64, len(peers)),
		voter:          make([]bool, len(peers)),
		stop:           make(chan struct{}),
		done:           make(chan struct{}),
		heartbeatAt:    0,
		leaderID:       -1,
		preVoteGranted: -1,
	}
	n.voter = make([]bool, len(peers))
	for i := range n.voter {
		n.voter[i] = true
	}
	if cfg.Learner {
		n.voter[cfg.Self] = false
	}
	n.configVersion = 1
	n.jointConfig = false
	n.jointVoters = make([]bool, len(n.voter))
	copy(n.jointVoters, n.voter)
	n.loadMembershipLocked()
	n.loadSnapshotLocked()
	n.resetElectionDeadlineLocked()
	return n, nil
}

func (n *Node) loadMembershipLocked() {
	memberSnap, err := n.storage.LoadMembershipSnap()
	if err != nil || memberSnap == nil || len(memberSnap.Peers) == 0 {
		return
	}
	peers := make([]Peer, len(memberSnap.Peers))
	voter := make([]bool, len(memberSnap.Peers))
	jointVoters := make([]bool, len(memberSnap.Peers))
	for i := range memberSnap.Peers {
		voter[i] = i < len(memberSnap.Voter) && memberSnap.Voter[i]
		jointVoters[i] = i < len(memberSnap.JointVoters) && memberSnap.JointVoters[i]
		if i == n.cfg.Self || memberSnap.Peers[i].URL == "" {
			continue
		}
		if n.cfg.PeerFactory == nil {
			continue
		}
		peer, err := n.cfg.PeerFactory(memberSnap.Peers[i])
		if err == nil && peer != nil {
			peers[i] = peer
		}
	}
	n.peers = peers
	n.voter = voter
	n.jointVoters = jointVoters
	n.jointConfig = memberSnap.JointConfig
	if memberSnap.ConfigVersion > 0 {
		n.configVersion = memberSnap.ConfigVersion
	}
	n.nextIndex = make([]uint64, len(peers))
	n.matchIndex = make([]uint64, len(peers))
	for i, peer := range n.peers {
		if peer == nil || i == n.cfg.Self {
			continue
		}
		n.nextIndex[i] = n.lastIndexLocked() + 1
	}
}

func (n *Node) loadSnapshotLocked() {
	snapshot, err := n.storage.LoadSnapshot()
	if err != nil || snapshot == nil {
		return
	}
	n.snapshotIndex = snapshot.Index
	n.snapshotTerm = snapshot.Term
	n.snapshotData = snapshot.Data
	n.commitIndex = snapshot.Index
	n.lastApplied = snapshot.Index
	if err := n.fsm.InstallSnapshot(snapshot.Data, snapshot.Index, snapshot.Term); err != nil {
		n.haltLocked(err)
		return
	}
	for i := range n.peers {
		if n.peers[i] == nil || i == n.cfg.Self {
			continue
		}
		n.nextIndex[i] = snapshot.Index + 1
	}
}

func (n *Node) Start() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.started {
		return nil
	}
	n.started = true
	go n.run()
	return nil
}

func (n *Node) run() {
	defer close(n.done)
	ticker := time.NewTicker(n.cfg.Tick)
	defer ticker.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-ticker.C:
			n.Tick()

		}
	}
}

func (n *Node) Close() {
	n.stopOnce.Do(func() {
		n.mu.Lock()
		started := n.started
		n.mu.Unlock()
		if started {
			close(n.stop)
			<-n.done
		}
		n.mu.Lock()
		_ = n.storage.Close()
		n.mu.Unlock()
	})
}

func (n *Node) haltLocked(err error) {
	if n.fatalErr == nil {
		n.fatalErr = err
	}
}

var ErrFatal = errors.New("raft node halted after a fatal error")

func (n *Node) FatalErr() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.fatalErr
}

func (n *Node) Tick() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.fatalErr != nil {
		return
	}
	n.ticks++
	switch n.role {
	case Leader:
		if n.ticks >= n.heartbeatAt {
			n.heartbeatAt = n.ticks + n.cfg.HeartbeatTicks
			n.broadcastAppendEntriesLocked()
		}
	default:
		if n.ticks >= n.electionAt {
			n.startElectionLocked()
		}
	}
	n.applyCommittedLocked()
}

func (n *Node) resetElectionDeadlineLocked() {
	span := n.cfg.ElectionMaxTicks - n.cfg.ElectionMinTicks + 1
	if span == 0 {
		span = 1
	}
	n.electionAt = n.ticks + n.cfg.ElectionMinTicks + uint64(n.cfg.Random.Int63n(int64(span)))
}

func (n *Node) stepdownLocked(term uint64) {
	if term > n.term {
		if err := n.storage.SaveMeta(term, -1); err != nil {
			n.haltLocked(err)
			return
		}
		n.term = term
		n.votedFor = -1
	}
	n.role = Follower
	n.preVoteGranted = -1
	n.resetElectionDeadlineLocked()
}

func (n *Node) lastIndexLocked() uint64 {
	return n.snapshotIndex + uint64(len(n.log))
}

func (n *Node) lastTermLocked() uint64 {
	if len(n.log) == 0 {
		return 0
	}
	return n.log[len(n.log)-1].Term
}

func (n *Node) logTermAtLocked(index uint64) uint64 {
	if index == 0 {
		return 0
	}
	if index == n.snapshotIndex {
		return n.snapshotTerm
	}
	if index > n.snapshotIndex && index <= n.lastIndexLocked() {
		return n.log[index-n.snapshotIndex-1].Term
	}
	return 0
}

func (n *Node) entryAtLocked(index uint64) (Entry, bool) {
	if index == 0 || index <= n.snapshotIndex {
		return Entry{}, false
	}
	pos := index - n.snapshotIndex - 1
	if pos >= uint64(len(n.log)) {
		return Entry{}, false
	}
	return n.log[pos], true
}

func min(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}

func (n *Node) quorum() uint64 {
	if n.jointConfig {
		// Joint consensus: need majority of old voters AND majority of new voters.
		oldVoters := 0
		newVoters := 0
		for i := 0; i < len(n.voter) && i < len(n.jointVoters); i++ {
			if i >= len(n.peers) {
				break
			}
			if n.voter[i] {
				oldVoters++
			}
			if n.jointVoters[i] {
				newVoters++
			}
		}
		return uint64(oldVoters/2+1) + uint64(newVoters/2+1)
	}
	voters := 0
	for i, voting := range n.voter {
		if i >= len(n.peers) {
			break
		}
		if voting {
			voters++
		}
	}
	return uint64(voters/2 + 1)
}

func (n *Node) RequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.fatalErr != nil {
		return RequestVoteReply{}
	}
	if args.Term > n.term {
		if err := n.storage.SaveMeta(args.Term, -1); err != nil {
			n.haltLocked(err)
			return RequestVoteReply{}
		}
		n.stepdownLocked(args.Term)
	}
	if args.Term < n.term {
		return RequestVoteReply{Term: n.term, VoteGranted: false}
	}
	if n.cfg.Self < len(n.voter) && !n.voter[n.cfg.Self] {
		return RequestVoteReply{Term: n.term, VoteGranted: false}
	}
	if args.CandidateID < len(n.voter) && !n.voter[args.CandidateID] {
		return RequestVoteReply{Term: n.term, VoteGranted: false}
	}
	upToDate := args.LastLogTerm > n.lastTermLocked() || (args.LastLogTerm == n.lastTermLocked() && args.LastLogIndex >= n.lastIndexLocked())
	if (n.votedFor == -1 || n.votedFor == args.CandidateID) && upToDate {
		if err := n.storage.SaveMeta(n.term, args.CandidateID); err != nil {
			n.haltLocked(err)
			return RequestVoteReply{}
		}
		n.votedFor = args.CandidateID
		n.resetElectionDeadlineLocked()
		return RequestVoteReply{Term: n.term, VoteGranted: true}
	}
	return RequestVoteReply{Term: n.term, VoteGranted: false}
}

func (n *Node) PreVote(args PreVoteArgs) PreVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.fatalErr != nil {
		return PreVoteReply{}
	}
	if args.Term > n.term {
		return PreVoteReply{Term: n.term, VoteGranted: false}
	}
	if args.Term < n.term {
		return PreVoteReply{Term: n.term, VoteGranted: false}
	}
	if n.cfg.Self < len(n.voter) && !n.voter[n.cfg.Self] {
		return PreVoteReply{Term: n.term, VoteGranted: false}
	}
	if args.CandidateID < len(n.voter) && !n.voter[args.CandidateID] {
		return PreVoteReply{Term: n.term, VoteGranted: false}
	}
	upToDate := args.LastLogTerm > n.lastTermLocked() || (args.LastLogTerm == n.lastTermLocked() && args.LastLogIndex >= n.lastIndexLocked())
	if n.preVoteGranted == args.CandidateID || (n.preVoteGranted == -1 && upToDate) {
		n.preVoteGranted = args.CandidateID
		return PreVoteReply{Term: n.term, VoteGranted: true}
	}
	return PreVoteReply{Term: n.term, VoteGranted: false}
}

func (n *Node) AppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.fatalErr != nil {
		return AppendEntriesReply{}
	}
	if args.Term < n.term {
		return AppendEntriesReply{Term: n.term, Success: false, LastLogIndex: n.lastIndexLocked()}
	}
	n.role = Follower
	if args.Term > n.term {
		if err := n.storage.SaveMeta(args.Term, -1); err != nil {
			n.haltLocked(err)
			return AppendEntriesReply{}
		}
		n.term = args.Term
	}
	n.leaderID = args.LeaderID
	n.resetElectionDeadlineLocked()
	prevIdx, prevTerm := args.PrevLogIndex, args.PrevLogTerm
	if prevIdx > n.lastIndexLocked() {
		return AppendEntriesReply{Term: n.term, Success: false, LastLogIndex: n.lastIndexLocked()}
	}
	if prevIdx > 0 && n.logTermAtLocked(prevIdx) != prevTerm {
		if prevIdx <= n.commitIndex {
			n.haltLocked(errors.New("leader wants to overwrite a committed entry"))
			return AppendEntriesReply{}
		}
		if err := n.truncateFromLocked(prevIdx); err != nil {
			n.haltLocked(err)
			return AppendEntriesReply{}
		}
		return AppendEntriesReply{Term: n.term, Success: false, LastLogIndex: n.lastIndexLocked()}
	}
	for offset, entry := range args.Entries {
		idx := prevIdx + 1 + uint64(offset)
		if idx <= n.lastIndexLocked() {
			if n.logTermAtLocked(idx) != entry.Term {
				if idx <= n.commitIndex {
					n.haltLocked(errors.New("leader wants to overwrite a committed entry"))
					return AppendEntriesReply{}
				}
				if err := n.truncateFromLocked(idx); err != nil {
					n.haltLocked(err)
					return AppendEntriesReply{}
				}
				if err := n.appendEntryLocked(entry); err != nil {
					n.haltLocked(err)
					return AppendEntriesReply{}
				}
			}
			continue
		}
		if err := n.appendEntryLocked(entry); err != nil {
			n.haltLocked(err)
			return AppendEntriesReply{}
		}
	}
	if args.LeaderCommit > n.commitIndex {
		n.commitIndex = args.LeaderCommit
		if n.commitIndex > n.lastIndexLocked() {
			n.commitIndex = n.lastIndexLocked()
		}
	}
	n.applyCommittedLocked()
	return AppendEntriesReply{Term: n.term, Success: true, MatchIndex: prevIdx + uint64(len(args.Entries))}
}

func (n *Node) sendSnapshotLocked(i int, peer Peer) {
	if n.snapshotIndex == 0 {
		return
	}
	n.mu.Unlock()
	args := InstallSnapshotArgs{
		Term:              n.term,
		LeaderID:          n.cfg.Self,
		LastIncludedIndex: n.snapshotIndex,
		LastIncludedTerm:  n.snapshotTerm,
		Data:              append([]byte(nil), n.snapshotData...),
	}
	reply := peer.InstallSnapshot(args)
	n.mu.Lock()
	if reply.Term > n.term {
		n.stepdownLocked(reply.Term)
		return
	}
	n.matchIndex[i] = n.snapshotIndex
	n.nextIndex[i] = n.snapshotIndex + 1
}

func (n *Node) broadcastAppendEntriesLocked() {
	if n.role != Leader {
		return
	}
	singleVoter := true
	for i, peer := range n.peers {
		if peer != nil && i != n.cfg.Self {
			singleVoter = false
			break
		}
	}
	if singleVoter {
		if last := n.lastIndexLocked(); last > n.commitIndex {
			n.commitIndex = last
			n.applyCommittedLocked()
		}
		return
	}
	argsList := make([]AppendEntriesArgs, len(n.peers))
	for i, peer := range n.peers {
		if peer == nil || i == n.cfg.Self {
			continue
		}
		next := n.nextIndex[i]
		if next == 0 {
			next = n.lastIndexLocked() + 1
		}
		if next <= n.snapshotIndex && n.snapshotIndex > 0 {
			n.sendSnapshotLocked(i, peer)
			continue
		}
		prev := next - 1
		prevTerm := n.logTermAtLocked(prev)
		var entries []Entry
		if next-1 < n.lastIndexLocked() {
			last := n.lastIndexLocked()
			if last-(next-1) > 64 {
				last = next - 1 + 64
			}
			start := next - n.snapshotIndex - 1
			end := last - n.snapshotIndex
			entries = append([]Entry(nil), n.log[start:end]...)
		}
		argsList[i] = AppendEntriesArgs{
			Term:         n.term,
			LeaderID:     n.cfg.Self,
			PrevLogIndex: prev,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: n.commitIndex,
		}
	}
	peerSnapshot := append([]Peer(nil), n.peers...)
	n.mu.Unlock()
	type result struct {
		index int
		reply AppendEntriesReply
	}
	results := make(chan result, len(peerSnapshot))
	active := 0
	for i, peer := range peerSnapshot {
		if peer == nil || i == n.cfg.Self {
			continue
		}
		active++
		go func(index int, peer Peer, args AppendEntriesArgs) {
			defer func() {
				if r := recover(); r != nil {
					results <- result{index: index, reply: AppendEntriesReply{Term: args.Term, Success: false}}
				}
			}()
			results <- result{index: index, reply: peer.AppendEntries(args)}
		}(i, peer, argsList[i])
	}
	for received := 0; received < active; received++ {
		got := <-results
		i := got.index
		args := argsList[i]
		n.mu.Lock()
		if got.reply.Term > n.term {
			n.stepdownLocked(got.reply.Term)
			n.mu.Unlock()
			continue
		}
		if !got.reply.Success {
			next := min(n.nextIndex[i], got.reply.LastLogIndex+1)
			if next == 0 {
				next = 1
			}
			n.nextIndex[i] = next
			n.matchIndex[i] = 0
			n.mu.Unlock()
			continue
		}
		n.matchIndex[i] = args.PrevLogIndex + uint64(len(args.Entries))
		n.nextIndex[i] = n.matchIndex[i] + 1
		advanced := false
		c := n.lastIndexLocked()
		v := n.commitIndex
		for ; c > v; c-- {
			if n.logTermAtLocked(c) != n.term {
				continue
			}
			if n.jointConfig {
				// Joint consensus: need majority of old voters AND majority of new voters.
				oldMatch := uint64(0)
				newMatch := uint64(0)
				if n.cfg.Self < len(n.voter) && n.voter[n.cfg.Self] {
					oldMatch++
				}
				if n.cfg.Self < len(n.jointVoters) && n.jointVoters[n.cfg.Self] {
					newMatch++
				}
				for j, otherPeer := range n.peers {
					if otherPeer == nil || j == n.cfg.Self {
						continue
					}
					if n.matchIndex[j] < c {
						continue
					}
					if j < len(n.voter) && n.voter[j] {
						oldMatch++
					}
					if j < len(n.jointVoters) && n.jointVoters[j] {
						newMatch++
					}
				}
				oldVoters := 0
				newVoters := 0
				for i := 0; i < len(n.peers); i++ {
					if i < len(n.voter) && n.voter[i] {
						oldVoters++
					}
					if i < len(n.jointVoters) && n.jointVoters[i] {
						newVoters++
					}
				}
				if oldMatch >= uint64(oldVoters/2+1) && newMatch >= uint64(newVoters/2+1) {
					v = c
					advanced = true
					break
				}
			} else {
				matchCount := uint64(1)
				for j, otherPeer := range n.peers {
					if otherPeer == nil || j == n.cfg.Self {
						continue
					}
					if j < len(n.voter) && !n.voter[j] {
						continue
					}
					if n.matchIndex[j] >= c {
						matchCount++
					}
				}
				if matchCount >= n.quorum() {
					v = c
					advanced = true
					break
				}
			}
		}
		if advanced {
			n.commitIndex = v
		}
		n.applyCommittedLocked()
		n.mu.Unlock()
	}
	n.mu.Lock()
}

func (n *Node) startElectionLocked() {
	if !n.voter[n.cfg.Self] {
		n.resetElectionDeadlineLocked()
		return
	}
	n.term++
	if err := n.storage.SaveMeta(n.term, -1); err != nil {
		n.haltLocked(err)
		return
	}
	n.votedFor = -1
	n.role = Candidate
	n.preVoteGranted = -1
	n.resetElectionDeadlineLocked()

	// Phase 1: Pre-vote. Probe whether this candidate could win an election
	// without disrupting the cluster (no state changes on voters).
	preVoteArgs := PreVoteArgs{
		Term:         n.term,
		CandidateID:  n.cfg.Self,
		LastLogIndex: n.lastIndexLocked(),
		LastLogTerm:  n.lastTermLocked(),
	}
	peerSnapshot := append([]Peer(nil), n.peers...)
	voterSnapshot := append([]bool(nil), n.voter...)
	n.mu.Unlock()
	preVotes := uint64(1) // self pre-vote
	preVoteWon := preVotes >= n.quorum()
	for i, peer := range peerSnapshot {
		if peer == nil || i == n.cfg.Self {
			continue
		}
		if i < len(voterSnapshot) && !voterSnapshot[i] {
			continue
		}
		reply := peer.PreVote(preVoteArgs)
		n.mu.Lock()
		if reply.Term > n.term {
			n.stepdownLocked(reply.Term)
			return
		}
		if n.role == Candidate && n.term == preVoteArgs.Term && reply.VoteGranted {
			preVotes++
			if preVotes >= n.quorum() {
				preVoteWon = true
				n.mu.Unlock()
				break
			}
		}
		n.mu.Unlock()
	}

	if !preVoteWon {
		n.mu.Lock()
		if n.role == Candidate && n.term == preVoteArgs.Term {
			n.stepdownLocked(n.term)
		}
		return
	}

	// Phase 2: Real RequestVote. Pre-vote succeeded, so proceed with the
	// actual election. Save votedFor to prevent double-voting in this term.
	n.mu.Lock()
	n.votedFor = n.cfg.Self
	if err := n.storage.SaveMeta(n.term, n.cfg.Self); err != nil {
		n.haltLocked(err)
		return
	}
	argsList := make([]RequestVoteArgs, len(n.peers))
	for i, peer := range n.peers {
		if peer == nil || i == n.cfg.Self {
			continue
		}
		if i < len(n.voter) && !n.voter[i] {
			continue
		}
		argsList[i] = RequestVoteArgs{
			Term:         n.term,
			CandidateID:  n.cfg.Self,
			LastLogIndex: n.lastIndexLocked(),
			LastLogTerm:  n.lastTermLocked(),
		}
	}
	peerSnapshot = append([]Peer(nil), n.peers...)
	voterSnapshot = append([]bool(nil), n.voter...)
	n.mu.Unlock()
	votes := uint64(1)
	for i, peer := range peerSnapshot {
		if peer == nil || i == n.cfg.Self {
			continue
		}
		if i < len(voterSnapshot) && !voterSnapshot[i] {
			continue
		}
		args := argsList[i]
		reply := peer.RequestVote(args)
		n.mu.Lock()
		if reply.Term > n.term {
			n.stepdownLocked(reply.Term)
			return
		}
		if n.role == Candidate && n.term == args.Term && reply.VoteGranted {
			votes++
			if votes >= n.quorum() {
				n.becomeLeaderLocked()
				return
			}
		}
		n.mu.Unlock()
	}
	n.mu.Lock()
	if n.role == Candidate && votes >= n.quorum() {
		n.becomeLeaderLocked() // ends with lock held via broadcastAppendEntriesLocked
	}
	// Lock is held on return; Tick()'s deferred unlock releases it.
}

func (n *Node) becomeLeaderLocked() {
	n.role = Leader
	n.leaderID = n.cfg.Self
	n.matchIndex = make([]uint64, len(n.peers))
	n.nextIndex = make([]uint64, len(n.peers))
	for i := range n.peers {
		if i == n.cfg.Self {
			continue
		}
		n.matchIndex[i] = 0
		n.nextIndex[i] = n.lastIndexLocked() + 1
	}
	noop := Entry{Term: n.term}
	if err := n.storage.Append(noop, uint64(len(n.log))+1); err != nil {
		n.haltLocked(err)
		return
	}
	n.log = append(n.log, noop)
	n.heartbeatAt = n.ticks
	n.broadcastAppendEntriesLocked()
}

func (n *Node) appendEntryLocked(entry Entry) error {
	if err := n.storage.Append(entry, uint64(len(n.log))+1); err != nil {
		return err
	}
	n.log = append(n.log, entry)
	return nil
}

func (n *Node) truncateFromLocked(index uint64) error {
	if index == 0 || index-1 >= uint64(len(n.log)) {
		return nil
	}
	if err := n.storage.TruncateFrom(index - 1); err != nil {
		return err
	}
	n.log = n.log[:index-1]
	return nil
}

func (n *Node) applyCommittedLocked() {
	for n.lastApplied < n.commitIndex {
		next := n.lastApplied + 1
		entry, ok := n.entryAtLocked(next)
		if !ok {
			return
		}
		if cmd, ok := decodeMembershipCommand(entry.Command); ok {
			n.applyMembershipLocked(*cmd)
			n.lastApplied = next
			n.membershipPending = false
			n.maybeSnapshotLocked()
			n.persistMembershipLocked()
			continue
		}
		if err := n.fsm.Apply(entry.Command); err != nil {
			n.haltLocked(err)
			return
		}
		n.lastApplied = next
		n.maybeSnapshotLocked()
	}
}

func (n *Node) applyMembershipLocked(cmd MembershipCommand) {
	switch cmd.Kind {
	case MemberAddNode:
		for len(n.peers) <= cmd.Spec.Index {
			n.peers = append(n.peers, nil)
			n.voter = append(n.voter, false)
			n.nextIndex = append(n.nextIndex, 0)
			n.matchIndex = append(n.matchIndex, 0)
		}
		if n.cfg.PeerFactory != nil && cmd.Spec.Index != n.cfg.Self {
			peer, err := n.cfg.PeerFactory(cmd.Spec)
			if err == nil && peer != nil {
				n.peers[cmd.Spec.Index] = peer
			}
		}
	case MemberRemoveNode:
		if cmd.Spec.Index == n.cfg.Self {
			n.haltLocked(errors.New("removed self from membership"))
			return
		}
		if cmd.Spec.Index < len(n.voter) {
			n.voter[cmd.Spec.Index] = false
			n.peers[cmd.Spec.Index] = nil
		}
	case MemberPromoteNode:
		if cmd.Spec.Index < len(n.voter) {
			n.voter[cmd.Spec.Index] = true
		}
	case MemberJointConfig:
		// Joint phase: add the new peer as a joint voter (both old and new
		// configs can vote during joint). The jointVoters snapshot captures
		// the new voter set.
		if cmd.Spec.Index == n.cfg.Self {
			n.haltLocked(errors.New("cannot add self as joint member"))
			return
		}
		for len(n.peers) <= cmd.Spec.Index {
			n.peers = append(n.peers, nil)
			n.voter = append(n.voter, false)
			n.nextIndex = append(n.nextIndex, 0)
			n.matchIndex = append(n.matchIndex, 0)
			n.jointVoters = append(n.jointVoters, false)
		}
		if n.cfg.PeerFactory != nil && cmd.Spec.Index != n.cfg.Self {
			peer, err := n.cfg.PeerFactory(cmd.Spec)
			if err == nil && peer != nil {
				n.peers[cmd.Spec.Index] = peer
			}
		}
		if cmd.Spec.Index < len(n.jointVoters) {
			n.jointVoters[cmd.Spec.Index] = true
		}
		if len(cmd.Voters) == len(n.peers) {
			copy(n.jointVoters, cmd.Voters)
		}
		n.jointConfig = true
		n.configVersion++
	case MemberNewConfig:
		// Commit joint config: transition to new voter set.
		if !n.jointConfig {
			n.haltLocked(errors.New("new config received without joint phase"))
			return
		}
		if len(cmd.Voters) == len(n.peers) {
			copy(n.voter, cmd.Voters)
		}
		n.jointConfig = false
		n.configVersion++
	}
}

func (n *Node) persistMembershipLocked() {
	specs := make([]PeerSpec, len(n.peers))
	for i, peer := range n.peers {
		specs[i] = PeerSpec{Index: i}
		if peer != nil {
			specs[i].URL = peer.PeerURL()
		}
	}
	v := make([]bool, len(n.voter))
	copy(v, n.voter)
	jv := make([]bool, len(n.jointVoters))
	copy(jv, n.jointVoters)
	_ = n.storage.WriteMembershipSnap(MembershipSnap{
		Peers:         specs,
		Voter:         v,
		JointVoters:   jv,
		JointConfig:   n.jointConfig,
		ConfigVersion: n.configVersion,
	})
}

func (n *Node) AddNode(spec PeerSpec) (uint64, error) {
	return n.proposeMembership(MemberAddNode, spec, nil)
}

func (n *Node) RemoveNode(spec PeerSpec) (uint64, error) {
	return n.proposeMembership(MemberRemoveNode, spec, nil)
}

func (n *Node) PromoteNode(spec PeerSpec) (uint64, error) {
	return n.proposeMembership(MemberPromoteNode, spec, nil)
}

// AddJointNode proposes a joint config that adds the given peer as a joint
// voter. Both the old and new configs must agree during the joint phase.
// After AddJointNode succeeds, call CommitNewConfig to finalize the change.
func (n *Node) AddJointNode(spec PeerSpec) (uint64, error) {
	return n.proposeMembership(MemberJointConfig, spec, nil)
}

// CommitNewConfig finalizes a joint config phase, transitioning to the new
// voter set recorded by the preceding AddJointNode calls.
func (n *Node) CommitNewConfig(spec PeerSpec) (uint64, error) {
	if !n.jointConfig {
		return 0, errors.New("not in joint config phase")
	}
	voters := make([]bool, len(n.jointVoters))
	copy(voters, n.jointVoters)
	return n.proposeMembership(MemberNewConfig, spec, voters)
}

func (n *Node) proposeMembership(kind uint8, spec PeerSpec, voters []bool) (uint64, error) {
	n.mu.Lock()
	if n.fatalErr != nil {
		n.mu.Unlock()
		return 0, ErrFatal
	}
	if n.role != Leader {
		n.mu.Unlock()
		return 0, ErrNotLeader
	}
	if n.membershipPending {
		n.mu.Unlock()
		return 0, errors.New("a membership change is already in flight")
	}
	// During joint config phase, only MemberNewConfig is allowed to commit
	// the transition. Single node changes must wait for joint to complete.
	if n.jointConfig && kind != MemberNewConfig {
		n.mu.Unlock()
		return 0, errors.New("membership change not allowed during joint config phase")
	}
	if !n.jointConfig && (kind == MemberJointConfig || kind == MemberNewConfig) {
		n.mu.Unlock()
		return 0, errors.New("joint config kinds can only be used during joint phase")
	}
	if spec.Index == 0 && spec.URL == "" && kind != MemberNewConfig {
		n.mu.Unlock()
		return 0, errors.New("add-node requires url")
	}
	if spec.Index == 0 && spec.URL != "" {
		spec.Index = len(n.peers)
	}
	for i := 0; i < len(n.peers); i++ {
		if spec.URL != "" && i != n.cfg.Self {
			if existing := n.peers[i]; existing != nil && existing.PeerURL() == spec.URL {
				n.mu.Unlock()
				return 0, errors.New("peer with that URL is already present")
			}
		}
	}
	cmd := MembershipCommand{Version: 1, Kind: kind, Spec: spec}
	if voters != nil {
		cmd.Voters = make([]bool, len(voters))
		copy(cmd.Voters, voters)
	}
	command := encodeMembershipCommand(cmd)
	entry := Entry{Term: n.term, Command: command}
	if err := n.storage.Append(entry, uint64(len(n.log))+1); err != nil {
		n.haltLocked(err)
		n.mu.Unlock()
		return 0, err
	}
	n.log = append(n.log, entry)
	target := uint64(len(n.log))
	n.membershipPending = true
	n.broadcastAppendEntriesLocked()
	n.mu.Unlock()
	deadline := time.Now().Add(10 * time.Second)
	for {
		n.mu.Lock()
		if n.fatalErr != nil {
			defer n.mu.Unlock()
			return 0, ErrFatal
		}
		if n.role != Leader {
			n.mu.Unlock()
			return 0, ErrLeaderLost
		}
		if n.lastApplied >= target {
			n.mu.Unlock()
			return uint64(spec.Index), nil
		}
		n.mu.Unlock()
		if time.Now().After(deadline) {
			return 0, ErrLeaderTimeout
		}
		time.Sleep(time.Millisecond)
	}
}

func (n *Node) MembershipMembers() ([]PeerSpec, []bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	specs := make([]PeerSpec, len(n.peers))
	for i, peer := range n.peers {
		specs[i] = PeerSpec{Index: i}
		if peer != nil {
			specs[i].URL = peer.PeerURL()
		}
	}
	voter := make([]bool, len(n.voter))
	copy(voter, n.voter)
	return specs, voter
}

func (n *Node) Propose(command []byte) (uint64, error) {
	n.mu.Lock()
	if n.fatalErr != nil {
		n.mu.Unlock()
		return 0, ErrFatal
	}
	if n.role != Leader {
		n.mu.Unlock()
		return 0, ErrNotLeader
	}
	entry := Entry{Term: n.term, Command: append([]byte(nil), command...)}
	if err := n.storage.Append(entry, uint64(len(n.log))+1); err != nil {
		n.haltLocked(err)
		n.mu.Unlock()
		return 0, err
	}
	n.log = append(n.log, entry)
	target := uint64(len(n.log))
	n.broadcastAppendEntriesLocked()
	n.mu.Unlock()
	deadline := time.Now().Add(5 * time.Second)
	for {
		n.mu.Lock()
		if n.fatalErr != nil {
			defer n.mu.Unlock()
			return 0, ErrFatal
		}
		if n.role != Leader {
			n.mu.Unlock()
			return 0, ErrLeaderLost
		}
		if n.lastApplied >= target {
			n.mu.Unlock()
			return target, nil
		}
		n.mu.Unlock()
		if time.Now().After(deadline) {
			return 0, ErrLeaderTimeout
		}
		time.Sleep(time.Millisecond)
	}
}

func (n *Node) InstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.fatalErr != nil {
		return InstallSnapshotReply{}
	}
	if args.Term < n.term {
		return InstallSnapshotReply{Term: n.term}
	}
	n.role = Follower
	if args.Term > n.term {
		if err := n.storage.SaveMeta(args.Term, -1); err != nil {
			n.haltLocked(err)
			return InstallSnapshotReply{}
		}
		n.term = args.Term
	}
	n.resetElectionDeadlineLocked()
	if args.LastIncludedIndex <= n.snapshotIndex {
		return InstallSnapshotReply{Term: n.term}
	}
	rec := SnapshotRecord{Index: args.LastIncludedIndex, Term: args.LastIncludedTerm, Data: append([]byte(nil), args.Data...)}
	if err := n.storage.WriteSnapshot(rec); err != nil {
		n.haltLocked(err)
		return InstallSnapshotReply{}
	}
	truncateCount := rec.Index - n.snapshotIndex
	if truncateCount > 0 {
		if err := n.storage.TruncatePrefix(truncateCount); err != nil {
			n.haltLocked(err)
			return InstallSnapshotReply{}
		}
		n.log = n.log[truncateCount:]
	}
	n.snapshotIndex = rec.Index
	n.snapshotTerm = rec.Term
	n.snapshotData = rec.Data
	n.commitIndex = rec.Index
	n.lastApplied = rec.Index
	for j := range n.peers {
		if j == n.cfg.Self {
			continue
		}
		n.matchIndex[j] = rec.Index
		n.nextIndex[j] = rec.Index + 1
	}
	if err := n.fsm.InstallSnapshot(rec.Data, rec.Index, rec.Term); err != nil {
		n.haltLocked(err)
		return InstallSnapshotReply{}
	}
	return InstallSnapshotReply{Term: n.term}
}

func (n *Node) PeerURL() string { return "" }

func (n *Node) Status() (role Role, term uint64, commitIndex uint64, lastIndex uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role, n.term, n.commitIndex, n.lastIndexLocked()
}

func (n *Node) SetPeers(peers []Peer) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(peers) != len(n.peers) {
		return fmt.Errorf("peer list must contain %d entries", len(n.peers))
	}
	if peers[n.cfg.Self] != nil {
		return errors.New("raft self slot must be nil")
	}
	for i, peer := range peers {
		if i == n.cfg.Self {
			continue
		}
		if peer == nil {
			return fmt.Errorf("raft peer %d is nil", i)
		}
	}
	n.peers = peers
	n.matchIndex = make([]uint64, len(peers))
	n.nextIndex = make([]uint64, len(peers))
	if n.role == Leader {
		n.role = Follower
		n.resetElectionDeadlineLocked()
	}
	return nil
}

func (n *Node) LastLogIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.lastIndexLocked()
}

func (n *Node) LastLogTerm() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.lastTermLocked()
}

func (n *Node) LeaderID() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

func (n *Node) CurrentTerm() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.term
}

func (n *Node) StateRole() Role {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role
}

func (n *Node) CommitIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.commitIndex
}

func (n *Node) maybeSnapshotLocked() {
	threshold := n.cfg.SnapshotThreshold
	if threshold == 0 || n.lastApplied <= n.snapshotIndex {
		return
	}
	if n.lastApplied-n.snapshotIndex < threshold {
		return
	}
	target := n.lastApplied
	term, ok := n.entryTermLocked(target)
	if !ok {
		return
	}
	data, err := n.fsm.Snapshot()
	if err != nil {
		n.haltLocked(err)
		return
	}
	rec := SnapshotRecord{Index: target, Term: term, Data: data}
	if err := n.storage.WriteSnapshot(rec); err != nil {
		n.haltLocked(err)
		return
	}
	m := target - n.snapshotIndex
	if m > 0 {
		if err := n.storage.TruncatePrefix(m); err != nil {
			n.haltLocked(err)
			return
		}
		n.log = n.log[m:]
	}
	n.snapshotIndex = target
	n.snapshotTerm = term
	n.snapshotData = data
}

func (n *Node) entryTermLocked(index uint64) (uint64, bool) {
	if index == 0 || index > n.lastIndexLocked() {
		return 0, false
	}
	if index == n.snapshotIndex {
		return n.snapshotTerm, true
	}
	pos := index - n.snapshotIndex - 1
	return n.log[pos].Term, true
}

func (n *Node) SnapshotIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.snapshotIndex
}
