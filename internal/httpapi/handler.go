package httpapi

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"mq/internal/broker"
	"mq/internal/groupsync"
	messageLog "mq/internal/log"
)

type LeaderResolver func(scope string) (baseURL string, ok bool)

const (
	maxRequestBytes = 1 << 20
	maxMessageBytes = 256 << 10
	maxBatchRecords = 32
	maxReplicaBytes = 4 << 20
)

type Role uint8

const (
	RoleNone Role = iota
	RoleReader
	RoleWriter
	RoleOperator
	RoleAdmin
)

func (r Role) String() string {
	switch r {
	case RoleReader:
		return "reader"
	case RoleWriter:
		return "writer"
	case RoleOperator:
		return "operator"
	case RoleAdmin:
		return "admin"
	default:
		return "none"
	}
}

func (r Role) Allows(required Role) bool {
	return r >= required
}

type API struct {
	broker                     *broker.Broker
	readOnly                   bool
	leaderResolver             LeaderResolver
	selfURL                    string
	requireRequestID           bool
	tokens                     map[string]Role
	replicationToken           string
	replicationMetricsProvider func() (any, error)
}

type publishRequest struct {
	Topic      string  `json:"topic"`
	RequestID  *string `json:"request_id,omitempty"`
	ProducerID *string `json:"producer_id,omitempty"`
	Sequence   *uint64 `json:"sequence,omitempty"`
	Key        []byte  `json:"key"`
	Value      []byte  `json:"value"`
}

type publishMessage struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
}

type publishBatchRequest struct {
	Topic      string           `json:"topic"`
	RequestID  *string          `json:"request_id,omitempty"`
	ProducerID *string          `json:"producer_id,omitempty"`
	Sequence   *uint64          `json:"sequence,omitempty"`
	Messages   []publishMessage `json:"messages"`
}

type fetchRequest struct {
	Topic      string `json:"topic"`
	Offset     uint64 `json:"offset"`
	Limit      int    `json:"limit"`
	Partitions []int  `json:"partitions,omitempty"`
}

type groupFetchRequest struct {
	Group      string `json:"group"`
	Topic      string `json:"topic"`
	Limit      int    `json:"limit"`
	Partitions []int  `json:"partitions,omitempty"`
}

type commitRequest struct {
	Group      string  `json:"group"`
	Topic      string  `json:"topic"`
	NextOffset *uint64 `json:"next_offset"`
}

type retentionRequest struct {
	Topic       string  `json:"topic"`
	StartOffset *uint64 `json:"start_offset"`
}

type response struct {
	OK         bool                 `json:"ok"`
	Error      string               `json:"error,omitempty"`
	Offset     *uint64              `json:"offset,omitempty"`
	Offsets    []uint64             `json:"offsets,omitempty"`
	Records    *[]messageLog.Record `json:"records,omitempty"`
	Group      *string              `json:"group,omitempty"`
	MemberID   *string              `json:"member_id,omitempty"`
	Partitions []int                `json:"partitions,omitempty"`
	Members    []groupsync.Member   `json:"members,omitempty"`
}

type snapshotResponse struct {
	OK         bool   `json:"ok"`
	Generation uint64 `json:"generation"`
	WALOffset  int64  `json:"wal_offset"`
}

func NewHandler(b *broker.Broker) http.Handler {
	return NewAuthenticatedHandler(b, "")
}

func NewAuthenticatedHandler(b *broker.Broker, clientToken string) http.Handler {
	tokens := make(map[string]Role)
	if clientToken != "" {
		tokens[clientToken] = RoleWriter
	}
	a := &API{broker: b, tokens: tokens}
	return a.handler()
}

func NewAuthenticatedHandlerWithAdmin(b *broker.Broker, clientToken, adminToken string) (http.Handler, error) {
	if adminToken != "" && adminToken == clientToken {
		return nil, errors.New("client and admin tokens must be different")
	}
	tokens := make(map[string]Role)
	if clientToken != "" {
		tokens[clientToken] = RoleWriter
	}
	if adminToken != "" {
		tokens[adminToken] = RoleAdmin
	}
	a := &API{broker: b, tokens: tokens}
	return a.handler(), nil
}

func NewAuthenticatedHandlerWithRoles(b *broker.Broker, tokens map[string]Role) http.Handler {
	a := &API{broker: b, tokens: tokens}
	return a.handler()
}

func NewLeaderHandler(b *broker.Broker, replicationToken string, metrics func() (any, error)) (http.Handler, error) {
	return NewAuthenticatedLeaderHandler(b, replicationToken, "", metrics)
}

func NewAuthenticatedHandlerWithLeader(b *broker.Broker, clientToken, adminToken string, selfURL string, resolve LeaderResolver) (http.Handler, error) {
	if adminToken != "" && adminToken == clientToken {
		return nil, errors.New("client and admin tokens must be different")
	}
	if resolve == nil {
		return nil, errors.New("leader resolver is required in cluster mode")
	}
	if selfURL == "" {
		return nil, errors.New("self URL is required in cluster mode")
	}
	tokens := make(map[string]Role)
	if clientToken != "" {
		tokens[clientToken] = RoleWriter
	}
	if adminToken != "" {
		tokens[adminToken] = RoleAdmin
	}
	a := &API{broker: b, tokens: tokens, leaderResolver: resolve, selfURL: selfURL}
	return a.handler(), nil
}

func NewAuthenticatedLeaderHandler(b *broker.Broker, replicationToken, clientToken string, metrics func() (any, error)) (http.Handler, error) {
	return NewAuthenticatedLeaderHandlerWithAdmin(b, replicationToken, clientToken, "", metrics)
}

func NewAuthenticatedLeaderHandlerWithAdmin(b *broker.Broker, replicationToken, clientToken, adminToken string, metrics func() (any, error)) (http.Handler, error) {
	if replicationToken == "" {
		return nil, errors.New("replication token must not be empty")
	}
	if clientToken != "" && clientToken == replicationToken {
		return nil, errors.New("client and replication tokens must be different")
	}
	if adminToken != "" && (adminToken == clientToken || adminToken == replicationToken) {
		return nil, errors.New("admin token must differ from client and replication tokens")
	}
	if metrics == nil {
		return nil, errors.New("replication metrics provider is required")
	}
	tokens := make(map[string]Role)
	if clientToken != "" {
		tokens[clientToken] = RoleWriter
	}
	if adminToken != "" {
		tokens[adminToken] = RoleAdmin
	}
	a := &API{
		broker:                     b,
		requireRequestID:           true,
		tokens:                     tokens,
		replicationToken:           replicationToken,
		replicationMetricsProvider: metrics,
	}
	return a.handler(), nil
}

func NewFollowerHandler(b *broker.Broker, replicationToken string) (http.Handler, error) {
	return NewAuthenticatedFollowerHandler(b, replicationToken, "")
}

func NewAuthenticatedFollowerHandler(b *broker.Broker, replicationToken, clientToken string) (http.Handler, error) {
	return NewAuthenticatedFollowerHandlerWithAdmin(b, replicationToken, clientToken, "")
}

func NewAuthenticatedFollowerHandlerWithAdmin(b *broker.Broker, replicationToken, clientToken, adminToken string) (http.Handler, error) {
	if replicationToken == "" {
		return nil, errors.New("replication token must not be empty")
	}
	if clientToken != "" && clientToken == replicationToken {
		return nil, errors.New("client and replication tokens must be different")
	}
	if adminToken != "" && (adminToken == clientToken || adminToken == replicationToken) {
		return nil, errors.New("admin token must differ from client and replication tokens")
	}
	if err := b.SetReadOnly(); err != nil {
		return nil, err
	}
	tokens := make(map[string]Role)
	if clientToken != "" {
		tokens[clientToken] = RoleWriter
	}
	if adminToken != "" {
		tokens[adminToken] = RoleAdmin
	}
	a := &API{broker: b, readOnly: true, tokens: tokens, replicationToken: replicationToken}
	return a.handler(), nil
}

func (a *API) handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/v1/publish", a.authenticate(RoleWriter)(http.HandlerFunc(a.publish)))
	mux.Handle("/v1/publish-batch", a.authenticate(RoleWriter)(http.HandlerFunc(a.publishBatch)))
	mux.Handle("/v1/fetch", a.authenticate(RoleReader)(http.HandlerFunc(a.fetch)))
	mux.Handle("/v1/groups/fetch", a.authenticate(RoleReader)(http.HandlerFunc(a.fetchGroup)))
	mux.Handle("/v1/groups/commit", a.authenticate(RoleWriter)(http.HandlerFunc(a.commit)))
	mux.Handle("/v1/groups/join", a.authenticate(RoleWriter)(http.HandlerFunc(a.joinGroup)))
	mux.Handle("/v1/groups/heartbeat", a.authenticate(RoleWriter)(http.HandlerFunc(a.heartbeatGroup)))
	mux.Handle("/v1/groups/leave", a.authenticate(RoleWriter)(http.HandlerFunc(a.leaveGroup)))
	mux.Handle("/v1/groups/members", a.authenticate(RoleReader)(http.HandlerFunc(a.listGroup)))
	mux.Handle("/v1/topics/retain", a.authenticate(RoleOperator)(http.HandlerFunc(a.retain)))
	mux.Handle("/v1/snapshot", a.authenticate(RoleOperator)(http.HandlerFunc(a.snapshot)))
	mux.HandleFunc("/", a.notFound)
	if a.readOnly {
		mux.HandleFunc("/internal/replication/status", a.replicationStatus)
		mux.HandleFunc("/internal/replication/frames", a.replicationFrames)
		mux.HandleFunc("/internal/replication/epoch", a.replicationEpoch)
		mux.HandleFunc("/internal/replication/snapshot", a.replicationSnapshot)
	}
	if a.replicationMetricsProvider != nil {
		mux.HandleFunc("/internal/replication/metrics", a.replicationMetrics)
	}
	mux.HandleFunc("/healthz", a.healthz)
	mux.HandleFunc("/readyz", a.readyz)
	mux.HandleFunc("/metrics", a.metrics)
	return mux
}

func (a *API) authenticate(required Role) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if required == RoleNone {
				next.ServeHTTP(w, r)
				return
			}
			if len(a.tokens) == 0 {
				next.ServeHTTP(w, r)
				return
			}
			authorization := r.Header.Values("Authorization")
			var tokenRole Role
			var found bool
			if len(authorization) == 1 {
				scheme, credential, ok := strings.Cut(authorization[0], " ")
				if ok && strings.EqualFold(scheme, "Bearer") {
					if role, exists := a.tokens[credential]; exists {
						tokenRole = role
						found = true
					}
				}
			}
			if !found || !tokenRole.Allows(required) {
				w.Header().Set("WWW-Authenticate", "Bearer")
				writeError(w, http.StatusUnauthorized, "insufficient role for endpoint")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func (a *API) publish(w http.ResponseWriter, r *http.Request) {
	if a.leaderResolver != nil {
		if base, ok := a.leaderResolver("v1/publish"); ok && strings.TrimRight(base, "/") != strings.TrimRight(a.selfURL, "/") {
			loc := strings.TrimRight(base, "/") + r.URL.RequestURI()
			http.Redirect(w, r, loc, http.StatusTemporaryRedirect)
			return
		}
	}
	if a.readOnly {
		writeError(w, http.StatusMethodNotAllowed, "follower nodes do not accept client publishes")
		return
	}
	if !requirePost(w, r) {
		return
	}

	var request publishRequest
	if !decodeRequest(w, r, &request) {
		return
	}
	if a.requireRequestID && request.RequestID == nil && (request.ProducerID == nil || request.Sequence == nil) {
		writeError(w, http.StatusBadRequest, "request_id or producer_id+sequence is required for replicated publishes")
		return
	}
	if len(request.Key)+len(request.Value) > maxMessageBytes {
		writeError(w, http.StatusRequestEntityTooLarge, "key and value exceed the 256 KiB message limit")
		return
	}

	var offset uint64
	var err error
	if request.RequestID != nil {
		offset, err = a.broker.PublishWithID(request.Topic, *request.RequestID, request.Key, request.Value)
	} else if request.ProducerID != nil && request.Sequence != nil {
		offset, err = a.broker.PublishWithProducer(request.Topic, *request.ProducerID, *request.Sequence, request.Key, request.Value)
	} else {
		offset, err = a.broker.Publish(request.Topic, request.Key, request.Value)
	}
	if err != nil {
		writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, response{OK: true, Offset: &offset})
}

func (a *API) publishBatch(w http.ResponseWriter, r *http.Request) {
	if a.leaderResolver != nil {
		if base, ok := a.leaderResolver("v1/publish-batch"); ok && strings.TrimRight(base, "/") != strings.TrimRight(a.selfURL, "/") {
			loc := strings.TrimRight(base, "/") + r.URL.RequestURI()
			http.Redirect(w, r, loc, http.StatusTemporaryRedirect)
			return
		}
	}
	if a.readOnly {
		writeError(w, http.StatusMethodNotAllowed, "follower nodes do not accept client publishes")
		return
	}
	if !requirePost(w, r) {
		return
	}

	var request publishBatchRequest
	if !decodeRequest(w, r, &request) {
		return
	}
	if a.requireRequestID && request.RequestID == nil && (request.ProducerID == nil || request.Sequence == nil) {
		writeError(w, http.StatusBadRequest, "request_id or producer_id+sequence is required for replicated publishes")
		return
	}
	if len(request.Messages) == 0 || len(request.Messages) > maxBatchRecords {
		writeError(w, http.StatusBadRequest, "messages must contain between 1 and 32 records")
		return
	}

	messages := make([]broker.Message, len(request.Messages))
	for i, message := range request.Messages {
		if len(message.Key)+len(message.Value) > maxMessageBytes {
			writeError(w, http.StatusRequestEntityTooLarge, "key and value exceed the 256 KiB message limit")
			return
		}
		messages[i] = broker.Message{Key: message.Key, Value: message.Value}
	}

	var offsets []uint64
	var err error
	if request.RequestID != nil {
		offsets, err = a.broker.PublishBatchWithID(request.Topic, *request.RequestID, messages)
	} else if request.ProducerID != nil && request.Sequence != nil {
		offsets, err = a.broker.PublishBatchWithProducer(request.Topic, *request.ProducerID, *request.Sequence, messages)
	} else {
		offsets, err = a.broker.PublishBatch(request.Topic, messages)
	}
	if err != nil {
		writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, response{OK: true, Offsets: offsets})
}

func (a *API) fetch(w http.ResponseWriter, r *http.Request) {
	if a.leaderResolver != nil {
		if base, ok := a.leaderResolver("v1/fetch"); ok && strings.TrimRight(base, "/") != strings.TrimRight(a.selfURL, "/") {
			loc := strings.TrimRight(base, "/") + r.URL.RequestURI()
			http.Redirect(w, r, loc, http.StatusTemporaryRedirect)
			return
		}
	}
	if !requirePost(w, r) {
		return
	}

	var request fetchRequest
	if !decodeRequest(w, r, &request) {
		return
	}
	if !validLimit(w, request.Limit) {
		return
	}

	records, err := a.broker.FetchWithPartitions(request.Topic, request.Offset, request.Limit, request.Partitions)
	if err != nil {
		writeBrokerError(w, err)
		return
	}
	if records == nil {
		records = []messageLog.Record{}
	}
	writeJSON(w, http.StatusOK, response{OK: true, Records: &records})
}

func (a *API) fetchGroup(w http.ResponseWriter, r *http.Request) {
	if !requirePost(w, r) {
		return
	}

	var request groupFetchRequest
	if !decodeRequest(w, r, &request) {
		return
	}
	if !validLimit(w, request.Limit) {
		return
	}

	records, err := a.broker.FetchGroupWithPartitions(request.Group, request.Topic, request.Limit, request.Partitions)
	if err != nil {
		writeBrokerError(w, err)
		return
	}
	if records == nil {
		records = []messageLog.Record{}
	}
	writeJSON(w, http.StatusOK, response{OK: true, Records: &records})
}

func (a *API) commit(w http.ResponseWriter, r *http.Request) {
	if a.leaderResolver != nil {
		if base, ok := a.leaderResolver("v1/groups/commit"); ok && strings.TrimRight(base, "/") != strings.TrimRight(a.selfURL, "/") {
			loc := strings.TrimRight(base, "/") + r.URL.RequestURI()
			http.Redirect(w, r, loc, http.StatusTemporaryRedirect)
			return
		}
	}
	if a.readOnly {
		writeError(w, http.StatusMethodNotAllowed, "follower nodes do not accept consumer commits")
		return
	}
	if !requirePost(w, r) {
		return
	}

	var request commitRequest
	if !decodeRequest(w, r, &request) {
		return
	}
	if request.NextOffset == nil {
		writeError(w, http.StatusBadRequest, "next_offset is required")
		return
	}
	if err := a.broker.Commit(request.Group, request.Topic, *request.NextOffset); err != nil {
		writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, response{OK: true})
}

func (a *API) retain(w http.ResponseWriter, r *http.Request) {
	if a.readOnly {
		writeError(w, http.StatusMethodNotAllowed, "follower nodes do not accept retention changes")
		return
	}
	if !requirePost(w, r) {
		return
	}
	var request retentionRequest
	if !decodeRequest(w, r, &request) {
		return
	}
	if request.StartOffset == nil {
		writeError(w, http.StatusBadRequest, "start_offset is required")
		return
	}
	if err := a.broker.RetainFrom(request.Topic, *request.StartOffset); err != nil {
		writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, response{OK: true})
}

func (a *API) snapshot(w http.ResponseWriter, r *http.Request) {
	if !requirePost(w, r) {
		return
	}
	info, err := a.broker.CreateSnapshot()
	if err != nil {
		writeBrokerError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(snapshotResponse{
		OK: true, Generation: info.Generation, WALOffset: info.WALOffset,
	})
}

type replicationStatusResponse struct {
	Offset int64  `json:"offset"`
	Hash   string `json:"hash"`
	Epoch  uint64 `json:"epoch"`
}

func (a *API) replicationStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method must be GET")
		return
	}
	if !a.authorizeReplication(w, r) {
		return
	}
	offset, hash, epoch, err := a.broker.WALReplicationStatus()
	if err != nil {
		writeBrokerError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(replicationStatusResponse{Offset: offset, Hash: hex.EncodeToString(hash[:]), Epoch: epoch})
}

func (a *API) replicationMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method must be GET")
		return
	}
	if !a.authorizeReplication(w, r) {
		return
	}
	metrics, err := a.replicationMetricsProvider()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(metrics)
}

func (a *API) replicationFrames(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method must be POST")
		return
	}
	if !a.authorizeReplication(w, r) {
		return
	}
	offset, err := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
	if err != nil || offset < 0 {
		writeError(w, http.StatusBadRequest, "offset must be a non-negative WAL byte position")
		return
	}
	epoch, err := strconv.ParseUint(r.Header.Get("X-Leader-Epoch"), 10, 64)
	if err != nil || epoch == 0 {
		writeError(w, http.StatusBadRequest, "X-Leader-Epoch must be a positive integer")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxReplicaBytes)
	data, err := io.ReadAll(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "replication frame batch exceeds 4 MiB")
		} else {
			writeError(w, http.StatusBadRequest, "could not read replication frames")
		}
		return
	}
	if err := a.broker.ReplicateWALFrames(offset, epoch, data); err != nil {
		if errors.Is(err, broker.ErrBrokerUnavailable) {
			writeBrokerError(w, err)
		} else {
			writeError(w, http.StatusConflict, err.Error())
		}
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) replicationEpoch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method must be POST")
		return
	}
	if !a.authorizeReplication(w, r) {
		return
	}
	epoch, err := strconv.ParseUint(r.URL.Query().Get("epoch"), 10, 64)
	if err != nil || epoch == 0 {
		writeError(w, http.StatusBadRequest, "epoch must be a positive integer")
		return
	}
	offset, err := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
	if err != nil || offset < 0 {
		writeError(w, http.StatusBadRequest, "offset must be a non-negative WAL byte position")
		return
	}
	hash, err := hex.DecodeString(r.URL.Query().Get("hash"))
	if err != nil || len(hash) != 32 {
		writeError(w, http.StatusBadRequest, "hash must be a SHA-256 value")
		return
	}
	var expectedHash [32]byte
	copy(expectedHash[:], hash)
	if err := a.broker.AdvanceLeaderEpoch(epoch, offset, expectedHash); err != nil {
		writeBrokerError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) replicationSnapshot(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method must be POST")
		return
	}
	if !a.authorizeReplication(w, r) {
		return
	}
	epoch, err := strconv.ParseUint(r.Header.Get("X-Leader-Epoch"), 10, 64)
	if err != nil || epoch == 0 {
		writeError(w, http.StatusBadRequest, "X-Leader-Epoch must be a positive integer")
		return
	}
	generation, err := strconv.ParseUint(r.Header.Get("X-Snapshot-Generation"), 10, 64)
	if err != nil || generation == 0 {
		writeError(w, http.StatusBadRequest, "X-Snapshot-Generation must be a positive integer")
		return
	}
	checksum, err := hex.DecodeString(r.Header.Get("X-Snapshot-Checksum"))
	if err != nil || len(checksum) != sha256.Size {
		writeError(w, http.StatusBadRequest, "X-Snapshot-Checksum must be a SHA-256 value")
		return
	}
	var digest [sha256.Size]byte
	copy(digest[:], checksum)
	r.Body = http.MaxBytesReader(w, r.Body, broker.MaxSnapshotTransferBytes())
	if err := a.broker.InstallReplicaSnapshot(r.Body, generation, digest, epoch); err != nil {
		switch {
		case errors.Is(err, broker.ErrStaleSnapshot) || errors.Is(err, broker.ErrSnapshotRejected):
			writeError(w, http.StatusConflict, err.Error())
		case errors.Is(err, broker.ErrNotFollower) || errors.Is(err, broker.ErrLeaderEpochMismatch):
			writeError(w, http.StatusConflict, err.Error())
		case errors.Is(err, broker.ErrBrokerClosed) || errors.Is(err, broker.ErrBrokerUnavailable):
			writeBrokerError(w, err)
		default:
			writeError(w, http.StatusConflict, err.Error())
		}
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) joinGroup(w http.ResponseWriter, r *http.Request) {
	if a.leaderResolver != nil {
		if base, ok := a.leaderResolver("v1/groups/join"); ok && strings.TrimRight(base, "/") != strings.TrimRight(a.selfURL, "/") {
			loc := strings.TrimRight(base, "/") + r.URL.RequestURI()
			http.Redirect(w, r, loc, http.StatusTemporaryRedirect)
			return
		}
	}
	if !requirePost(w, r) {
		return
	}
	var request struct {
		Group string `json:"group"`
		Topic string `json:"topic"`
	}
	if !decodeRequest(w, r, &request) {
		return
	}
	partitions := a.broker.PartitionCount(request.Topic)
	member, err := a.broker.GroupJoin(request.Group, request.Topic, uint8(partitions))
	if err != nil {
		writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, response{OK: true, Group: &member.Group, MemberID: &member.MemberID, Partitions: member.Assigned})
}

func (a *API) heartbeatGroup(w http.ResponseWriter, r *http.Request) {
	if a.leaderResolver != nil {
		if base, ok := a.leaderResolver("v1/groups/heartbeat"); ok && strings.TrimRight(base, "/") != strings.TrimRight(a.selfURL, "/") {
			loc := strings.TrimRight(base, "/") + r.URL.RequestURI()
			http.Redirect(w, r, loc, http.StatusTemporaryRedirect)
			return
		}
	}
	if !requirePost(w, r) {
		return
	}
	var request struct {
		Group    string `json:"group"`
		Topic    string `json:"topic"`
		MemberID string `json:"member_id"`
	}
	if !decodeRequest(w, r, &request) {
		return
	}
	partitions := a.broker.PartitionCount(request.Topic)
	member, err := a.broker.GroupHeartbeat(request.Group, request.Topic, request.MemberID, uint8(partitions))
	if err != nil {
		writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, response{OK: true, Group: &member.Group, MemberID: &member.MemberID, Partitions: member.Assigned})
}

func (a *API) leaveGroup(w http.ResponseWriter, r *http.Request) {
	if a.leaderResolver != nil {
		if base, ok := a.leaderResolver("v1/groups/leave"); ok && strings.TrimRight(base, "/") != strings.TrimRight(a.selfURL, "/") {
			loc := strings.TrimRight(base, "/") + r.URL.RequestURI()
			http.Redirect(w, r, loc, http.StatusTemporaryRedirect)
			return
		}
	}
	if !requirePost(w, r) {
		return
	}
	var request struct {
		Group    string `json:"group"`
		Topic    string `json:"topic"`
		MemberID string `json:"member_id"`
	}
	if !decodeRequest(w, r, &request) {
		return
	}
	partitions := a.broker.PartitionCount(request.Topic)
	if err := a.broker.GroupLeave(request.Group, request.Topic, request.MemberID, uint8(partitions)); err != nil {
		writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, response{OK: true})
}

func (a *API) listGroup(w http.ResponseWriter, r *http.Request) {
	if a.leaderResolver != nil {
		if base, ok := a.leaderResolver("v1/groups/list"); ok && strings.TrimRight(base, "/") != strings.TrimRight(a.selfURL, "/") {
			loc := strings.TrimRight(base, "/") + r.URL.RequestURI()
			http.Redirect(w, r, loc, http.StatusTemporaryRedirect)
			return
		}
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method must be GET")
		return
	}
	group := r.URL.Query().Get("group")
	topic := r.URL.Query().Get("topic")
	if group == "" || topic == "" {
		writeError(w, http.StatusBadRequest, "group and topic are required")
		return
	}
	members := a.broker.GroupList(group, topic)
	out := make([]groupsync.Member, 0, len(members))
	for _, m := range members {
		out = append(out, groupsync.Member{ID: m.MemberID, Group: m.Group, Topic: m.Topic, Assigned: m.Assigned, Expires: m.Expires})
	}
	writeJSON(w, http.StatusOK, response{OK: true, Members: out})
}

func (a *API) authorizeReplication(w http.ResponseWriter, r *http.Request) bool {
	provided := r.Header.Get("X-Replication-Token")
	if subtle.ConstantTimeCompare([]byte(provided), []byte(a.replicationToken)) == 1 {
		return true
	}
	writeError(w, http.StatusUnauthorized, "invalid replication token")
	return false
}

func (a *API) notFound(w http.ResponseWriter, r *http.Request) {
	writeError(w, http.StatusNotFound, "endpoint not found")
}

func (a *API) healthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method must be GET")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "status": "ok"})
}

func (a *API) readyz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method must be GET")
		return
	}
	if !a.broker.Ready() {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "status": "not ready"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "status": "ready"})
}

func (a *API) metrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method must be GET")
		return
	}
	stats := a.broker.Stats()
	var sb strings.Builder
	sb.WriteString("# HELP mq_broker_topics Total number of topics\n")
	sb.WriteString("# TYPE mq_broker_topics gauge\n")
	sb.WriteString(fmt.Sprintf("mq_broker_topics %d\n", stats.TopicCount))
	sb.WriteString("# HELP mq_broker_group_commits_total Total number of group commit batches\n")
	sb.WriteString("# TYPE mq_broker_group_commits_total counter\n")
	sb.WriteString(fmt.Sprintf("mq_broker_group_commits_total %d\n", stats.GroupCommits))
	sb.WriteString("# HELP mq_broker_group_frames_total Total number of records in group commit batches\n")
	sb.WriteString("# TYPE mq_broker_group_frames_total counter\n")
	sb.WriteString(fmt.Sprintf("mq_broker_group_frames_total %d\n", stats.GroupFrames))
	sb.WriteString("# HELP mq_broker_wal_size_bytes Current WAL size in bytes\n")
	sb.WriteString("# TYPE mq_broker_wal_size_bytes gauge\n")
	sb.WriteString(fmt.Sprintf("mq_broker_wal_size_bytes %d\n", stats.WALSizeBytes))
	sb.WriteString("# HELP mq_broker_retention_max_age_seconds Configured retention max age in seconds (0 = disabled)\n")
	sb.WriteString("# TYPE mq_broker_retention_max_age_seconds gauge\n")
	sb.WriteString(fmt.Sprintf("mq_broker_retention_max_age_seconds %g\n", stats.RetentionMaxAgeSecs))
	sb.WriteString("# HELP mq_broker_closed Whether the broker is closed\n")
	sb.WriteString("# TYPE mq_broker_closed gauge\n")
	if stats.Closed {
		sb.WriteString("mq_broker_closed 1\n")
	} else {
		sb.WriteString("mq_broker_closed 0\n")
	}
	sb.WriteString("# HELP mq_broker_closing Whether the broker is closing\n")
	sb.WriteString("# TYPE mq_broker_closing gauge\n")
	if stats.Closing {
		sb.WriteString("mq_broker_closing 1\n")
	} else {
		sb.WriteString("mq_broker_closing 0\n")
	}
	topicNames := make([]string, 0, len(stats.Topics))
	for name := range stats.Topics {
		topicNames = append(topicNames, name)
	}
	sort.Strings(topicNames)
	for _, name := range topicNames {
		t := stats.Topics[name]
		topic := fmt.Sprintf("%q", name)
		sb.WriteString("# HELP mq_topic_record_count Number of records retained in a topic\n")
		sb.WriteString("# TYPE mq_topic_record_count gauge\n")
		sb.WriteString(fmt.Sprintf("mq_topic_record_count{topic=%s} %d\n", topic, t.RecordCount))
		sb.WriteString("# HELP mq_topic_start_offset Current start offset of a topic\n")
		sb.WriteString("# TYPE mq_topic_start_offset gauge\n")
		sb.WriteString(fmt.Sprintf("mq_topic_start_offset{topic=%s} %d\n", topic, t.StartOffset))
		sb.WriteString("# HELP mq_topic_end_offset Current end offset of a topic\n")
		sb.WriteString("# TYPE mq_topic_end_offset gauge\n")
		sb.WriteString(fmt.Sprintf("mq_topic_end_offset{topic=%s} %d\n", topic, t.EndOffset))
		sb.WriteString("# HELP mq_topic_partition_count Number of partitions in a topic\n")
		sb.WriteString("# TYPE mq_topic_partition_count gauge\n")
		sb.WriteString(fmt.Sprintf("mq_topic_partition_count{topic=%s} %d\n", topic, t.Partitions))
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(sb.String()))
}

func requirePost(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodPost {
		return true
	}
	w.Header().Set("Allow", http.MethodPost)
	writeError(w, http.StatusMethodNotAllowed, "method must be POST")
	return false
}

func validLimit(w http.ResponseWriter, limit int) bool {
	if limit >= 1 && limit <= maxBatchRecords {
		return true
	}
	writeError(w, http.StatusBadRequest, "limit must be between 1 and 32")
	return false
}

func decodeRequest(w http.ResponseWriter, r *http.Request, destination any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		writeRequestDecodeError(w, err, "invalid JSON request")
		return false
	}

	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		writeRequestDecodeError(w, err, "request must contain one JSON object")
		return false
	}
	return true
}

func writeRequestDecodeError(w http.ResponseWriter, err error, message string) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeError(w, http.StatusRequestEntityTooLarge, "request body exceeds 1 MiB")
		return
	}
	writeError(w, http.StatusBadRequest, message)
}

func writeBrokerError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, broker.ErrInvalidTopic), errors.Is(err, broker.ErrInvalidGroup):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, broker.ErrInvalidRequestID):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, broker.ErrReadOnly), errors.Is(err, broker.ErrNotFollower):
		writeError(w, http.StatusMethodNotAllowed, err.Error())
	case errors.Is(err, broker.ErrReplicationUnavailable), errors.Is(err, broker.ErrBrokerUnavailable):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, broker.ErrTopicNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, broker.ErrOffsetExpired):
		writeError(w, http.StatusGone, err.Error())
	case errors.Is(err, broker.ErrCommitOutOfRange), errors.Is(err, broker.ErrCommitRegression), errors.Is(err, broker.ErrRetentionOutOfRange), errors.Is(err, broker.ErrRetentionRegression), errors.Is(err, broker.ErrIdempotencyConflict), errors.Is(err, broker.ErrStaleLeader), errors.Is(err, broker.ErrLeaderEpochMismatch), errors.Is(err, broker.ErrReplicationStateChanged):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, broker.ErrBatchTooLarge):
		writeError(w, http.StatusRequestEntityTooLarge, err.Error())
	case errors.Is(err, broker.ErrEmptyBatch):
		writeError(w, http.StatusBadRequest, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "internal broker error")
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, response{OK: false, Error: message})
}

func writeJSON(w http.ResponseWriter, status int, value response) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
