package store

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	aero "github.com/aerospike/aerospike-client-go/v8"
)

// Aerospike's own expiry is only cleanup for process-local generations. The
// SDK retains the exact logical expiry timer and runs the normal callback.
const aerospikeCleanupGrace = time.Minute

type aerospikeJoinSettings struct {
	hosts, namespace, set, user, password string
	timeout                               time.Duration
}

type aerospikeJoinPayload struct {
	settings aerospikeJoinSettings
	hosts    []*aero.Host
	mu       sync.RWMutex
	client   *aero.Client
}

func newAerospikeJoinPayload(settings aerospikeJoinSettings) (joinPayload, error) {
	if settings.namespace == "" || settings.set == "" || settings.timeout <= 0 {
		return nil, fmt.Errorf("aerospikeNamespace, aerospikeSet and positive aerospikeTimeout are required")
	}
	addresses := strings.Split(settings.hosts, ",")
	for i := range addresses {
		addresses[i] = strings.TrimSpace(addresses[i])
	}
	hosts, err := aero.NewHosts(addresses...)
	if err != nil {
		return nil, fmt.Errorf("invalid Aerospike hosts: %w", err)
	}
	return &aerospikeJoinPayload{settings: settings, hosts: hosts}, nil
}

func (s *aerospikeJoinPayload) Start(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	policy := aero.NewClientPolicy()
	policy.User, policy.Password = s.settings.user, s.settings.password
	policy.Timeout = s.settings.timeout
	client, err := aero.NewClientWithPolicyAndHost(policy, s.hosts...)
	if err != nil {
		return err
	}
	// Verify the namespace and write policy at startup rather than dropping the
	// first incoming join on a configuration error.
	key, err := aero.NewKey(s.settings.namespace, s.settings.set, "probe-"+time.Now().Format(time.RFC3339Nano))
	if err == nil {
		policy := s.writePolicy(context.Background(), aerospikeCleanupGrace)
		err = client.Put(policy, key, aero.BinMap{"payload": []byte{0}})
		if err == nil {
			_, err = client.Delete(policy, key)
		}
	}
	if err != nil {
		client.Close()
		return err
	}
	s.client = client
	return nil
}

func (s *aerospikeJoinPayload) Stop(_ context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.client == nil {
		return
	}
	s.client.Close()
	s.client = nil
	// Any outstanding generation is inaccessible to a new process and expires
	// automatically. Normal completion and expiry explicitly delete the record.
}

func (s *aerospikeJoinPayload) applyTimeout(ctx context.Context, policy *aero.BasePolicy) {
	timeout := s.settings.timeout
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < timeout {
		timeout = max(time.Millisecond, time.Until(deadline))
	}
	policy.TotalTimeout = timeout
	policy.SocketTimeout = timeout
	policy.MaxRetries = 0
	policy.ReadTouchTTLPercent = -1
}

func (s *aerospikeJoinPayload) writePolicy(ctx context.Context, ttl time.Duration) *aero.WritePolicy {
	// Positive native TTL covers the logical deadline plus a cleanup grace. No
	// record survives indefinitely following an abrupt service termination.
	seconds := math.Ceil(max(0, ttl).Seconds() + aerospikeCleanupGrace.Seconds())
	expiration := uint32(min(seconds, float64(math.MaxUint32-2)))
	policy := aero.NewWritePolicy(0, expiration)
	s.applyTimeout(ctx, &policy.BasePolicy)
	return policy
}

func (s *aerospikeJoinPayload) Get(ctx context.Context, id string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.client == nil {
		return nil, ErrStoreStopped
	}
	key, err := aero.NewKey(s.settings.namespace, s.settings.set, id)
	if err != nil {
		return nil, err
	}
	policy := aero.NewPolicy()
	s.applyTimeout(ctx, policy)
	record, err := s.client.Get(policy, key, "payload")
	if err != nil {
		return nil, err
	}
	if record == nil {
		return nil, fmt.Errorf("join payload not found")
	}
	value, ok := record.Bins["payload"].([]byte)
	if !ok {
		return nil, fmt.Errorf("invalid join payload")
	}
	return value, nil
}

func (s *aerospikeJoinPayload) Put(ctx context.Context, id string, value []byte, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.client == nil {
		return ErrStoreStopped
	}
	key, err := aero.NewKey(s.settings.namespace, s.settings.set, id)
	if err != nil {
		return err
	}
	return s.client.Put(s.writePolicy(ctx, ttl), key, aero.BinMap{"payload": value})
}

func (s *aerospikeJoinPayload) Delete(ctx context.Context, id string) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.client == nil {
		return ErrStoreStopped
	}
	key, err := aero.NewKey(s.settings.namespace, s.settings.set, id)
	if err != nil {
		return err
	}
	_, err = s.client.Delete(s.writePolicy(ctx, 0), key)
	return err
}
