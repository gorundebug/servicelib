/*
 * Copyright (c) 2024 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */

package store

import (
	"context"
	"errors"
	"fmt"
	"github.com/gorundebug/servicelib/runtime/environment/log"
	"github.com/gorundebug/servicelib/runtime/serde"
	"github.com/rs/xid"
	"sync"
	"time"

	"github.com/gorundebug/servicelib/runtime/environment"
	"github.com/gorundebug/servicelib/runtime/environment/metrics"
)

var (
	ErrStoreAlreadyStarted = errors.New("store already started")
	ErrStoreStopped        = errors.New("store stopped")
)

type Item struct {
	values        [][]interface{}
	payloadID     string
	payloadSaved  bool
	lock          sync.Mutex
	deadline      time.Time
	processed     bool
	f             JoinValueFunc // stored for context.AfterFunc
	stopAfterFunc func() bool   // cancels AfterFunc; nil if not registered
}

type keyedJoinStorage[K comparable] struct {
	storage1       map[K]*Item
	storage2       map[K]*Item
	rotateLock     sync.RWMutex
	lock           sync.RWMutex
	timer          *time.Timer
	config         JoinStorageConfig
	gaugeCount     metrics.Int64Gauge
	evictionsTotal metrics.Int64Counter
	metricsEnabled bool
	environment    environment.ServiceEnvironment
	highWaterMark  int
	stopped        bool
	startOnce      sync.Once
	stopOnce       sync.Once
	payload        joinPayload
	serializer     func(int) serde.Serializer
	errorsTotal    metrics.Int64Counter
}

type HashMapJoinStorage[K comparable] struct{ *keyedJoinStorage[K] }

func MakeHashMapJoinStorage[K comparable](env environment.ServiceEnvironment, cfg JoinStorageConfig) (JoinStorage[K], error) {
	storage, err := makeJoinStorageWithPayload[K](env, cfg, "hashmap", nil, nil)
	if err != nil {
		return nil, err
	}
	return &HashMapJoinStorage[K]{storage}, nil
}

func makeJoinStorageWithPayload[K comparable](env environment.ServiceEnvironment, cfg JoinStorageConfig, name string, payload joinPayload, serializer func(int) serde.Serializer) (*keyedJoinStorage[K], error) {
	if cfg.GetTTL() <= 0 {
		return nil, fmt.Errorf("join %q requires a positive TTL", cfg.GetName())
	}
	joinStorage := &keyedJoinStorage[K]{
		storage1:       make(map[K]*Item),
		environment:    env,
		config:         cfg,
		payload:        payload,
		serializer:     serializer,
		metricsEnabled: !metrics.IsNoop(env.Metrics()),
	}
	scope := env.Metrics().Scope(name+"_join_storage", metrics.Labels{
		"service": env.ServiceName(),
		"name":    cfg.GetName(),
	})
	var err error
	joinStorage.gaugeCount, err = scope.Gauge("count", "Elements count stored in a join storage", nil)
	if err != nil {
		return nil, err
	}
	joinStorage.evictionsTotal, err = scope.Counter("evictions_total", "Total number of items evicted from join storage by TTL", nil)
	if err != nil {
		return nil, err
	}
	joinStorage.errorsTotal, err = scope.Counter("errors_total", "Join storage operation failures", nil)
	if err != nil {
		return nil, err
	}
	if cfg.GetTTL() > 0 {
		joinStorage.storage2 = make(map[K]*Item)
	}
	return joinStorage, nil
}

func (s *keyedJoinStorage[K]) rotate(ctx context.Context) {
	s.rotateLock.Lock()
	defer s.rotateLock.Unlock()

	// Timer.Stop does not remove an AfterFunc callback that is already queued.
	// A callback arriving after Stop must not restart maintenance.
	if s.stopped {
		return
	}

	total := len(s.storage1) + len(s.storage2)
	shouldRotate := s.highWaterMark == 0 || total*rotatingMapShrinkFactor < s.highWaterMark
	if total > s.highWaterMark {
		s.highWaterMark = total
	}

	if shouldRotate {
		s.highWaterMark = total
		newStorage := make(map[K]*Item)
		rescued := 0
		for k, item := range s.storage2 {
			if _, exists := s.storage1[k]; !exists {
				s.storage1[k] = item
				rescued++
			}
		}
		evicted := int64(len(s.storage2) - rescued)
		if s.metricsEnabled {
			s.gaugeCount.Sub(evicted)
		}
		s.storage2 = s.storage1
		s.storage1 = newStorage
		if s.metricsEnabled && evicted > 0 {
			s.evictionsTotal.Add(ctx, evicted)
		}
	}

	s.timer.Reset(s.config.GetTTL())
}

func (s *keyedJoinStorage[K]) JoinValue(ctx context.Context, key K, index int, value interface{}, f JoinValueFunc) {
	ttl := s.config.GetTTL()
	renewTTL := s.config.GetRenewTTL()
	if ctxDeadline, ok := ctx.Deadline(); ok {
		ttl = time.Until(ctxDeadline)
	}
	if ttl <= 0 {
		s.reportError(ctx, f, fmt.Errorf("Join requires a context deadline or positive TTL"))
		return
	}
	if ttl > 0 {
		s.rotateLock.RLock()
		defer s.rotateLock.RUnlock()
	}
	if s.payload != nil && s.stopped {
		s.reportError(ctx, f, ErrStoreStopped)
		return
	}
	for {
		item, inStorage2 := func() (*Item, bool) {
			item, inStorage2 := func() (*Item, bool) {
				s.lock.RLock()
				defer s.lock.RUnlock()
				item := s.storage1[key]
				if item != nil && (item.deadline.IsZero() || time.Now().Before(item.deadline)) {
					return item, false
				}
				if item == nil && ttl > 0 {
					item = s.storage2[key]
					if item != nil && (item.deadline.IsZero() || time.Now().Before(item.deadline)) {
						return item, true
					}
				}
				return nil, false
			}()

			if item != nil {
				return item, inStorage2
			}
			newItem := &Item{
				f: f,
			}
			if s.payload == nil {
				newItem.values = make([][]interface{}, index+1)
			} else {
				newItem.payloadID = xid.New().String()
			}
			s.lock.Lock()
			defer s.lock.Unlock()

			item = s.storage1[key]
			if item != nil && (item.deadline.IsZero() || time.Now().Before(item.deadline)) {
				return item, false
			}
			if ttl > 0 {
				newItem.deadline = time.Now().Add(ttl)
			}
			// Retire the old generation from both lookup maps. Otherwise an
			// in-flight callback from storage2 can republish it after the
			// replacement in storage1 has already completed. Its accepted
			// expiry callback remains alive and uses identity-checked cleanup.
			if _, exists := s.storage2[key]; exists {
				delete(s.storage2, key)
				if s.metricsEnabled {
					s.gaugeCount.Dec()
				}
			}
			s.storage1[key] = newItem
			if s.metricsEnabled && item == nil {
				s.gaugeCount.Inc()
			}
			if ttl > 0 {
				_, usesContextDeadline := ctx.Deadline()
				var afterFunc func()
				afterFunc = func() {
					if s.payload != nil {
						s.rotateLock.RLock()
						defer s.rotateLock.RUnlock()
						if s.stopped {
							return
						}
					}
					newItem.lock.Lock()
					if newItem.processed {
						newItem.lock.Unlock()
						return
					}
					// Renewal updates deadline under this item lock. A timer
					// already queued for the old deadline must wait for the
					// renewed one rather than deliver premature expiration.
					// Context cancellation/deadline is absolute, not renewable.
					if !usesContextDeadline {
						if remaining := time.Until(newItem.deadline); remaining > 0 {
							timer := time.AfterFunc(remaining, afterFunc)
							newItem.stopAfterFunc = timer.Stop
							newItem.lock.Unlock()
							return
						}
					}
					newItem.processed = true
					values, err := s.readValues(context.WithoutCancel(ctx), newItem)
					if err == nil {
						err = s.deleteValues(context.WithoutCancel(ctx), newItem)
					}
					newItem.lock.Unlock()
					if err != nil {
						s.reportError(context.WithoutCancel(ctx), newItem.f, err)
					} else {
						newItem.f(values, nil)
					}
					if s.payload == nil {
						s.rotateLock.RLock()
						defer s.rotateLock.RUnlock()
					}
					s.lock.Lock()
					if s.storage1[key] == newItem {
						delete(s.storage1, key)
						if s.metricsEnabled {
							s.gaugeCount.Dec()
						}
					} else if s.storage2 != nil && s.storage2[key] == newItem {
						delete(s.storage2, key)
						if s.metricsEnabled {
							s.gaugeCount.Dec()
						}
					}
					s.lock.Unlock()
				}
				if _, ok := ctx.Deadline(); ok {
					newItem.stopAfterFunc = context.AfterFunc(ctx, afterFunc)
				} else {
					timer := time.AfterFunc(ttl, afterFunc)
					newItem.stopAfterFunc = timer.Stop
				}
			}
			return newItem, false
		}()

		if func() bool {
			item.lock.Lock()
			defer item.lock.Unlock()
			if !item.processed && (item.deadline.IsZero() || item.deadline.After(time.Now())) {
				values, err := s.readValues(ctx, item)
				if err == nil {
					if len(values) <= index {
						values = append(values, make([][]interface{}, index-len(values)+1)...)
					}
					values[index] = append(values[index], value)
					err = s.writeValues(ctx, item, values, ttl, renewTTL)
				}
				if err != nil {
					item.processed = true
				} else {
					item.processed = f(values, nil)
				}
				if item.processed {
					if err = errors.Join(err, s.deleteValues(context.WithoutCancel(ctx), item)); err != nil {
						s.reportError(ctx, f, err)
					}
					if item.stopAfterFunc != nil {
						item.stopAfterFunc()
					}
					s.lock.Lock()
					defer s.lock.Unlock()
					removed := false
					if inStorage2 {
						if s.storage2[key] == item {
							delete(s.storage2, key)
							removed = true
						}
					} else if s.storage1[key] == item {
						delete(s.storage1, key)
						removed = true
					}
					if removed && s.metricsEnabled {
						s.gaugeCount.Dec()
					}
				} else if renewTTL { //Depend on logic: should we extend deadline after change or not
					s.lock.Lock()
					defer s.lock.Unlock()
					if inStorage2 {
						if s.storage2[key] != item || (s.storage1[key] != nil && s.storage1[key] != item) {
							return true
						}
						delete(s.storage2, key)
					} else if s.storage1[key] != item {
						// A callback may outlive its logical deadline. Never
						// replace the newer group admitted while it ran.
						return true
					}
					item.deadline = time.Now().Add(ttl)
					s.storage1[key] = item
				}
				return true
			}
			return false
		}() {
			break
		}
	}
}

func (s *keyedJoinStorage[K]) Start(ctx context.Context) error {
	var called bool
	var startErr error
	s.startOnce.Do(func() {
		// Publish the timer under the same lock used by rotate and Stop.
		// For a short TTL AfterFunc may otherwise run before assignment.
		s.rotateLock.Lock()
		defer s.rotateLock.Unlock()
		if s.stopped {
			return
		}
		called = true
		if s.payload != nil {
			if startErr = s.payload.Start(ctx); startErr != nil {
				return
			}
		}
		if s.config.GetTTL() > 0 {
			s.timer = time.AfterFunc(s.config.GetTTL(), func() { s.rotate(ctx) })
		}
	})
	if !called {
		s.rotateLock.RLock()
		isStopped := s.stopped
		s.rotateLock.RUnlock()
		if isStopped {
			return ErrStoreStopped
		}
		return ErrStoreAlreadyStarted
	}
	return startErr
}

func (s *keyedJoinStorage[K]) Stop(ctx context.Context) {
	s.stopOnce.Do(func() {
		s.rotateLock.Lock()
		defer s.rotateLock.Unlock()
		s.stopped = true
		if s.timer != nil {
			s.timer.Stop()
		}
		if s.payload != nil {
			for _, items := range []map[K]*Item{s.storage1, s.storage2} {
				for _, item := range items {
					if item.stopAfterFunc != nil {
						item.stopAfterFunc()
					}
				}
				clear(items)
			}
			if s.metricsEnabled {
				s.gaugeCount.Set(0)
			}
			s.payload.Stop(ctx)
		}
	})
}

// The lifetime and per-key lock are shared with HashMap. External stores only
// replace the value groups, so no message payload remains in the lookup map.
func (s *keyedJoinStorage[K]) readValues(ctx context.Context, item *Item) ([][]interface{}, error) {
	if s.payload == nil {
		return item.values, nil
	}
	if !item.payloadSaved {
		return nil, nil
	}
	data, err := s.payload.Get(ctx, item.payloadID)
	if err != nil {
		return nil, fmt.Errorf("read join values: %w", err)
	}
	return decodeJoinValues(data, s.serializer)
}

func (s *keyedJoinStorage[K]) writeValues(ctx context.Context, item *Item, values [][]interface{}, ttl time.Duration, renew bool) error {
	if s.payload == nil {
		item.values = values
		return nil
	}
	data, err := encodeJoinValues(values, s.serializer)
	if err != nil {
		return err
	}
	remaining := time.Duration(0)
	if !item.deadline.IsZero() {
		remaining = time.Until(item.deadline)
	}
	if renew && ttl > remaining {
		remaining = ttl
	}
	// Record a potentially ambiguous write as well, so completion can clean it.
	item.payloadSaved = true
	if err = s.payload.Put(ctx, item.payloadID, data, remaining); err != nil {
		return fmt.Errorf("write join values: %w", err)
	}
	return nil
}

func (s *keyedJoinStorage[K]) deleteValues(ctx context.Context, item *Item) error {
	if s.payload == nil || !item.payloadSaved {
		return nil
	}
	if err := s.payload.Delete(ctx, item.payloadID); err != nil {
		return fmt.Errorf("delete join values: %w", err)
	}
	item.payloadSaved = false
	return nil
}

func (s *keyedJoinStorage[K]) reportError(ctx context.Context, callback JoinValueFunc, err error) {
	if s.errorsTotal != nil {
		s.errorsTotal.Inc(ctx)
	}
	s.environment.Log().Error(ctx, "join storage failure", log.Str("stream", s.config.GetName()), log.Err(err))
	callback(nil, err)
}
