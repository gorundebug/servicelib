/*
 * Copyright (c) 2026 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 * Licensed under the MIT License. See LICENSE for details.
 */

package temporal

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"sort"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/gorundebug/servicelib/runtime"
	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/environment"
	"github.com/gorundebug/servicelib/runtime/environment/log"
	"github.com/gorundebug/servicelib/runtime/environment/metrics"
	"github.com/gorundebug/servicelib/runtime/environment/tracing"
	"github.com/gorundebug/servicelib/runtime/pool"
	"github.com/gorundebug/servicelib/runtime/serde"
)

// WorkflowEnvironment executes the ordinary ServiceLib graph inside one
// Temporal Workflow isolate. It owns no process resources: no sockets, config
// watcher, exporter, OS goroutine pool, or connector is started here.
type WorkflowEnvironment struct {
	runtime.ServiceApp

	workflowCtx workflow.Context
	metrics     metrics.Metrics
	logger      log.Logger
	tracing     tracing.Tracing
	taskPools   map[string]*workflowPool
	priority    map[string]*workflowPool
	parallel    int
	failure     error
	failureCh   workflow.Channel
	started     bool
}

type workflowExecutionContextKey struct{}

// WorkflowTelemetryPolicy is part of the serialized Workflow input. It must
// not be recomputed from process environment during a replay.
type WorkflowTelemetryPolicy struct {
	NoopMetrics bool `json:"noopMetrics,omitempty"`
	NoopTracing bool `json:"noopTracing,omitempty"`
}

func withWorkflowExecutionContext(ctx context.Context, workflowCtx workflow.Context) context.Context {
	ctx = context.WithValue(ctx, workflowExecutionContextKey{}, workflowCtx)
	if state, ok := ctx.Value(workflowSubmissionContextKey{}).(workflowSubmissionContext); ok {
		state.workflowCtx = workflowCtx
		ctx = context.WithValue(ctx, workflowSubmissionContextKey{}, state)
	}
	return ctx
}

func workflowExecutionContext(ctx context.Context, fallback workflow.Context) workflow.Context {
	if ctx != nil {
		if current, ok := ctx.Value(workflowExecutionContextKey{}).(workflow.Context); ok {
			return current
		}
	}
	return fallback
}

func NewWorkflowEnvironment(
	ctx workflow.Context,
	runtimeConfig *config.RuntimeConfig,
	serviceID int,
	telemetry ...WorkflowTelemetryPolicy,
) (*WorkflowEnvironment, error) {
	if ctx == nil {
		return nil, fmt.Errorf("Temporal Workflow context is nil")
	}
	if runtimeConfig == nil {
		return nil, fmt.Errorf("Temporal Workflow runtime config is nil")
	}
	for _, stream := range runtimeConfig.GetConfig().GetStreams() {
		if stream.GetIdService() != serviceID {
			continue
		}
		switch join := stream.(type) {
		case *config.JoinStreamConfig:
			if join.JoinStorage == nil || join.JoinStorage.HashMap == nil {
				return nil, fmt.Errorf("Temporal Workflow join %q requires HashMap storage", join.Name)
			}
		case *config.MultiJoinStreamConfig:
			if join.JoinStorage == nil || join.JoinStorage.HashMap == nil {
				return nil, fmt.Errorf("Temporal Workflow join %q requires HashMap storage", join.Name)
			}
		}
	}
	policy := WorkflowTelemetryPolicy{}
	if len(telemetry) != 0 {
		policy = telemetry[0]
	}
	var workflowMetrics metrics.Metrics
	if policy.NoopMetrics {
		workflowMetrics = metrics.NewNoopMetricsEngine().Metrics()
	} else {
		workflowMetrics = newWorkflowMetrics(ctx)
	}
	var workflowTracing tracing.Tracing
	if !policy.NoopTracing {
		workflowTracing = newWorkflowTracing(ctx)
	}
	env := &WorkflowEnvironment{
		workflowCtx: ctx,
		metrics:     workflowMetrics,
		logger:      newWorkflowLogger(ctx),
		tracing:     workflowTracing,
		failureCh:   workflow.NewBufferedChannel(ctx, 1),
		taskPools:   make(map[string]*workflowPool),
		priority:    make(map[string]*workflowPool),
	}
	if err := env.ServiceApp.InitIsolatedGraphRuntime(runtimeConfig, env, serviceID); err != nil {
		return nil, err
	}
	return env, nil
}

// BindRuntimeEnvironment lets a generated service wrapper provide its custom
// serde implementation while preserving this Workflow-owned runtime core. It
// must be called before graph construction.
func (env *WorkflowEnvironment) BindRuntimeEnvironment(actual runtime.RuntimeEnvironment) error {
	if env.started {
		return fmt.Errorf("cannot rebind a started Temporal Workflow environment")
	}
	serviceID := env.ServiceConfig().ID
	return env.ServiceApp.InitIsolatedGraphRuntime(env.RuntimeConfig(), actual, serviceID)
}

func (env *WorkflowEnvironment) Metrics() metrics.Metrics { return env.metrics }
func (env *WorkflowEnvironment) Tracing() tracing.Tracing { return env.tracing }
func (env *WorkflowEnvironment) Log() log.Logger          { return env.logger }
func (env *WorkflowEnvironment) ServiceDependencies() environment.ServiceDependencies {
	return nil
}
func (env *WorkflowEnvironment) MetricsEngine() metrics.MetricsEngine { return nil }
func (env *WorkflowEnvironment) TracingEngine() tracing.TracingEngine { return nil }
func (env *WorkflowEnvironment) HasCustomHTTPServer() bool            { return true }
func (env *WorkflowEnvironment) ServiceInit() error                   { return nil }
func (env *WorkflowEnvironment) ReloadConfig()                        {}
func (env *WorkflowEnvironment) Release(context.Context)              {}

func (env *WorkflowEnvironment) RegisterHTTPHandler(string, http.Handler) {
	panic("HTTP handlers are unavailable in a Temporal Workflow")
}

func (env *WorkflowEnvironment) GetSerde(reflect.Type) (serde.Serializer, error) {
	return nil, nil
}

func (env *WorkflowEnvironment) Delay(
	ctx context.Context,
	duration time.Duration,
	fn func(),
) error {
	if err := workflow.Sleep(workflowExecutionContext(ctx, env.workflowCtx), duration); err != nil {
		return err
	}
	fn()
	return nil
}

func (env *WorkflowEnvironment) RunParallel(ctx context.Context, fn func()) {
	env.RunParallelWithContext(ctx, func(context.Context) { fn() })
}

func (env *WorkflowEnvironment) RunParallelWithContext(ctx context.Context, fn func(context.Context)) {
	env.parallel++
	workflow.Go(workflowExecutionContext(ctx, env.workflowCtx), func(parallelCtx workflow.Context) {
		defer func() { env.parallel-- }()
		defer func() {
			if recovered := recover(); recovered != nil {
				env.recordFailure(recovered)
			}
		}()
		fn(withWorkflowExecutionContext(ctx, parallelCtx))
	})
}

// NewSubStreamExecution keeps completion local to the Workflow isolate. Its
// state is rebuilt during replay; neither pointers nor callbacks enter history.
func (env *WorkflowEnvironment) NewSubStreamExecution(ctx context.Context) (runtime.SubStreamExecution, error) {
	workflowCtx, ok := ctx.Value(workflowExecutionContextKey{}).(workflow.Context)
	if !ok || workflowCtx == nil {
		return nil, fmt.Errorf("SubStream requires a current Temporal Workflow execution context")
	}
	execution := &workflowSubStreamExecution{env: env, caller: ctx, workflowCtx: workflowCtx}
	if err := execution.currentError(); err != nil {
		return nil, err
	}
	return execution, nil
}

// Only Workflow coroutines access this state. active is a cooperative lock:
// a yielding collector never holds a native mutex across Workflow operations.
type workflowSubStreamExecution struct {
	env         *WorkflowEnvironment
	caller      context.Context
	workflowCtx workflow.Context
	active      bool
	closed      bool
	completed   bool
	err         error
}

func (s *workflowSubStreamExecution) currentError() error {
	if s.env.failure != nil {
		return s.env.failure
	}
	if err := s.workflowCtx.Err(); err != nil {
		return err
	}
	if err := s.caller.Err(); err != nil {
		return err
	}
	if deadline, ok := s.caller.Deadline(); ok && !workflow.Now(s.workflowCtx).Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

func (s *workflowSubStreamExecution) await(ctx workflow.Context, ready func() bool) error {
	if s.env.failure != nil {
		return s.env.failure
	}
	if ready() {
		return nil
	}
	if err := s.currentError(); err != nil {
		return err
	}
	condition := func() bool { return ready() || s.currentError() != nil }
	var err error
	if deadline, ok := s.caller.Deadline(); ok {
		var signalled bool
		signalled, err = workflow.AwaitWithTimeout(ctx, deadline.Sub(workflow.Now(ctx)), condition)
		if err == nil && !signalled {
			err = context.DeadlineExceeded
		}
	} else {
		err = workflow.Await(ctx, condition)
	}
	if s.env.failure != nil {
		return s.env.failure
	}
	if ready() {
		return nil
	}
	if current := s.currentError(); current != nil {
		return current
	}
	return err
}

func (s *workflowSubStreamExecution) Deliver(ctx context.Context, callback func(context.Context) bool) {
	if s.closed {
		return
	}
	current := workflowExecutionContext(ctx, s.workflowCtx)
	err := s.currentError()
	if err == nil {
		err = s.await(current, func() bool { return s.closed || !s.active })
	}
	if s.closed {
		return
	}
	if err == nil {
		err = s.currentError()
	}
	if err != nil {
		s.err, s.closed = err, true
		return
	}
	s.active = true
	defer func() { s.active = false }()
	// Restore outer SubStream bindings without restoring its suspended
	// coroutine: nested Activities, child Workflows and waits must use current.
	if callback(withWorkflowExecutionContext(s.caller, current)) {
		s.completed, s.closed = true, true
	}
}

func (s *workflowSubStreamExecution) Wait() error {
	err := s.await(s.workflowCtx, func() bool { return s.closed })
	// Cancellation can arrive while a collector is yielding. Drain it before
	// returning and preserve successful completion if it won that race.
	s.Close()
	if s.env.failure != nil {
		return s.env.failure
	}
	if s.completed {
		return nil
	}
	if s.err != nil {
		return s.err
	}
	return err
}

func (s *workflowSubStreamExecution) Close() {
	s.closed = true
	if !s.active {
		return
	}
	ctx, cancel := workflow.NewDisconnectedContext(s.workflowCtx)
	defer cancel()
	if err := workflow.Await(ctx, func() bool { return !s.active }); err != nil {
		panic(fmt.Errorf("wait for SubStream collector completion: %w", err))
	}
}

func (env *WorkflowEnvironment) GetTaskPool(name string) pool.TaskPool {
	if existing := env.taskPools[name]; existing != nil {
		return existing
	}
	created := env.makePool(name, false)
	env.taskPools[name] = created
	return created
}

func (env *WorkflowEnvironment) GetPriorityTaskPool(name string) pool.PriorityTaskPool {
	if existing := env.priority[name]; existing != nil {
		return workflowPriorityPool{existing}
	}
	created := env.makePool(name, true)
	env.priority[name] = created
	return workflowPriorityPool{created}
}

func (env *WorkflowEnvironment) makePool(name string, priority bool) *workflowPool {
	cfg := env.RuntimeConfig().GetPoolByName(name)
	if cfg == nil {
		panic(fmt.Sprintf("Temporal Workflow pool %q not found", name))
	}
	return &workflowPool{
		ctx: env.workflowCtx, name: name,
		executors: max(1, cfg.ExecutorsCount), priority: priority,
		metricsEnabled: !metrics.IsNoop(env.metrics),
		metrics:        makeWorkflowPoolMetrics(env.metrics, env.ServiceName(), name, priority),
		recordFailure:  env.recordFailure,
	}
}

func makeWorkflowPoolMetrics(
	metricSet metrics.Metrics,
	service string,
	name string,
	priority bool,
) workflowPoolMetrics {
	prefix := "task_pool"
	description := "task pool"
	if priority {
		prefix = "priority_task_pool"
		description = "priority task pool"
	}
	scope := metricSet.Scope(prefix, metrics.Labels{"service": service, "name": name})
	return workflowPoolMetrics{
		queueLength:        mustWorkflowGauge(scope, "queue_length", description+" wait queue length"),
		executorsTarget:    mustWorkflowGauge(scope, "executors_target", "Desired number of "+description+" executors"),
		executorsAllocated: mustWorkflowGauge(scope, "executors_allocated", "Number of live "+description+" executors"),
		executorsBusy:      mustWorkflowGauge(scope, "executors_busy", "Number of "+description+" executors running callbacks"),
		tasksTotal:         mustWorkflowCounter(scope, "tasks_total", "Total number of tasks executed by "+description, nil),
		executionDuration:  mustWorkflowHistogram(scope, "task_execution_duration_seconds", "Task execution duration in seconds"),
		taskRejected:       mustWorkflowCounter(scope, "events_total", "Total number of events in "+description, metrics.Labels{"event": "task_rejected"}),
	}
}

func mustWorkflowGauge(scope metrics.MetricsScope, name, help string) metrics.Int64Gauge {
	value, err := scope.Gauge(name, help, nil)
	if err != nil {
		panic(fmt.Errorf("register Temporal Workflow gauge %q: %w", name, err))
	}
	return value
}

func mustWorkflowCounter(
	scope metrics.MetricsScope,
	name, help string,
	labels metrics.Labels,
) metrics.Int64Counter {
	value, err := scope.Counter(name, help, labels)
	if err != nil {
		panic(fmt.Errorf("register Temporal Workflow counter %q: %w", name, err))
	}
	return value
}

func mustWorkflowHistogram(
	scope metrics.MetricsScope,
	name, help string,
) metrics.Float64Histogram {
	value, err := scope.Histogram(name, help, nil)
	if err != nil {
		panic(fmt.Errorf("register Temporal Workflow histogram %q: %w", name, err))
	}
	return value
}

func (env *WorkflowEnvironment) Start(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("Temporal Workflow lifecycle context is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if env.started {
		return nil
	}
	info := workflow.GetInfo(env.workflowCtx)
	env.logger.Info(
		ctx,
		"temporal workflow graph started",
		log.Str("workflow_id", info.WorkflowExecution.ID),
		log.Str("workflow_type", info.WorkflowType.Name),
	)
	if err := env.ServiceApp.BuildRegisteredStreams(); err != nil {
		return err
	}
	for _, item := range sortedWorkflowPools(env.taskPools) {
		if err := item.Start(ctx); err != nil {
			return err
		}
	}
	for _, item := range sortedWorkflowPools(env.priority) {
		if err := item.Start(ctx); err != nil {
			return err
		}
	}
	env.started = true
	return nil
}

func (env *WorkflowEnvironment) Stop(ctx context.Context) {
	if ctx == nil {
		panic("Temporal Workflow lifecycle context is nil")
	}
	if !env.started {
		return
	}
	if env.failure != nil {
		for _, item := range sortedWorkflowPools(env.taskPools) {
			item.abort()
		}
		for _, item := range sortedWorkflowPools(env.priority) {
			item.abort()
		}
		env.started = false
		return
	}
	if err := env.AwaitWorkflowGraph(workflowExecutionContext(ctx, env.workflowCtx)); err != nil {
		panic(fmt.Errorf("wait for Temporal Workflow graph quiescence: %w", err))
	}
	for _, item := range sortedWorkflowPools(env.taskPools) {
		item.Stop(ctx)
	}
	for _, item := range sortedWorkflowPools(env.priority) {
		item.Stop(ctx)
	}
	env.started = false
}

// AwaitWorkflowGraph waits until all asynchronous graph callers have become
// quiescent or returns the first deterministic graph failure. Temporal input
// endpoints use it as their completion boundary, so a result cannot race a
// failed TaskPool, PriorityTaskPool or ParallelCall branch.
func (env *WorkflowEnvironment) AwaitWorkflowGraph(ctx workflow.Context) error {
	if err := workflow.Await(ctx, func() bool {
		return env.failure != nil || env.workflowGraphQuiescent()
	}); err != nil {
		return err
	}
	return env.failure
}

// WorkflowFailureChannel wakes a Workflow endpoint waiting for its result
// when an asynchronous graph caller fails or requests Continue-As-New.
func (env *WorkflowEnvironment) WorkflowFailureChannel() workflow.ReceiveChannel {
	return env.failureCh
}

// WorkflowFailure returns the first failure recorded by this isolated graph.
func (env *WorkflowEnvironment) WorkflowFailure() error { return env.failure }

func (env *WorkflowEnvironment) workflowGraphQuiescent() bool {
	if env.parallel != 0 {
		return false
	}
	for _, item := range env.taskPools {
		if item.pending != 0 {
			return false
		}
	}
	for _, item := range env.priority {
		if item.pending != 0 {
			return false
		}
	}
	return true
}

func (env *WorkflowEnvironment) recordFailure(value any) {
	if env.failure != nil {
		return
	}
	if err, ok := value.(error); ok {
		env.failure = err
	} else {
		env.failure = fmt.Errorf("Temporal Workflow graph panic: %v", value)
	}
	env.failureCh.SendAsync(struct{}{})
}

func sortedWorkflowPools(values map[string]*workflowPool) []*workflowPool {
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)
	result := make([]*workflowPool, 0, len(names))
	for _, name := range names {
		result = append(result, values[name])
	}
	return result
}

type workflowTask struct {
	ctx      context.Context
	priority int
	sequence uint64
	fn       func(context.Context)
}

type workflowPoolMetrics struct {
	queueLength        metrics.Int64Gauge
	executorsTarget    metrics.Int64Gauge
	executorsAllocated metrics.Int64Gauge
	executorsBusy      metrics.Int64Gauge
	tasksTotal         metrics.Int64Counter
	executionDuration  metrics.Float64Histogram
	taskRejected       metrics.Int64Counter
}

type workflowPool struct {
	ctx            workflow.Context
	name           string
	executors      int
	priority       bool
	metricsEnabled bool
	metrics        workflowPoolMetrics
	queue          []workflowTask
	sequence       uint64
	pending        int
	workers        int
	started        bool
	stopped        bool
	recordFailure  func(any)
}

func (p *workflowPool) GetName() string        { return p.name }
func (p *workflowPool) GetExecutorsCount() int { return p.executors }

func (p *workflowPool) Start(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("Temporal Workflow pool context is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.started {
		return pool.ErrPoolAlreadyStarted
	}
	if p.stopped {
		return pool.ErrPoolStopped
	}
	p.started = true
	p.workers = p.executors
	if p.metricsEnabled {
		p.metrics.executorsTarget.Set(int64(p.executors))
		p.metrics.executorsAllocated.Set(int64(p.executors))
	}
	for range p.executors {
		workflow.Go(workflowExecutionContext(ctx, p.ctx), p.run)
	}
	return nil
}

func (p *workflowPool) run(ctx workflow.Context) {
	defer func() {
		p.workers--
		if p.metricsEnabled {
			p.metrics.executorsAllocated.Dec()
		}
	}()
	for {
		if err := workflow.Await(ctx, func() bool {
			return len(p.queue) != 0 || p.stopped
		}); err != nil {
			return
		}
		if len(p.queue) == 0 && p.stopped {
			return
		}
		task := p.queue[0]
		p.queue = p.queue[1:]
		if p.metricsEnabled {
			p.metrics.queueLength.Dec()
			p.metrics.executorsBusy.Inc()
		}
		var started time.Time
		if p.metricsEnabled {
			started = workflow.Now(ctx)
		}
		failure := runWorkflowTask(task.fn, withWorkflowExecutionContext(task.ctx, ctx))
		if p.metricsEnabled {
			p.metrics.executorsBusy.Dec()
		}
		p.pending--
		if failure != nil {
			if p.recordFailure == nil {
				panic(failure)
			}
			p.recordFailure(failure)
			return
		}
		if p.metricsEnabled {
			p.metrics.tasksTotal.Inc(task.ctx)
			p.metrics.executionDuration.Observe(task.ctx, workflow.Now(ctx).Sub(started).Seconds())
		}
	}
}

func runWorkflowTask(fn func(context.Context), ctx context.Context) (failure any) {
	defer func() { failure = recover() }()
	fn(ctx)
	return nil
}

func (p *workflowPool) Stop(ctx context.Context) {
	if ctx == nil {
		panic("Temporal Workflow pool context is nil")
	}
	workflowCtx := workflowExecutionContext(ctx, p.ctx)
	if p.stopped {
		return
	}
	if err := workflow.Await(workflowCtx, func() bool { return p.pending == 0 }); err != nil {
		panic(fmt.Errorf("wait for Temporal Workflow pool %q: %w", p.name, err))
	}
	p.stopped = true
	if err := workflow.Await(workflowCtx, func() bool { return p.workers == 0 }); err != nil {
		panic(fmt.Errorf("stop Temporal Workflow pool %q: %w", p.name, err))
	}
}

func (p *workflowPool) abort() {
	if p.stopped {
		return
	}
	p.pending -= len(p.queue)
	p.queue = nil
	if p.metricsEnabled {
		p.metrics.queueLength.Set(0)
	}
	p.stopped = true
}

func (p *workflowPool) AddTask(ctx context.Context, fn func()) error {
	return p.add(ctx, 0, func(context.Context) { fn() })
}

func (p *workflowPool) AddTaskWithContext(
	ctx context.Context,
	fn func(context.Context),
) error {
	return p.add(ctx, 0, fn)
}

func (p *workflowPool) AddTaskWithPriority(
	ctx context.Context,
	priority int,
	fn func(),
) error {
	return p.add(ctx, priority, func(context.Context) { fn() })
}

func (p *workflowPool) add(
	ctx context.Context,
	priority int,
	fn func(context.Context),
) error {
	if err := ctx.Err(); err != nil {
		if p.metricsEnabled {
			p.metrics.taskRejected.Inc(ctx)
		}
		return err
	}
	if !p.started || p.stopped {
		if p.metricsEnabled {
			p.metrics.taskRejected.Inc(ctx)
		}
		return pool.ErrPoolStopped
	}
	task := workflowTask{ctx: ctx, priority: priority, sequence: p.sequence, fn: fn}
	p.sequence++
	p.queue = append(p.queue, task)
	if p.priority {
		sort.SliceStable(p.queue, func(i, j int) bool {
			if p.queue[i].priority != p.queue[j].priority {
				return p.queue[i].priority < p.queue[j].priority
			}
			return p.queue[i].sequence < p.queue[j].sequence
		})
	}
	p.pending++
	if p.metricsEnabled {
		p.metrics.queueLength.Inc()
	}
	return nil
}

type workflowPriorityPool struct{ *workflowPool }

func (p workflowPriorityPool) AddTask(ctx context.Context, priority int, fn func()) error {
	return p.AddTaskWithPriority(ctx, priority, fn)
}

func (p workflowPriorityPool) AddTaskWithContext(
	ctx context.Context,
	priority int,
	fn func(context.Context),
) error {
	return p.add(ctx, priority, fn)
}

var _ runtime.RuntimeEnvironment = (*WorkflowEnvironment)(nil)
var _ runtime.SubStreamExecutionEnvironment = (*WorkflowEnvironment)(nil)
var _ runtime.SubStreamExecution = (*workflowSubStreamExecution)(nil)
var _ pool.TaskPool = (*workflowPool)(nil)
var _ pool.ContextTaskPool = (*workflowPool)(nil)
var _ pool.PriorityTaskPool = workflowPriorityPool{}
var _ pool.ContextPriorityTaskPool = workflowPriorityPool{}
