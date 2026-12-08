// Package routing contains the backend registry, health checker, and routing policies.
package routing

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type Backend struct {
	ID, Addr                      string
	healthy                       atomic.Bool
	ejectedUntil, consecFail      atomic.Int64
	active                        atomic.Int64
	completed, errors, selections atomic.Uint64
	ewma                          *EWMA
}
type Snapshot struct {
	ID          string  `json:"id"`
	Addr        string  `json:"addr"`
	Healthy     bool    `json:"healthy"`
	Ejected     bool    `json:"ejected"`
	Active      int64   `json:"active"`
	Completed   uint64  `json:"completed"`
	Errors      uint64  `json:"errors"`
	Selections  uint64  `json:"selections"`
	EWMASeconds float64 `json:"ewma_seconds"`
	Samples     uint64  `json:"ewma_samples"`
}

func NewBackend(id, addr string, alpha float64) (*Backend, error) {
	e, err := NewEWMA(alpha)
	if err != nil {
		return nil, err
	}
	b := &Backend{ID: id, Addr: addr, ewma: e}
	b.healthy.Store(true)
	return b, nil
}
func (b *Backend) SetHealthy(v bool)           { b.healthy.Store(v) }
func (b *Backend) Healthy() bool               { return b.healthy.Load() }
func (b *Backend) Ejected(now time.Time) bool  { return now.UnixNano() < b.ejectedUntil.Load() }
func (b *Backend) Eligible(now time.Time) bool { return b.Healthy() && !b.Ejected(now) }
func (b *Backend) Active() int64               { return b.active.Load() }
func (b *Backend) EWMA() *EWMA                 { return b.ewma }
func (b *Backend) Snapshot(now time.Time) Snapshot {
	v, n, _ := b.ewma.Value()
	return Snapshot{ID: b.ID, Addr: b.Addr, Healthy: b.Healthy(), Ejected: b.Ejected(now), Active: b.active.Load(), Completed: b.completed.Load(), Errors: b.errors.Load(), Selections: b.selections.Load(), EWMASeconds: v.Seconds(), Samples: n}
}

const PolicyRoundRobin, PolicyP2CLeastRequests, PolicyEWMAP2C = "round-robin", "p2c-least-requests", "ewma-p2c"

var Policies = []string{PolicyRoundRobin, PolicyP2CLeastRequests, PolicyEWMAP2C}
var ErrNoHealthyBackends = errors.New("no healthy backends available")

type Policy interface {
	Name() string
	Pick(candidates []*Backend, now time.Time) *Backend
}
type Outcome int

const (
	OutcomeOK Outcome = iota
	OutcomeBackendFailure
	OutcomeAppError
	OutcomeCanceled
)

func (o Outcome) String() string {
	return [...]string{"ok", "backend_failure", "app_error", "canceled"}[o]
}

type Observer interface {
	OnSelect(b *Backend, selection time.Duration)
	OnComplete(b *Backend, o Outcome, latency time.Duration)
}
type BalancerConfig struct {
	ErrorPenalty, EjectFor time.Duration
	EjectAfterFailures     int
	Clock                  func() time.Time
	Observer               Observer
}
type Balancer struct {
	backends []*Backend
	byID     map[string]*Backend
	policy   Policy
	cfg      BalancerConfig
	now      func() time.Time
}

func NewBalancer(backends []*Backend, p Policy, cfg BalancerConfig) (*Balancer, error) {
	if len(backends) == 0 || p == nil {
		return nil, errors.New("at least one backend and policy are required")
	}
	b := &Balancer{backends: backends, byID: make(map[string]*Backend, len(backends)), policy: p, cfg: cfg, now: cfg.Clock}
	if b.now == nil {
		b.now = time.Now
	}
	for _, be := range backends {
		if _, dup := b.byID[be.ID]; dup {
			return nil, fmt.Errorf("duplicate backend id %q", be.ID)
		}
		b.byID[be.ID] = be
	}
	return b, nil
}
func (b *Balancer) Policy() string             { return b.policy.Name() }
func (b *Balancer) Backends() []*Backend       { return b.backends }
func (b *Balancer) Backend(id string) *Backend { return b.byID[id] }
func (b *Balancer) Snapshots() []Snapshot {
	now, out := b.now(), make([]Snapshot, len(b.backends))
	for i, be := range b.backends {
		out[i] = be.Snapshot(now)
	}
	return out
}
func (b *Balancer) Acquire(ctx context.Context) (*Lease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t0, now, cands := time.Now(), b.now(), make([]*Backend, 0, len(b.backends))
	for _, be := range b.backends {
		if be.Eligible(now) {
			cands = append(cands, be)
		}
	}
	if len(cands) == 0 {
		return nil, ErrNoHealthyBackends
	}
	chosen := b.policy.Pick(cands, now)
	chosen.active.Add(1)
	chosen.selections.Add(1)
	if b.cfg.Observer != nil {
		b.cfg.Observer.OnSelect(chosen, time.Since(t0))
	}
	return &Lease{b: b, be: chosen, start: now}, nil
}

type Lease struct {
	b     *Balancer
	be    *Backend
	start time.Time
	once  sync.Once
}

func (l *Lease) Backend() *Backend { return l.be }
func (l *Lease) Done(o Outcome) (latency time.Duration) {
	l.once.Do(func() {
		now, be := l.b.now(), l.be
		latency = now.Sub(l.start)
		be.active.Add(-1)
		be.completed.Add(1)
		if o != OutcomeOK {
			be.errors.Add(1)
		}
		switch o {
		case OutcomeOK:
			be.consecFail.Store(0)
			be.ewma.Observe(latency, now)
		case OutcomeBackendFailure:
			be.ewma.Observe(max(latency, l.b.cfg.ErrorPenalty), now)
			if n := be.consecFail.Add(1); l.b.cfg.EjectAfterFailures > 0 && n >= int64(l.b.cfg.EjectAfterFailures) {
				be.ejectedUntil.Store(now.Add(l.b.cfg.EjectFor).UnixNano())
				be.consecFail.Store(0)
			}
		case OutcomeAppError:
			be.consecFail.Store(0)
		}
		if l.b.cfg.Observer != nil {
			l.b.cfg.Observer.OnComplete(be, o, latency)
		}
	})
	return latency
}

type Spec struct{ ID, Addr string }

func BuildBackends(specs []Spec, alpha float64) ([]*Backend, error) {
	out := make([]*Backend, 0, len(specs))
	for _, s := range specs {
		b, err := NewBackend(s.ID, s.Addr, alpha)
		if s.ID == "" || s.Addr == "" || err != nil {
			return nil, fmt.Errorf("invalid backend spec %+v: %v", s, err)
		}
		out = append(out, b)
	}
	return out, nil
}
func NewPolicy(name string, seed int64, score ScoreConfig) (Policy, error) {
	switch name {
	case PolicyRoundRobin:
		return NewRoundRobin(), nil
	case PolicyP2CLeastRequests:
		return NewP2CLeastRequests(NewRand(seed)), nil
	case PolicyEWMAP2C:
		return NewEWMAP2C(NewRand(seed), score)
	}
	return nil, fmt.Errorf("unknown routing policy %q (supported: %v)", name, Policies)
}

type CheckFunc func(ctx context.Context, b *Backend) error
type HealthConfig struct {
	Interval, Timeout                    time.Duration
	UnhealthyThreshold, HealthyThreshold int
}
type HealthChecker struct {
	cfg      HealthConfig
	backends []*Backend
	check    CheckFunc
	wg       sync.WaitGroup
	cancel   context.CancelFunc
	onChange func(b *Backend, healthy bool)
}

func NewHealthChecker(cfg HealthConfig, backends []*Backend, check CheckFunc, onChange func(*Backend, bool)) *HealthChecker {
	return &HealthChecker{cfg: cfg, backends: backends, check: check, onChange: onChange}
}
func (h *HealthChecker) Start(ctx context.Context) {
	ctx, h.cancel = context.WithCancel(ctx)
	for _, b := range h.backends {
		h.wg.Add(1)
		go h.loop(ctx, b)
	}
}
func (h *HealthChecker) Stop() {
	if h.cancel != nil {
		h.cancel()
	}
	h.wg.Wait()
}
func (h *HealthChecker) loop(ctx context.Context, b *Backend) {
	defer h.wg.Done()
	okStreak, failStreak, t := 0, 0, time.NewTicker(h.cfg.Interval)
	defer t.Stop()
	for {
		cctx, cancel := context.WithTimeout(ctx, h.cfg.Timeout)
		err := h.check(cctx, b)
		cancel()
		if ctx.Err() != nil {
			return
		}
		next := b.Healthy()
		if err == nil {
			okStreak, failStreak, next = okStreak+1, 0, next || okStreak+1 >= h.cfg.HealthyThreshold
		} else {
			failStreak, okStreak, next = failStreak+1, 0, next && failStreak+1 < h.cfg.UnhealthyThreshold
		}
		if next != b.Healthy() {
			b.SetHealthy(next)
			if h.onChange != nil {
				h.onChange(b, next)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

type Rand interface {
	Intn(n int) int
	Float64() float64
}
type lockedRand struct {
	mu sync.Mutex
	r  *rand.Rand
}

func NewRand(seed int64) Rand { return &lockedRand{r: rand.New(rand.NewSource(seed))} }
func (l *lockedRand) Intn(n int) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.r.Intn(n)
}
func (l *lockedRand) Float64() float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.r.Float64()
}
func sampleTwo(c []*Backend, r Rand) (*Backend, *Backend) {
	if len(c) == 1 {
		return c[0], c[0]
	}
	i, j := r.Intn(len(c)), r.Intn(len(c)-1)
	if j >= i {
		j++
	}
	return c[i], c[j]
}
func p2cPick[T int64 | float64](c []*Backend, r Rand, score func(*Backend) T) *Backend {
	a, b := sampleTwo(c, r)
	if a == b {
		return a
	}
	if sa, sb := score(a), score(b); sa < sb || (sa == sb && r.Intn(2) == 0) {
		return a
	}
	return b
}

type EWMA struct {
	mu                  sync.Mutex
	restartAfter, value time.Duration
	alpha               float64
	samples             uint64
	last                time.Time
}

func NewEWMA(alpha float64) (*EWMA, error) {
	if !(alpha > 0 && alpha <= 1) {
		return nil, fmt.Errorf("ewma alpha must be in (0,1], got %v", alpha)
	}
	return &EWMA{alpha: alpha}, nil
}
func (e *EWMA) SetRestartAfter(d time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.restartAfter = d
}
func (e *EWMA) Observe(sample time.Duration, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.value = time.Duration(e.alpha*float64(sample) + (1-e.alpha)*float64(e.value))
	if e.samples == 0 || (e.restartAfter > 0 && now.Sub(e.last) > e.restartAfter) {
		e.value = sample
	}
	e.samples, e.last = e.samples+1, now
}
func (e *EWMA) Value() (time.Duration, uint64, time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.value, e.samples, e.last
}
func (e *EWMA) Fresh(now time.Time, staleAfter time.Duration) (time.Duration, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.value, e.samples > 0 && (staleAfter <= 0 || now.Sub(e.last) <= staleAfter)
}
func (e *EWMA) Reset() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.value, e.samples, e.last = 0, 0, time.Time{}
}

type RoundRobin struct{ cursor atomic.Uint64 }

func NewRoundRobin() *RoundRobin { return &RoundRobin{} }
func (*RoundRobin) Name() string { return PolicyRoundRobin }
func (r *RoundRobin) Pick(c []*Backend, _ time.Time) *Backend {
	return c[(r.cursor.Add(1)-1)%uint64(len(c))]
}

type P2CLeastRequests struct{ rng Rand }

func NewP2CLeastRequests(r Rand) *P2CLeastRequests { return &P2CLeastRequests{rng: r} }
func (*P2CLeastRequests) Name() string             { return PolicyP2CLeastRequests }
func (p *P2CLeastRequests) Pick(c []*Backend, _ time.Time) *Backend {
	return p2cPick(c, p.rng, func(b *Backend) int64 { return b.active.Load() })
}

type UnknownPolicy string

const UnknownPeerMean, UnknownFixed UnknownPolicy = "peer-mean", "fixed"

type ScoreConfig struct {
	Epsilon        time.Duration `yaml:"epsilon"`
	ActiveWeight   float64       `yaml:"active_weight"`
	Unknown        UnknownPolicy `yaml:"unknown_latency"`
	InitialLatency time.Duration `yaml:"initial_latency"`
	StaleAfter     time.Duration `yaml:"stale_after"`
	ExploreProb    float64       `yaml:"explore_probability"`
}

func DefaultScoreConfig() ScoreConfig {
	return ScoreConfig{Epsilon: 100 * time.Microsecond, ActiveWeight: 1, Unknown: UnknownPeerMean, InitialLatency: 5 * time.Millisecond}
}
func (c ScoreConfig) Validate() error {
	for msg, bad := range map[string]bool{
		"score epsilon must be > 0": c.Epsilon <= 0, "score active_weight must be >= 0": c.ActiveWeight < 0, "score initial_latency must be > 0": c.InitialLatency <= 0, "score stale_after must be >= 0": c.StaleAfter < 0,
		"score explore_probability must be in [0,1]": c.ExploreProb < 0 || c.ExploreProb > 1, fmt.Sprintf("score unknown policy must be %q or %q, got %q", UnknownPeerMean, UnknownFixed, c.Unknown): c.Unknown != UnknownPeerMean && c.Unknown != UnknownFixed,
	} {
		if bad {
			return errors.New(msg)
		}
	}
	return nil
}

type EWMAP2C struct {
	rng Rand
	cfg ScoreConfig
}

func NewEWMAP2C(r Rand, cfg ScoreConfig) (*EWMAP2C, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &EWMAP2C{rng: r, cfg: cfg}, nil
}
func (*EWMAP2C) Name() string { return PolicyEWMAP2C }
func (p *EWMAP2C) Pick(c []*Backend, now time.Time) *Backend {
	if p.cfg.ExploreProb > 0 && len(c) > 1 && p.rng.Float64() < p.cfg.ExploreProb {
		return c[p.rng.Intn(len(c))]
	}
	return p2cPick(c, p.rng, func(b *Backend) float64 { return p.Score(b, c, now) })
}
func (p *EWMAP2C) Score(b *Backend, peers []*Backend, now time.Time) float64 {
	lat := p.cfg.InitialLatency.Seconds()
	if v, ok := b.ewma.Fresh(now, p.cfg.StaleAfter); ok {
		lat = v.Seconds()
	} else if p.cfg.Unknown == UnknownPeerMean {
		if m, ok := p.peerMean(peers, now); ok {
			lat = m
		}
	}
	return max(lat, p.cfg.Epsilon.Seconds()) * (1 + p.cfg.ActiveWeight*float64(b.active.Load()))
}
func (p *EWMAP2C) peerMean(c []*Backend, now time.Time) (float64, bool) {
	sum, n := 0.0, 0
	for _, x := range c {
		if v, ok := x.ewma.Fresh(now, p.cfg.StaleAfter); ok {
			sum += v.Seconds()
			n++
		}
	}
	return sum / float64(max(n, 1)), n > 0
}
