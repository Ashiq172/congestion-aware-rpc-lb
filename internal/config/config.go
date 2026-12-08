// Package config parses, defaults, and validates proxy/backend YAML and builds loggers.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/example/congestion-aware-rpc-lb/internal/routing"
)

type BackendRef struct {
	ID   string `yaml:"id"`
	Addr string `yaml:"addr"`
}
type LogConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}
type EWMAYAML struct {
	Alpha float64             `yaml:"alpha"`
	Score routing.ScoreConfig `yaml:"score"`
}
type PassiveYAML struct {
	EjectAfterFailures int           `yaml:"eject_after_failures"`
	EjectFor           time.Duration `yaml:"eject_for"`
	ErrorPenalty       time.Duration `yaml:"error_penalty"`
}
type HealthYAML struct {
	Enabled            bool          `yaml:"enabled"`
	Interval           time.Duration `yaml:"interval"`
	Timeout            time.Duration `yaml:"timeout"`
	UnhealthyThreshold int           `yaml:"unhealthy_threshold"`
	HealthyThreshold   int           `yaml:"healthy_threshold"`
}
type Proxy struct {
	Listen          string        `yaml:"listen"`
	MetricsListen   string        `yaml:"metrics_listen"`
	Policy          string        `yaml:"policy"`
	Seed            int64         `yaml:"seed"`
	Backends        []BackendRef  `yaml:"backends"`
	EWMA            EWMAYAML      `yaml:"ewma"`
	Passive         PassiveYAML   `yaml:"passive_health"`
	Health          HealthYAML    `yaml:"health"`
	Log             LogConfig     `yaml:"logging"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
}
type Backend struct {
	ID               string        `yaml:"id"`
	Listen           string        `yaml:"listen"`
	MetricsListen    string        `yaml:"metrics_listen"`
	MaxWork          time.Duration `yaml:"max_work"`
	FixedDelay       time.Duration `yaml:"fixed_delay"`
	MaxPayloadBytes  int           `yaml:"max_payload_bytes"`
	MaxResponseBytes int           `yaml:"max_response_bytes"`
	Log              LogConfig     `yaml:"logging"`
	ShutdownTimeout  time.Duration `yaml:"shutdown_timeout"`
}

func DefaultProxy() Proxy {
	return Proxy{Listen: "127.0.0.1:9000", MetricsListen: "127.0.0.1:9100", Policy: routing.PolicyEWMAP2C, Seed: 1, EWMA: EWMAYAML{Alpha: 0.3, Score: routing.DefaultScoreConfig()}, Passive: PassiveYAML{EjectAfterFailures: 5, EjectFor: 5 * time.Second, ErrorPenalty: 500 * time.Millisecond}, Health: HealthYAML{Enabled: true, Interval: time.Second, Timeout: 500 * time.Millisecond, UnhealthyThreshold: 2, HealthyThreshold: 2}, Log: LogConfig{Level: "info", Format: "text"}, ShutdownTimeout: 10 * time.Second}
}
func DefaultBackend() Backend {
	return Backend{ID: "backend-1", Listen: "127.0.0.1:9001", MetricsListen: "127.0.0.1:9201", MaxWork: 2 * time.Second, MaxPayloadBytes: 64 << 10, MaxResponseBytes: 1 << 20, Log: LogConfig{Level: "info", Format: "text"}, ShutdownTimeout: 10 * time.Second}
}
func (p Proxy) Score() routing.ScoreConfig { return p.EWMA.Score }

type validator []error

func (v *validator) check(bad bool, f string, a ...any) {
	if bad {
		*v = append(*v, fmt.Errorf(f, a...))
	}
}
func (v *validator) addr(pfx, a string) {
	if a == "" {
		v.check(true, "%s: address is empty", pfx)
	} else if _, _, err := net.SplitHostPort(a); err != nil {
		v.check(true, "%s: invalid host:port %q: %v", pfx, a, err)
	}
}
func (v *validator) err(pfx string, err error) { v.check(err != nil, "%s: %v", pfx, err) }
func (v *validator) addrs(listen, metrics string) {
	v.addr("listen", listen)
	if metrics != "" {
		v.addr("metrics_listen", metrics)
	}
}
func (p Proxy) Validate() error {
	var v validator
	v.addrs(p.Listen, p.MetricsListen)
	v.check(!slices.Contains(routing.Policies, p.Policy), "policy: unknown policy %q (supported: %s)", p.Policy, strings.Join(routing.Policies, ", "))
	v.check(len(p.Backends) == 0, "backends: at least one backend is required")
	seen := map[string]bool{}
	for i, b := range p.Backends {
		v.check(b.ID == "", "backends[%d].id is empty", i)
		v.check(seen[b.ID], "backends[%d]: duplicate id %q", i, b.ID)
		seen[b.ID] = true
		v.addr(fmt.Sprintf("backends[%d].addr", i), b.Addr)
	}
	v.check(!(p.EWMA.Alpha > 0 && p.EWMA.Alpha <= 1), "ewma.alpha must be in (0,1], got %v", p.EWMA.Alpha)
	v.err("ewma.score", p.Score().Validate())
	v.check(p.Passive.EjectAfterFailures < 0 || p.Passive.EjectFor < 0 || p.Passive.ErrorPenalty < 0, "passive_health values must be >= 0")
	v.check(p.Passive.EjectAfterFailures > 0 && p.Passive.EjectFor == 0, "passive_health.eject_for must be > 0 when eject_after_failures > 0")
	h := p.Health
	v.check(h.Enabled && (h.Interval <= 0 || h.Timeout <= 0 || h.UnhealthyThreshold < 1 || h.HealthyThreshold < 1), "health: interval/timeout must be > 0 and thresholds >= 1")
	v.check(h.Enabled && h.Interval > 0 && h.Timeout > 0 && h.Timeout > h.Interval, "health.timeout (%v) must not exceed health.interval (%v)", h.Timeout, h.Interval)
	v.check(p.ShutdownTimeout <= 0, "shutdown_timeout must be > 0")
	return errors.Join(v...)
}
func (b Backend) Validate() error {
	var v validator
	v.check(b.ID == "", "id is empty")
	v.addrs(b.Listen, b.MetricsListen)
	v.check(b.MaxWork <= 0 || b.MaxWork > time.Minute, "max_work must be in (0, 1m], got %v", b.MaxWork)
	v.check(b.FixedDelay < 0 || b.FixedDelay > b.MaxWork, "fixed_delay must be in [0, max_work], got %v", b.FixedDelay)
	v.check(b.MaxPayloadBytes <= 0 || b.MaxPayloadBytes > 4<<20, "max_payload_bytes must be in (0, 4MiB]")
	v.check(b.MaxResponseBytes < 0 || b.MaxResponseBytes > 4<<20, "max_response_bytes must be in [0, 4MiB]")
	v.check(b.ShutdownTimeout <= 0, "shutdown_timeout must be > 0")
	return errors.Join(v...)
}
func LoadProxy(path string) (Proxy, error)     { return loadYAML(path, DefaultProxy()) }
func LoadBackend(path string) (Backend, error) { return loadYAML(path, DefaultBackend()) }
func loadYAML[T any](path string, cfg T) (T, error) {
	if path == "" {
		return cfg, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("read config: %w", err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("parse %s: %w", path, err)
	}
	return cfg, nil
}
func NewLogger(w io.Writer, level, format string, attrs ...any) (*slog.Logger, error) {
	lv, ok := map[string]slog.Level{"debug": slog.LevelDebug, "": slog.LevelInfo, "info": slog.LevelInfo, "warn": slog.LevelWarn, "warning": slog.LevelWarn, "error": slog.LevelError}[strings.ToLower(level)]
	if !ok {
		return nil, fmt.Errorf("invalid log level %q (debug|info|warn|error)", level)
	}
	opts := &slog.HandlerOptions{Level: lv}
	if f := strings.ToLower(format); f == "" || f == "text" {
		return slog.New(slog.NewTextHandler(w, opts)).With(attrs...), nil
	} else if f == "json" {
		return slog.New(slog.NewJSONHandler(w, opts)).With(attrs...), nil
	}
	return nil, fmt.Errorf("invalid log format %q (text|json)", format)
}
