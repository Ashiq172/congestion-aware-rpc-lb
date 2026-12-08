// Package telemetry defines Prometheus metrics and HTTP endpoints for the proxy and backends.
package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/example/congestion-aware-rpc-lb/internal/routing"
)

var LatencyBuckets = []float64{.0005, .001, .002, .005, .01, .02, .05, .1, .2, .5, 1, 2, 5, 10}

func StatusClass(code string) string {
	if c, ok := map[string]string{"OK": "ok", "Canceled": "canceled", "DeadlineExceeded": "backend", "Unavailable": "backend", "InvalidArgument": "client", "NotFound": "client", "AlreadyExists": "client", "PermissionDenied": "client", "FailedPrecondition": "client", "OutOfRange": "client", "Unauthenticated": "client", "ResourceExhausted": "client"}[code]; ok {
		return c
	}
	return "other"
}

type ProxyMetrics struct {
	Registry                     *prometheus.Registry
	policy                       string
	requests, errors, selections *prometheus.CounterVec
	duration                     *prometheus.HistogramVec
	inFlight                     prometheus.Gauge
	selectDur                    prometheus.Histogram
	mu                           sync.Mutex
	methods                      map[string]struct{}
}

func newReg(cs ...prometheus.Collector) *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(append([]prometheus.Collector{prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{})}, cs...)...)
	return reg
}
func NewProxyMetrics(policy string) *ProxyMetrics {
	cl := prometheus.Labels{"policy": policy}
	m := &ProxyMetrics{
		policy: policy, methods: map[string]struct{}{},
		requests:   prometheus.NewCounterVec(prometheus.CounterOpts{Name: "rpc_requests_total", Help: "RPCs completed by the proxy.", ConstLabels: cl}, []string{"method", "backend", "code"}),
		duration:   prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "rpc_request_duration_seconds", Help: "Proxy-observed RPC duration (selection to completion).", Buckets: LatencyBuckets, ConstLabels: cl}, []string{"method", "backend"}),
		inFlight:   prometheus.NewGauge(prometheus.GaugeOpts{Name: "rpc_requests_in_flight", Help: "RPCs currently being proxied.", ConstLabels: cl}),
		errors:     prometheus.NewCounterVec(prometheus.CounterOpts{Name: "rpc_request_errors_total", Help: "RPCs that finished with a non-OK status, by status class.", ConstLabels: cl}, []string{"method", "backend", "class"}),
		selections: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "proxy_backend_selections_total", Help: "Times each backend was chosen by the routing policy.", ConstLabels: cl}, []string{"backend"}),
		selectDur:  prometheus.NewHistogram(prometheus.HistogramOpts{Name: "proxy_selection_duration_seconds", Help: "Time spent inside the routing decision.", ConstLabels: cl, Buckets: []float64{1e-7, 5e-7, 1e-6, 5e-6, 1e-5, 5e-5, 1e-4, 1e-3, 1e-2}}),
	}
	m.Registry = newReg(m.requests, m.duration, m.inFlight, m.errors, m.selections, m.selectDur)
	return m
}
func (m *ProxyMetrics) RegisterBalancer(bl *routing.Balancer) {
	d := func(n, h string) *prometheus.Desc {
		return prometheus.NewDesc(n, h, []string{"backend"}, prometheus.Labels{"policy": m.policy})
	}
	m.Registry.MustRegister(&stateCollector{bl: bl, active: d("proxy_backend_active_requests", "In-flight RPCs per backend."), ewma: d("proxy_backend_ewma_latency_seconds", "EWMA of proxy-observed RPC latency per backend (0 = no samples)."), health: d("proxy_backend_health", "1 if the backend is eligible for new RPCs, else 0.")})
}
func (m *ProxyMetrics) methodLabel(method string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.methods[method]; !ok {
		if len(m.methods) >= 64 {
			return "other"
		}
		m.methods[method] = struct{}{}
	}
	return method
}
func (m *ProxyMetrics) InFlightInc() { m.inFlight.Inc() }
func (m *ProxyMetrics) InFlightDec() { m.inFlight.Dec() }
func (m *ProxyMetrics) ObserveRPC(method, backend, code string, d time.Duration) {
	ml := m.methodLabel(method)
	m.requests.WithLabelValues(ml, backend, code).Inc()
	m.duration.WithLabelValues(ml, backend).Observe(d.Seconds())
	if code != "OK" {
		m.errors.WithLabelValues(ml, backend, StatusClass(code)).Inc()
	}
}
func (m *ProxyMetrics) OnSelect(b *routing.Backend, d time.Duration) {
	m.selections.WithLabelValues(b.ID).Inc()
	m.selectDur.Observe(d.Seconds())
}
func (m *ProxyMetrics) OnComplete(*routing.Backend, routing.Outcome, time.Duration) {}

type stateCollector struct {
	bl                   *routing.Balancer
	active, ewma, health *prometheus.Desc
}

func (c *stateCollector) Describe(ch chan<- *prometheus.Desc) { prometheus.DescribeByCollect(c, ch) }
func (c *stateCollector) Collect(ch chan<- prometheus.Metric) {
	for _, s := range c.bl.Snapshots() {
		ch <- prometheus.MustNewConstMetric(c.active, prometheus.GaugeValue, float64(s.Active), s.ID)
		ch <- prometheus.MustNewConstMetric(c.ewma, prometheus.GaugeValue, s.EWMASeconds, s.ID)
		ch <- prometheus.MustNewConstMetric(c.health, prometheus.GaugeValue, map[bool]float64{true: 1}[s.Healthy && !s.Ejected], s.ID)
	}
}

type BackendMetrics struct {
	Registry        *prometheus.Registry
	requests        *prometheus.CounterVec
	processing      prometheus.Histogram
	inFlight, delay prometheus.Gauge
}

func NewBackendMetrics(id string) *BackendMetrics {
	cl := prometheus.Labels{"backend": id}
	m := &BackendMetrics{
		requests:   prometheus.NewCounterVec(prometheus.CounterOpts{Name: "backend_requests_total", Help: "RPCs handled by this backend.", ConstLabels: cl}, []string{"code"}),
		processing: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "backend_processing_seconds", Help: "Backend-side handling time (excludes network).", Buckets: LatencyBuckets, ConstLabels: cl}),
		inFlight:   prometheus.NewGauge(prometheus.GaugeOpts{Name: "backend_requests_in_flight", Help: "RPCs being handled.", ConstLabels: cl}),
		delay:      prometheus.NewGauge(prometheus.GaugeOpts{Name: "backend_injected_delay_seconds", Help: "Currently injected fixed delay.", ConstLabels: cl}),
	}
	m.Registry = newReg(m.requests, m.processing, m.inFlight, m.delay)
	return m
}
func (m *BackendMetrics) Observe(code string, d time.Duration) {
	m.requests.WithLabelValues(code).Inc()
	m.processing.Observe(d.Seconds())
}
func (m *BackendMetrics) InFlightInc()             { m.inFlight.Inc() }
func (m *BackendMetrics) InFlightDec()             { m.inFlight.Dec() }
func (m *BackendMetrics) SetDelay(d time.Duration) { m.delay.Set(d.Seconds()) }
func MetricsMux(reg *prometheus.Registry, extra map[string]http.Handler) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	for p, h := range extra {
		mux.Handle(p, h)
	}
	return mux
}

type HTTPServer struct {
	srv *http.Server
	lis net.Listener
}

func StartHTTP(addr string, h http.Handler, log *slog.Logger) (*HTTPServer, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s := &HTTPServer{srv: &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}, lis: lis}
	go func() {
		if err := s.srv.Serve(lis); err != nil && err != http.ErrServerClosed {
			log.Error("http server stopped", "err", err)
		}
	}()
	return s, nil
}
func (s *HTTPServer) Addr() string {
	if s == nil {
		return ""
	}
	return s.lis.Addr().String()
}
func (s *HTTPServer) Shutdown(ctx context.Context) error { return s.srv.Shutdown(ctx) }
func StartDual(grpcAddr, httpAddr string, serve func(net.Listener) error, reg *prometheus.Registry, extra map[string]http.Handler, log *slog.Logger) (lis net.Listener, h *HTTPServer, err error) {
	if lis, err = net.Listen("tcp", grpcAddr); err != nil {
		return nil, nil, fmt.Errorf("listen %s: %w", grpcAddr, err)
	}
	go func() {
		if err := serve(lis); err != nil {
			log.Error("grpc serve stopped", "err", err)
		}
	}()
	if httpAddr != "" {
		if h, err = StartHTTP(httpAddr, MetricsMux(reg, extra), log); err != nil {
			_ = lis.Close()
			return nil, nil, fmt.Errorf("metrics listen %s: %w", httpAddr, err)
		}
	}
	return lis, h, nil
}
func StopDual(ctx context.Context, graceful, force func(), h *HTTPServer, log *slog.Logger) {
	done := make(chan struct{})
	go func() {
		graceful()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		log.Warn("graceful stop timed out; forcing")
		force()
	}
	if h != nil {
		hctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = h.Shutdown(hctx)
		cancel()
	}
}
