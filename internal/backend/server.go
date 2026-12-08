// Package backend implements the mock microservice used in experiments.
package backend

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	pb "github.com/example/congestion-aware-rpc-lb/gen/proto/backend"
	"github.com/example/congestion-aware-rpc-lb/internal/config"
	"github.com/example/congestion-aware-rpc-lb/internal/telemetry"
)

type Server struct {
	pb.UnimplementedBackendServer
	cfg      config.Backend
	log      *slog.Logger
	delayNs  atomic.Int64
	requests atomic.Uint64
	metrics  *telemetry.BackendMetrics
	grpcSrv  *grpc.Server
	health   *health.Server
	lis      net.Listener
	httpSrv  *telemetry.HTTPServer
}

func New(cfg config.Backend, log *slog.Logger) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid backend config: %w", err)
	}
	s := &Server{cfg: cfg, log: log.With("backend", cfg.ID), metrics: telemetry.NewBackendMetrics(cfg.ID), health: health.NewServer()}
	s.SetDelay(cfg.FixedDelay)
	s.grpcSrv = grpc.NewServer(grpc.UnaryInterceptor(s.interceptor))
	pb.RegisterBackendServer(s.grpcSrv, s)
	healthpb.RegisterHealthServer(s.grpcSrv, s.health)
	return s, nil
}
func (s *Server) SetDelay(d time.Duration) {
	d = clampDur(max(d, 0), s.cfg.MaxWork)
	s.delayNs.Store(int64(d))
	s.metrics.SetDelay(d)
}
func (s *Server) Delay() time.Duration { return time.Duration(s.delayNs.Load()) }
func (s *Server) Requests() uint64     { return s.requests.Load() }
func (s *Server) Addr() string         { return s.lis.Addr().String() }
func (s *Server) MetricsAddr() string  { return s.httpSrv.Addr() }
func (s *Server) Start() error {
	lis, h, err := telemetry.StartDual(s.cfg.Listen, s.cfg.MetricsListen, s.grpcSrv.Serve, s.metrics.Registry, map[string]http.Handler{"/admin/delay": http.HandlerFunc(s.adminDelay)}, s.log)
	if err != nil {
		return err
	}
	s.lis, s.httpSrv = lis, h
	s.health.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	s.log.Info("backend started", "grpc", s.Addr(), "metrics", s.MetricsAddr(), "delay", s.Delay())
	return nil
}
func (s *Server) SetServing(ok bool) {
	s.health.SetServingStatus("", map[bool]healthpb.HealthCheckResponse_ServingStatus{true: healthpb.HealthCheckResponse_SERVING, false: healthpb.HealthCheckResponse_NOT_SERVING}[ok])
}
func (s *Server) Shutdown(ctx context.Context) {
	s.health.Shutdown()
	telemetry.StopDual(ctx, s.grpcSrv.GracefulStop, s.grpcSrv.Stop, s.httpSrv, s.log)
	s.log.Info("backend stopped", "requests", s.Requests())
}
func (s *Server) interceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
		return h(ctx, req)
	}
	start := time.Now()
	s.metrics.InFlightInc()
	defer s.metrics.InFlightDec()
	resp, err := h(ctx, req)
	s.metrics.Observe(status.Code(err).String(), time.Since(start))
	return resp, err
}
func (s *Server) Process(ctx context.Context, req *pb.ProcessRequest) (*pb.ProcessResponse, error) {
	s.requests.Add(1)
	if len(req.Payload) > s.cfg.MaxPayloadBytes {
		return nil, status.Errorf(codes.InvalidArgument, "payload %d bytes exceeds limit %d", len(req.Payload), s.cfg.MaxPayloadBytes)
	}
	start, sleep, cpu, inj := time.Now(), clampDur(time.Duration(req.WorkMicros)*time.Microsecond, s.cfg.MaxWork), clampDur(time.Duration(req.CpuMicros)*time.Microsecond, s.cfg.MaxWork), s.Delay()
	if err := sleepCtx(ctx, sleep+inj); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if err := spinCtx(ctx, cpu); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return &pb.ProcessResponse{
		Message: "ok", BackendId: s.cfg.ID, RequestId: req.RequestId,
		ProcessingMicros: uint64(time.Since(start).Microseconds()), AppliedWorkMicros: uint32(sleep.Microseconds()),
		AppliedCpuMicros: uint32(cpu.Microseconds()), InjectedDelayMicros: uint32(inj.Microseconds()),
		Padding: make([]byte, min(int(req.ResponseBytes), s.cfg.MaxResponseBytes)),
	}, nil
}
func (s *Server) adminDelay(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost || r.Method == http.MethodPut {
		d, err := time.Duration(0), fmt.Errorf("provide ?ms=<number> or ?d=<duration>")
		if v := r.URL.Query().Get("d"); v != "" {
			d, err = time.ParseDuration(v)
		} else if v := r.URL.Query().Get("ms"); v != "" {
			var ms float64
			ms, err = strconv.ParseFloat(v, 64)
			d = time.Duration(ms * float64(time.Millisecond))
		}
		if err != nil || d < 0 || d > s.cfg.MaxWork {
			http.Error(w, fmt.Sprintf("bad delay (must be 0..%v): %v", s.cfg.MaxWork, err), http.StatusBadRequest)
			return
		}
		s.SetDelay(d)
		s.log.Info("injected delay changed", "delay", d)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"backend": s.cfg.ID, "delay_ms": float64(s.Delay()) / float64(time.Millisecond)})
}
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
func spinCtx(ctx context.Context, d time.Duration) error {
	for end, sink := time.Now().Add(d), uint64(0); d > 0 && time.Now().Before(end); {
		for range 1000 {
			sink = sink*6364136223846793005 + 1442695040888963407
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}
func clampDur(d, maxD time.Duration) time.Duration { return min(d, maxD) }
