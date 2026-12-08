// Package proxy is the Layer-7 gRPC proxy that routes each RPC independently to a backend replica.
package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/example/congestion-aware-rpc-lb/internal/config"
	"github.com/example/congestion-aware-rpc-lb/internal/routing"
	"github.com/example/congestion-aware-rpc-lb/internal/telemetry"
)

const BackendHeader, maxMsg = "x-lb-backend", 16 << 20

var bidiDesc = &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}

type frame struct{ payload []byte }
type rawCodec struct{}

func (rawCodec) Name() string { return "proto" }
func (rawCodec) Marshal(v any) ([]byte, error) {
	if f, ok := v.(*frame); ok {
		return f.payload, nil
	}
	return nil, fmt.Errorf("rawCodec: unexpected type %T", v)
}
func (rawCodec) Unmarshal(data []byte, v any) error {
	if f, ok := v.(*frame); ok {
		f.payload = append(f.payload[:0:0], data...)
		return nil
	}
	return fmt.Errorf("rawCodec: unexpected type %T", v)
}

type Proxy struct {
	cfg     config.Proxy
	log     *slog.Logger
	bal     *routing.Balancer
	metrics *telemetry.ProxyMetrics
	conns   map[string]*grpc.ClientConn
	hc      *routing.HealthChecker
	grpcSrv *grpc.Server
	lis     net.Listener
	httpSrv *telemetry.HTTPServer
}

func New(cfg config.Proxy, log *slog.Logger) (*Proxy, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid proxy config: %w", err)
	}
	specs := make([]routing.Spec, len(cfg.Backends))
	for i, b := range cfg.Backends {
		specs[i] = routing.Spec{ID: b.ID, Addr: b.Addr}
	}
	backends, err := routing.BuildBackends(specs, cfg.EWMA.Alpha)
	if err != nil {
		return nil, err
	}
	policy, err := routing.NewPolicy(cfg.Policy, cfg.Seed, cfg.Score())
	if err != nil {
		return nil, err
	}
	m := telemetry.NewProxyMetrics(cfg.Policy)
	bal, err := routing.NewBalancer(backends, policy, routing.BalancerConfig{ErrorPenalty: cfg.Passive.ErrorPenalty, EjectAfterFailures: cfg.Passive.EjectAfterFailures, EjectFor: cfg.Passive.EjectFor, Observer: m})
	if err != nil {
		return nil, err
	}
	m.RegisterBalancer(bal)
	p := &Proxy{cfg: cfg, log: log.With("component", "proxy", "policy", cfg.Policy), bal: bal, metrics: m, conns: make(map[string]*grpc.ClientConn, len(backends))}
	for _, b := range backends {
		b.EWMA().SetRestartAfter(cfg.EWMA.Score.StaleAfter)
		conn, err := grpc.NewClient("passthrough:///"+b.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMsg), grpc.MaxCallSendMsgSize(maxMsg)))
		if err != nil {
			p.closeConns()
			return nil, fmt.Errorf("backend %s (%s): %w", b.ID, b.Addr, err)
		}
		p.conns[b.ID] = conn
	}
	p.grpcSrv = grpc.NewServer(grpc.UnknownServiceHandler(NewForwarder(bal, p.conns, m, p.log).Handle), grpc.ForceServerCodec(rawCodec{}), grpc.MaxRecvMsgSize(maxMsg))
	return p, nil
}
func (p *Proxy) Addr() string                { return p.lis.Addr().String() }
func (p *Proxy) MetricsAddr() string         { return p.httpSrv.Addr() }
func (p *Proxy) Balancer() *routing.Balancer { return p.bal }
func (p *Proxy) closeConns() {
	for _, c := range p.conns {
		_ = c.Close()
	}
}
func (p *Proxy) Start(ctx context.Context) error {
	lis, hSrv, err := telemetry.StartDual(p.cfg.Listen, p.cfg.MetricsListen, p.grpcSrv.Serve, p.metrics.Registry, map[string]http.Handler{"/debug/backends": http.HandlerFunc(p.debugBackends)}, p.log)
	if err != nil {
		return err
	}
	p.lis, p.httpSrv = lis, hSrv
	if h := p.cfg.Health; h.Enabled {
		p.hc = routing.NewHealthChecker(routing.HealthConfig{Interval: h.Interval, Timeout: h.Timeout, UnhealthyThreshold: h.UnhealthyThreshold, HealthyThreshold: h.HealthyThreshold}, p.bal.Backends(), p.checkBackend, func(b *routing.Backend, healthy bool) {
			p.log.Warn("backend health changed", "backend", b.ID, "healthy", healthy)
		})
		p.hc.Start(ctx)
	}
	p.log.Info("proxy started", "grpc", p.Addr(), "metrics", p.MetricsAddr(), "backends", len(p.conns), "alpha", p.cfg.EWMA.Alpha)
	return nil
}
func (p *Proxy) checkBackend(ctx context.Context, b *routing.Backend) error {
	r, err := healthpb.NewHealthClient(p.conns[b.ID]).Check(ctx, &healthpb.HealthCheckRequest{})
	if err == nil && r.Status != healthpb.HealthCheckResponse_SERVING {
		return fmt.Errorf("status %v", r.Status)
	}
	return err
}
func (p *Proxy) Shutdown(ctx context.Context) {
	if p.hc != nil {
		p.hc.Stop()
	}
	telemetry.StopDual(ctx, p.grpcSrv.GracefulStop, p.grpcSrv.Stop, p.httpSrv, p.log)
	p.closeConns()
	p.log.Info("proxy stopped")
}
func (p *Proxy) debugBackends(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"policy": p.bal.Policy(), "backends": p.bal.Snapshots()})
}

type Forwarder struct {
	bal   *routing.Balancer
	conns map[string]*grpc.ClientConn
	m     *telemetry.ProxyMetrics
	log   *slog.Logger
}

func NewForwarder(bal *routing.Balancer, conns map[string]*grpc.ClientConn, m *telemetry.ProxyMetrics, log *slog.Logger) *Forwarder {
	return &Forwarder{bal: bal, conns: conns, m: m, log: log}
}
func (f *Forwarder) Handle(_ any, ss grpc.ServerStream) (retErr error) {
	method, ok := grpc.MethodFromServerStream(ss)
	if !ok {
		return status.Error(codes.Internal, "proxy: cannot determine method")
	}
	inCtx := ss.Context()
	lease, err := f.bal.Acquire(inCtx)
	if err != nil {
		retErr = status.Error(codes.Unavailable, "proxy: "+err.Error())
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			retErr = status.FromContextError(err).Err()
		}
		f.m.ObserveRPC(method, "none", status.Code(retErr).String(), 0)
		return retErr
	}
	be := lease.Backend()
	f.m.InFlightInc()
	defer func() {
		f.m.InFlightDec()
		d := lease.Done(classify(inCtx, retErr))
		f.m.ObserveRPC(method, be.ID, status.Code(retErr).String(), d)
		f.log.Debug("rpc done", "method", method, "backend", be.ID, "code", status.Code(retErr).String(), "dur", d)
	}()
	outCtx, cancel := context.WithCancel(metadata.NewOutgoingContext(inCtx, forwardMD(inCtx)))
	defer cancel()
	cs, err := f.conns[be.ID].NewStream(outCtx, bidiDesc, method, grpc.ForceCodec(rawCodec{}))
	if err != nil {
		return err
	}
	s2c, c2s := relayFrames(ss, cs, nil), relayFrames(cs, ss, func() error {
		md, err := cs.Header()
		if err == nil {
			err = ss.SendHeader(md)
		}
		return err
	})
	for range 2 {
		select {
		case err := <-s2c:
			if err == io.EOF {
				_ = cs.CloseSend()
				continue
			}
			cancel()
			if ce := inCtx.Err(); ce != nil {
				return status.FromContextError(ce).Err()
			}
			return status.Errorf(codes.Internal, "proxy: relaying request failed: %v", err)
		case err := <-c2s:
			tr := cs.Trailer().Copy()
			tr.Set(BackendHeader, be.ID)
			ss.SetTrailer(tr)
			if err != io.EOF {
				return err
			}
			return nil
		}
	}
	return status.Error(codes.Internal, "proxy: unreachable")
}

type msgStream interface {
	RecvMsg(any) error
	SendMsg(any) error
}

func relayFrames(src, dst msgStream, beforeFirst func() error) <-chan error {
	ret := make(chan error, 1)
	go func() {
		var err error
		for first := true; err == nil; first = false {
			f := &frame{}
			if err = src.RecvMsg(f); err == nil && first && beforeFirst != nil {
				err = beforeFirst()
			}
			if err == nil {
				err = dst.SendMsg(f)
			}
		}
		ret <- err
	}()
	return ret
}
func classify(inCtx context.Context, err error) routing.Outcome {
	if err == nil {
		return routing.OutcomeOK
	}
	if c := status.Code(err); errors.Is(inCtx.Err(), context.Canceled) || c == codes.Canceled {
		return routing.OutcomeCanceled
	} else if c == codes.Unavailable || c == codes.DeadlineExceeded {
		return routing.OutcomeBackendFailure
	}
	return routing.OutcomeAppError
}
func forwardMD(ctx context.Context) metadata.MD {
	in, _ := metadata.FromIncomingContext(ctx)
	out := metadata.MD{}
	for k, v := range in {
		if !strings.HasPrefix(k, ":") && !strings.HasPrefix(k, "grpc-") && k != "content-type" && k != "user-agent" && k != "te" && k != "accept-encoding" {
			out[k] = append([]string(nil), v...)
		}
	}
	return out
}
