// Command rpclb is the unified CLI for proxy, backend, and loadgen (by subcommand or argv[0]).
package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/example/congestion-aware-rpc-lb/internal/backend"
	"github.com/example/congestion-aware-rpc-lb/internal/config"
	"github.com/example/congestion-aware-rpc-lb/internal/loadgen"
	"github.com/example/congestion-aware-rpc-lb/internal/proxy"
)

var cliMode = "rpclb"

func main() {
	cmds := map[string]func([]string){"proxy": runProxy, "backend": runBackend, "loadgen": runLoadgen}
	mode, args := strings.TrimSuffix(filepath.Base(os.Args[0]), ".exe"), os.Args[1:]
	if cmds[mode] == nil && len(os.Args) > 1 {
		mode, args = os.Args[1], os.Args[2:]
	}
	if fn := cmds[mode]; fn != nil {
		cliMode = mode
		fn(args)
		return
	}
	fmt.Fprintln(os.Stderr, "usage: rpclb <proxy|backend|loadgen> [flags]")
	os.Exit(2)
}
func fatal(err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", cliMode, err)
		os.Exit(map[bool]int{false: 1, true: 2}[cliMode == "loadgen"])
	}
}
func must[T any](v T, err error) T {
	fatal(err)
	return v
}
func cfgPath(args []string) string {
	for i, a := range args {
		if k, v, ok := strings.Cut(strings.TrimLeft(a, "-"), "="); ok && k == "config" {
			return v
		} else if (a == "-config" || a == "--config") && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}
func serveUntilSignal(timeout time.Duration, start func(context.Context) error, stopFn func(context.Context), log *slog.Logger, msg string) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fatal(start(ctx))
	<-ctx.Done()
	if msg != "" {
		log.Info(msg)
	}
	sctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	stopFn(sctx)
}
func runProxy(args []string) {
	cfg := must(config.LoadProxy(cfgPath(args)))
	fs, customBackends := flag.NewFlagSet("proxy", flag.ExitOnError), false
	fs.String("config", "", "YAML config (flags override it)")
	fs.StringVar(&cfg.Policy, "policy", cfg.Policy, "round-robin | p2c-least-requests | ewma-p2c")
	fs.StringVar(&cfg.Listen, "listen", cfg.Listen, "gRPC listen address")
	fs.StringVar(&cfg.MetricsListen, "metrics-listen", cfg.MetricsListen, "metrics HTTP listen address")
	fs.Float64Var(&cfg.EWMA.Alpha, "ewma-alpha", cfg.EWMA.Alpha, "EWMA smoothing factor in (0,1]")
	fs.Int64Var(&cfg.Seed, "seed", cfg.Seed, "random seed for randomised policies")
	fs.StringVar(&cfg.Log.Level, "log-level", cfg.Log.Level, "debug|info|warn|error")
	fs.Func("backend", "id=host:port (repeatable); replaces the config's backend list", func(v string) error {
		id, addr, ok := strings.Cut(v, "=")
		if !ok {
			fatal(fmt.Errorf("--backend %q must look like id=host:port", v))
		}
		if !customBackends {
			cfg.Backends, customBackends = nil, true
		}
		cfg.Backends = append(cfg.Backends, config.BackendRef{ID: id, Addr: addr})
		return nil
	})
	_ = fs.Parse(args)
	log := must(config.NewLogger(os.Stderr, cfg.Log.Level, cfg.Log.Format))
	p := must(proxy.New(cfg, log))
	serveUntilSignal(cfg.ShutdownTimeout, p.Start, p.Shutdown, log, "shutdown signal received")
}
func runBackend(args []string) {
	cfg := must(config.LoadBackend(cfgPath(args)))
	fs := flag.NewFlagSet("backend", flag.ExitOnError)
	fs.String("config", "", "YAML config (flags override it)")
	fs.StringVar(&cfg.ID, "id", cfg.ID, "instance ID")
	fs.StringVar(&cfg.Listen, "listen", cfg.Listen, "gRPC listen address")
	fs.StringVar(&cfg.MetricsListen, "metrics-listen", cfg.MetricsListen, "metrics/admin HTTP listen address")
	fs.DurationVar(&cfg.FixedDelay, "fixed-delay", cfg.FixedDelay, "injected per-request processing delay (changeable at runtime via POST /admin/delay)")
	fs.DurationVar(&cfg.MaxWork, "max-work", cfg.MaxWork, "upper bound for requested work")
	fs.StringVar(&cfg.Log.Level, "log-level", cfg.Log.Level, "debug|info|warn|error")
	_ = fs.Parse(args)
	log := must(config.NewLogger(os.Stderr, cfg.Log.Level, cfg.Log.Format))
	srv := must(backend.New(cfg, log))
	serveUntilSignal(cfg.ShutdownTimeout, func(context.Context) error { return srv.Start() }, srv.Shutdown, log, "")
}
func runLoadgen(args []string) {
	fs, out, rawOut := flag.NewFlagSet("loadgen", flag.ExitOnError), "", ""
	var cfg loadgen.Config
	var work, cpu, resp uint
	fs.StringVar(&cfg.Target, "target", "127.0.0.1:9000", "proxy (or backend) host:port")
	fs.StringVar(&cfg.Label, "label", "", "free-form label stored in the result (e.g. policy/scenario)")
	fs.Float64Var(&cfg.Rate, "rate", 200, "offered arrival rate, requests/second (open loop)")
	fs.DurationVar(&cfg.Duration, "duration", 20*time.Second, "measured duration (after warm-up)")
	fs.DurationVar(&cfg.Warmup, "warmup", 3*time.Second, "warm-up duration excluded from the summary window")
	fs.DurationVar(&cfg.Timeout, "timeout", 2*time.Second, "per-RPC deadline")
	fs.IntVar(&cfg.Conns, "conns", 1, "number of client HTTP/2 connections")
	fs.IntVar(&cfg.MaxInFlight, "max-inflight", 10000, "cap on concurrent RPCs; arrivals beyond it are DROPPED and counted")
	fs.UintVar(&work, "work-micros", 2000, "requested backend sleep per RPC (us)")
	fs.UintVar(&cpu, "cpu-micros", 0, "requested backend CPU work per RPC (us)")
	fs.IntVar(&cfg.PayloadBytes, "payload-bytes", 128, "request payload size")
	fs.UintVar(&resp, "response-bytes", 128, "requested response padding size")
	fs.DurationVar(&cfg.Bucket, "bucket", time.Second, "time-series bucket width")
	fs.StringVar(&cfg.IDPrefix, "id-prefix", "lg", "request-id prefix")
	fs.StringVar(&out, "out", "", "write JSON summary here (default: stdout)")
	fs.StringVar(&rawOut, "raw-out", "", "write per-RPC CSV here (optional)")
	_ = fs.Parse(args)
	cfg.WorkMicros, cfg.CPUMicros, cfg.ResponseBytes = uint32(work), uint32(cpu), uint32(resp)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	raw := must(loadgen.Run(ctx, cfg))
	sum := raw.Summarize(nil)
	b, _ := json.MarshalIndent(sum, "", "  ")
	if out == "" {
		fmt.Println(string(b))
	} else {
		fatal(os.WriteFile(out, b, 0o644))
	}
	if rawOut != "" {
		f := must(os.Create(rawOut))
		w, ms := csv.NewWriter(f), func(d time.Duration) string { return fmt.Sprintf("%.3f", float64(d)/1e6) }
		_ = w.Write([]string{"sched_offset_ms", "lat_sched_ms", "lat_send_ms", "send_lag_ms", "backend", "code", "warmup"})
		for _, s := range raw.Samples {
			_ = w.Write([]string{ms(s.SchedOffset), ms(s.LatSched), ms(s.LatSend), ms(s.Lag), s.Backend, s.Code, fmt.Sprint(s.SchedOffset < cfg.Warmup)})
		}
		w.Flush()
		_ = f.Close()
	}
	fmt.Fprintf(os.Stderr, "loadgen: scheduled=%d started=%d dropped=%d  window: offered=%.1f/s success=%.1f/s p50=%.2fms p99=%.2fms\n", sum.ScheduledTotal, sum.Started, sum.Dropped, sum.Window.OfferedRPS, sum.Window.SuccessRPS, sum.Window.LatencySuccess.P50, sum.Window.LatencySuccess.P99)
}
