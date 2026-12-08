// Package loadgen is an open-loop gRPC load generator measuring latency from scheduled arrival.
package loadgen

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/example/congestion-aware-rpc-lb/gen/proto/backend"
)

type Config struct {
	Target        string        `json:"target"`
	Label         string        `json:"label"`
	Rate          float64       `json:"rate_rps"`
	Duration      time.Duration `json:"-"`
	Warmup        time.Duration `json:"-"`
	Timeout       time.Duration `json:"-"`
	Conns         int           `json:"conns"`
	MaxInFlight   int           `json:"max_inflight"`
	WorkMicros    uint32        `json:"work_micros"`
	CPUMicros     uint32        `json:"cpu_micros"`
	PayloadBytes  int           `json:"payload_bytes"`
	ResponseBytes uint32        `json:"response_bytes"`
	Bucket        time.Duration `json:"-"`
	IDPrefix      string        `json:"id_prefix"`
}

func (c Config) Validate() error {
	for msg, bad := range map[string]bool{
		"target is required": c.Target == "", fmt.Sprintf("rate must be in (0, 1e6], got %v", c.Rate): c.Rate <= 0 || c.Rate > 1e6,
		"duration must be > 0": c.Duration <= 0, "warmup must be >= 0": c.Warmup < 0,
		"timeout must be > 0": c.Timeout <= 0, "conns must be >= 1": c.Conns < 1,
		"max-inflight must be >= 1": c.MaxInFlight < 1, "bucket must be > 0": c.Bucket <= 0,
	} {
		if bad {
			return errors.New(msg)
		}
	}
	return nil
}

type Sample struct {
	SchedOffset, LatSched, LatSend, Lag time.Duration
	Backend, Code                       string
}
type Raw struct {
	Cfg                Config
	Start, End         time.Time
	Scheduled, Dropped int
	Samples            []Sample
}

func Run(ctx context.Context, cfg Config) (*Raw, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	conns := make([]pb.BackendClient, cfg.Conns)
	for i := range conns {
		cc, err := grpc.NewClient("passthrough:///"+cfg.Target, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		defer cc.Close()
		conns[i] = pb.NewBackendClient(cc)
		wctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
		_, _ = conns[i].Process(wctx, &pb.ProcessRequest{RequestId: "warmup-conn"})
		cancel()
	}
	n := int(math.Floor((cfg.Warmup + cfg.Duration).Seconds() * cfg.Rate))
	raw := &Raw{Cfg: cfg, Start: time.Now(), Samples: make([]Sample, 0, n)}
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem, payload, interval := make(chan struct{}, cfg.MaxInFlight), make([]byte, cfg.PayloadBytes), time.Duration(float64(time.Second)/cfg.Rate)
loop:
	for i := range n {
		sched := raw.Start.Add(time.Duration(i) * interval)
		if d := time.Until(sched); d > 0 {
			t := time.NewTimer(d)
			select {
			case <-ctx.Done():
				t.Stop()
				break loop
			case <-t.C:
			}
		}
		raw.Scheduled++
		select {
		case sem <- struct{}{}:
		default:
			raw.Dropped++
			continue
		}
		sent := time.Now()
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			rctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
			resp, err := conns[i%len(conns)].Process(rctx, &pb.ProcessRequest{RequestId: fmt.Sprintf("%s-%d", cfg.IDPrefix, i), Payload: payload, WorkMicros: cfg.WorkMicros, CpuMicros: cfg.CPUMicros, ResponseBytes: cfg.ResponseBytes})
			cancel()
			done := time.Now()
			s := Sample{SchedOffset: sched.Sub(raw.Start), LatSched: done.Sub(sched), LatSend: done.Sub(sent), Lag: sent.Sub(sched), Code: "OK"}
			if err != nil {
				s.Code, s.Backend = status.Code(err).String(), "error"
			} else {
				s.Backend = resp.BackendId
			}
			mu.Lock()
			raw.Samples = append(raw.Samples, s)
			mu.Unlock()
		}()
	}
	wg.Wait()
	raw.End = time.Now()
	sort.Slice(raw.Samples, func(a, b int) bool { return raw.Samples[a].SchedOffset < raw.Samples[b].SchedOffset })
	return raw, nil
}

type LatencyStats struct {
	N    int     `json:"n"`
	Mean float64 `json:"mean"`
	Min  float64 `json:"min"`
	P50  float64 `json:"p50"`
	P90  float64 `json:"p90"`
	P95  float64 `json:"p95"`
	P99  float64 `json:"p99"`
	P999 float64 `json:"p99_9"`
	Max  float64 `json:"max"`
}
type Window struct {
	WarmupSeconds   float64            `json:"warmup_s"`
	DurationSeconds float64            `json:"duration_s"`
	Offered         int                `json:"offered"`
	Completed       int                `json:"completed"`
	Success         int                `json:"success"`
	Errors          map[string]int     `json:"errors_by_code"`
	OfferedRPS      float64            `json:"offered_rps"`
	CompletedRPS    float64            `json:"completed_rps"`
	SuccessRPS      float64            `json:"success_rps"`
	LatencySuccess  LatencyStats       `json:"latency_ms_success"`
	LatencyAll      LatencyStats       `json:"latency_ms_all"`
	PerBackend      map[string]int     `json:"per_backend_success"`
	PerBackendShare map[string]float64 `json:"per_backend_share"`
}
type Bucket struct {
	TStart     float64        `json:"t_start_s"`
	Warmup     bool           `json:"warmup"`
	Completed  int            `json:"completed"`
	Errors     int            `json:"errors"`
	P50        float64        `json:"p50_ms"`
	P99        float64        `json:"p99_ms"`
	Max        float64        `json:"max_ms"`
	PerBackend map[string]int `json:"per_backend"`
}
type Summary struct {
	Tool           string         `json:"tool"`
	Label          string         `json:"label"`
	Config         map[string]any `json:"config"`
	StartUnixNano  int64          `json:"start_unix_nano"`
	EndUnixNano    int64          `json:"end_unix_nano"`
	ScheduledTotal int            `json:"scheduled_total"`
	Started        int            `json:"started"`
	Dropped        int            `json:"dropped_arrivals"`
	Window         Window         `json:"window"`
	SendLagMS      LatencyStats   `json:"send_lag_ms"`
	Timeseries     []Bucket       `json:"timeseries"`
	Notes          []string       `json:"notes"`
}

func ms(d time.Duration) float64         { return float64(d) / float64(time.Millisecond) }
func pct(s []float64, p float64) float64 { return s[max(int(math.Ceil(p*float64(len(s))))-1, 0)] }
func stats(v []float64) LatencyStats {
	if len(v) == 0 {
		return LatencyStats{}
	}
	s, sum := append([]float64(nil), v...), 0.0
	sort.Float64s(s)
	for _, x := range s {
		sum += x
	}
	return LatencyStats{N: len(s), Mean: sum / float64(len(s)), Min: s[0], P50: pct(s, .50), P90: pct(s, .90), P95: pct(s, .95), P99: pct(s, .99), P999: pct(s, .999), Max: s[len(s)-1]}
}
func (r *Raw) Summarize(extraCfg map[string]any) Summary {
	cfg := r.Cfg
	wu, dur, bk := cfg.Warmup.Seconds(), cfg.Duration.Seconds(), cfg.Bucket.Seconds()
	cm := map[string]any{"target": cfg.Target, "rate_rps": cfg.Rate, "duration_s": dur, "warmup_s": wu, "timeout_ms": ms(cfg.Timeout), "conns": cfg.Conns, "max_inflight": cfg.MaxInFlight, "work_micros": cfg.WorkMicros, "cpu_micros": cfg.CPUMicros, "payload_bytes": cfg.PayloadBytes, "response_bytes": cfg.ResponseBytes}
	for k, v := range extraCfg {
		cm[k] = v
	}
	s := Summary{
		Tool: "rpclb-loadgen/open-loop", Label: cfg.Label, Config: cm, StartUnixNano: r.Start.UnixNano(), EndUnixNano: r.End.UnixNano(),
		ScheduledTotal: r.Scheduled, Started: len(r.Samples), Dropped: r.Dropped,
		Notes: []string{"Latency is measured from the SCHEDULED arrival time (coordinated-omission safe); latency_ms_success covers OK RPCs, latency_ms_all includes failed/timed-out RPCs.", "offered = arrivals scheduled in the window; completed = RPCs that returned any status; success = status OK. Dropped arrivals (generator in-flight cap) are counted separately and are NOT in 'started'."},
	}
	w := Window{WarmupSeconds: wu, DurationSeconds: dur, Errors: map[string]int{}, PerBackend: map[string]int{}, PerBackendShare: map[string]float64{}}
	var latOK, latAll, lag []float64
	nb := int(math.Ceil((wu + dur) / bk))
	bl := make([][]float64, nb)
	for i := range nb {
		s.Timeseries = append(s.Timeseries, Bucket{TStart: float64(i) * bk, Warmup: float64(i)*bk < wu, PerBackend: map[string]int{}})
	}
	for _, x := range r.Samples {
		lat, bi := ms(x.LatSched), min(int(x.SchedOffset.Seconds()/bk), nb-1)
		lag = append(lag, ms(x.Lag))
		b := &s.Timeseries[bi]
		b.Completed, bl[bi] = b.Completed+1, append(bl[bi], lat)
		if x.Code == "OK" {
			b.PerBackend[x.Backend]++
		} else {
			b.Errors++
		}
		if x.SchedOffset >= cfg.Warmup {
			w.Completed, latAll = w.Completed+1, append(latAll, lat)
			if x.Code == "OK" {
				w.Success, latOK = w.Success+1, append(latOK, lat)
				w.PerBackend[x.Backend]++
			} else {
				w.Errors[x.Code]++
			}
		}
	}
	for i, v := range bl {
		if len(v) > 0 {
			st := stats(v)
			s.Timeseries[i].P50, s.Timeseries[i].P99, s.Timeseries[i].Max = st.P50, st.P99, st.Max
		}
	}
	w.Offered = int(math.Floor((wu+dur)*cfg.Rate)) - int(math.Floor(wu*cfg.Rate))
	w.OfferedRPS, w.CompletedRPS, w.SuccessRPS = float64(w.Offered)/dur, float64(w.Completed)/dur, float64(w.Success)/dur
	w.LatencySuccess, w.LatencyAll = stats(latOK), stats(latAll)
	for k, v := range w.PerBackend {
		w.PerBackendShare[k] = float64(v) / float64(max(w.Success, 1))
	}
	s.Window, s.SendLagMS = w, stats(lag)
	return s
}
