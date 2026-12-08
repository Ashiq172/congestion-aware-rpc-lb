#!/usr/bin/env python3
"""Local benchmark runner, validator, and analyzer (run | matrix | validate | analyze | recovery)."""
import argparse, datetime, json, math, os, platform, random, re, shutil, signal, socket, subprocess, sys, threading, time, urllib.request, yaml
from pathlib import Path

ROOT = Path(__file__).resolve().parent; BIN, CFG_PROXY, CFG_EXP = ROOT / "bin", ROOT / "configs/proxy.yaml", ROOT / "configs/experiments.yaml"
REQUIRED = ("summary.json", "raw.csv", "proxy_backends.json", "proxy_metrics.txt", "metadata.json")
POLICY_ORDER, COLORS = ["round-robin", "p2c-least-requests", "ewma-p2c"], {"round-robin": "#8c8c8c", "p2c-least-requests": "#2b7bba", "ewma-p2c": "#d9622b"}
_T975 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262, 10: 2.228}
METRICS = ["lat_p50", "lat_p95", "lat_p99", "lat_mean", "lat_max", "success_rps", "offered_rps", "errors", "proxy_cpu_pct", "proxy_rss_mb"]
jload, jdump = lambda p: json.loads(Path(p).read_text()), lambda p, o: Path(p).write_text(json.dumps(o, indent=2, default=str))
gostr, http_req = lambda sec: f"{int(round(sec * 1e6))}us", lambda u, m="GET", t=3: urllib.request.urlopen(urllib.request.Request(u, method=m), timeout=t).read().decode()
resolve_path = lambda p: ROOT / p if not Path(p).exists() and not Path(p).is_absolute() and (ROOT / p).exists() else Path(p)
dur = lambda v: float(v) if isinstance(v, (int, float)) else (lambda m: float(m.group(1)) * {"us": 1e-6, "ms": 1e-3, "s": 1, "m": 60}[m.group(2)])(re.fullmatch(r"([0-9.]+)\s*(us|ms|s|m)", str(v).strip()))
sh = lambda cmd: subprocess.run(cmd, capture_output=True, text=True, timeout=5).stdout.strip() if shutil.which(cmd[0]) else ""

def validate(d: Path) -> dict:
    if errs := [f"missing file {f}" for f in REQUIRED if not (d / f).exists()]: return {"valid": False, "errors": errs, "warnings": []}
    s, meta, pb = jload(d / "summary.json"), jload(d / "metadata.json"), jload(d / "proxy_backends.json"); w = s.get("window", {})
    if errs := [f"summary.window.{k} missing" for k in ("offered", "completed", "success", "latency_ms_success", "per_backend_success", "offered_rps", "success_rps") if k not in w]: return {"valid": False, "errors": errs, "warnings": []}
    errs = [m for c, m in [(s.get("dropped_arrivals", 0) > 0, f"generator dropped {s.get('dropped_arrivals')} arrivals"), (s["started"] + s["dropped_arrivals"] != s["scheduled_total"], "scheduled != started + dropped"), (w["success"] == 0, "no successful RPCs in the measured window"), (sum(w["per_backend_success"].values()) != w["success"], "per-backend counts do not sum to successes"), (pb.get("policy") != meta.get("policy"), f"proxy policy {pb.get('policy')} != {meta.get('policy')}"), (sum(b["completed"] for b in pb["backends"]) < w["success"], "proxy completed < loadgen successes"), ("setup_failed" in meta, f"setup failed: {meta.get('setup_failed')}")] if c]
    if meta.get("expected_events", 0) and (len(ev := jload(d / "events.json") if (d / "events.json").exists() else []) < meta["expected_events"] or any(not e.get("ok") for e in ev)):
        errs.append(f"events: {len(ev)}/{meta['expected_events']} applied, {sum(not e.get('ok') for e in ev)} failed")
    lag, er = s.get("send_lag_ms", {}).get("p99", 0), ((w["completed"] - w["success"]) / w["completed"] if w["completed"] else 0)
    warns = [m for c, m in [(lag > 25.0, f"generator send-lag p99 {lag:.1f} ms > 25.0 ms"), (er > 0.01, f"error rate {er:.1%} in measured window"), (abs(w["offered_rps"] - s["config"].get("rate_rps", w["offered_rps"])) > 0.02 * w["offered_rps"], "offered rate deviates >2% from configured rate")] if c]
    return {"valid": not errs, "errors": errs, "warnings": warns}
def stop_procs(procs):
    for sig in (signal.SIGTERM, signal.SIGKILL):
        for _, p, _ in reversed(procs):
            if p.poll() is None:
                try: os.killpg(p.pid, sig)
                except ProcessLookupError: pass
        end = time.time() + 8
        for _, p, _ in procs:
            try: p.wait(timeout=max(0.1, end - time.time()))
            except subprocess.TimeoutExpired: pass
        if all(p.poll() is not None for _, p, _ in procs): break
    for _, _, f in procs: f.close()
def wait_ready(url, procs, what, timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        for name, p, _ in procs:
            if p.poll() is not None: raise RuntimeError(f"{name} exited early (rc={p.returncode})")
        try: http_req(url, t=1); return
        except Exception: time.sleep(0.1)
    raise RuntimeError(f"{what} not ready within {timeout}s ({url})")
def sample_resources(pid, out_path, stop):
    hz = os.sysconf("SC_CLK_TCK")
    with open(out_path, "w") as f:
        f.write("t_unix,cpu_seconds,rss_kb\n")
        while not stop.is_set():
            try:
                st = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
                rss = next(int(l.split()[1]) for l in Path(f"/proc/{pid}/status").read_text().splitlines() if l.startswith("VmRSS"))
                f.write(f"{time.time():.3f},{(int(st[11]) + int(st[12])) / hz:.3f},{rss}\n"); f.flush(); stop.wait(1.0)
            except Exception: return
def run_events(backends, events, events_log, t_launch, stop):
    log = []
    for ev in sorted(events, key=lambda e: dur(e["at"])):
        if stop.wait(max(0, t_launch + dur(ev["at"]) - time.time())): break
        rec = dict(ev, at=ev["at"], applied_unix_nano=time.time_ns(), ok=False)
        try:
            if ev["action"] != "backend_delay": raise RuntimeError(f"unsupported local action {ev['action']}")
            http_req(f"http://{next(b for b in backends if b['id'] == ev['backend'])['metrics_listen']}/admin/delay?d={gostr(dur(ev['delay']))}", "POST"); rec["ok"] = True
        except Exception as e: rec["error"] = str(e)
        rec["done_unix_nano"] = time.time_ns(); log.append(rec); jdump(events_log, log)
def run_one(args, sc: dict, policy: str, rep: int, out_root: Path, overrides: dict, sc_path: Path = None) -> bool:
    if sc.get("mode", "local") != "local": sys.exit(f"scenario {sc['name']!r} requires netns (_extras/experiments/orchestrator.py)")
    if not (BIN / "rpclb").exists(): sys.exit("bin/rpclb missing: run make build")
    run_dir = out_root / sc["name"] / policy / f"rep{rep}"; shutil.rmtree(run_dir, ignore_errors=True); run_dir.mkdir(parents=True)
    shutil.copy(sc_path, run_dir / "scenario.yaml") if sc_path else (run_dir / "scenario.yaml").write_text(yaml.safe_dump(sc, sort_keys=False))
    backends, cfg = yaml.safe_load(CFG_EXP.read_text())["backends"][:sc["backends"]], yaml.safe_load(CFG_PROXY.read_text())
    proxy_grpc, proxy_metrics = cfg["listen"], cfg["metrics_listen"]
    meta = dict(scenario=sc["name"], mode="local", policy=policy, repetition=rep, seed=args.seed, proxy_overrides=overrides, started_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(), expected_events=len(sc.get("events", [])), git_rev=sh(["git", "-C", str(ROOT), "rev-parse", "--short", "HEAD"]) or "n/a", go_version=sh(["go", "version"]), kernel=platform.release(), cpus=os.cpu_count(), python=platform.python_version(), hostname=socket.gethostname(), scenario_config=sc)
    procs, stop, threads = [], threading.Event(), []
    start = lambda n, c, l: (f := open(l, "wb"), p := subprocess.Popen(c, stdout=f, stderr=subprocess.STDOUT, start_new_session=True), procs.append((n, p, f)))[1]
    try:
        for b in backends: start(f"backend-{b['id']}", [str(BIN / "rpclb"), "backend", "--id", b["id"], "--listen", b["listen"], "--metrics-listen", b["metrics_listen"], "--log-level", "warn"], run_dir / f"backend-{b['id']}.log")
        for b in backends: wait_ready(f"http://{b['metrics_listen']}/healthz", procs, f"backend {b['id']}")
        cfg.pop("backends", None)
        for k, p in [("ewma_alpha", ("alpha",)), ("stale_after", ("score", "stale_after")), ("active_weight", ("score", "active_weight")), ("explore_probability", ("score", "explore_probability"))]:
            if k in overrides: (cfg["ewma"] if len(p) == 1 else cfg["ewma"][p[0]])[p[-1]] = overrides[k]
        (gen_cfg := run_dir / "proxy-effective.yaml").write_text(yaml.safe_dump(cfg))
        pp = start("proxy", [str(BIN / "rpclb"), "proxy", "--config", str(gen_cfg), "--policy", policy, "--listen", proxy_grpc, "--metrics-listen", proxy_metrics, "--seed", str(args.seed), "--log-level", "info"] + [x for b in backends for x in ("--backend", f"{b['id']}={b['listen']}")], run_dir / "proxy.log")
        wait_ready(f"http://{proxy_metrics}/healthz", procs, "proxy"); time.sleep(1.5)
        for tgt, arg in [(sample_resources, (pp.pid, run_dir / "resources.csv", stop)), *([(run_events, (backends, sc["events"], run_dir / "events.json", time.time(), stop))] if sc.get("events") else [])]:
            threads.append(threading.Thread(target=tgt, args=arg, daemon=True)); threads[-1].start()
        wl = sc["workload"]
        lcmd = [str(BIN / "rpclb"), "loadgen", "--target", proxy_grpc, "--label", f"{sc['name']}/{policy}/rep{rep}", "--rate", str(wl["rate"]), "--duration", gostr(dur(wl["duration"])), "--warmup", gostr(dur(wl["warmup"])), "--timeout", gostr(dur(wl["timeout"])), "--work-micros", str(wl["work_micros"]), "--cpu-micros", str(wl.get("cpu_micros", 0)), "--payload-bytes", str(wl["payload_bytes"]), "--response-bytes", str(wl["response_bytes"]), "--conns", str(wl.get("conns", 1)), "--out", str(run_dir / "summary.json"), "--raw-out", str(run_dir / "raw.csv"), "--id-prefix", f"{policy[:4]}{rep}"]
        with open(run_dir / "loadgen.stderr", "wb") as lf: lp = subprocess.run(lcmd, stderr=lf, stdout=subprocess.DEVNULL, timeout=dur(wl["duration"]) + dur(wl["warmup"]) + 60)
        if lp.returncode: raise RuntimeError(f"loadgen rc={lp.returncode}: {(run_dir/'loadgen.stderr').read_text()[-300:]}")
        (run_dir / "proxy_backends.json").write_text(http_req(f"http://{proxy_metrics}/debug/backends")); (run_dir / "proxy_metrics.txt").write_text(http_req(f"http://{proxy_metrics}/metrics"))
    except Exception as e: meta["setup_failed"] = f"{type(e).__name__}: {e}"; print(f"  !! {e}", file=sys.stderr)
    finally: stop.set(); stop_procs(procs); [t.join(timeout=3) for t in threads]
    meta["finished_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat(); jdump(run_dir / "metadata.json", meta)
    res = validate(run_dir); jdump(run_dir / "run_status.json", res)
    summ = (lambda w: f"p50={w['latency_ms_success']['p50']:.1f} p95={w['latency_ms_success']['p95']:.1f} p99={w['latency_ms_success']['p99']:.1f} ms  success={w['success_rps']:.0f}/s")(jload(run_dir / "summary.json")["window"]) if (run_dir / "summary.json").exists() else ""
    print(f"  [{'VALID  ' if res['valid'] else 'INVALID'}] {sc['name']:<14} {policy:<19} rep{rep}  {summ}"); [print("         -", m) for m in res["errors"] + res["warnings"]]
    return res["valid"]
find_runs = lambda root: [dict(dir=st.parent, valid=jload(st)["valid"], scenario=(m := jload(st.parent / "metadata.json") if (st.parent / "metadata.json").exists() else {}).get("scenario", st.parent.parts[-3]), policy=m.get("policy", st.parent.parts[-2]), rep=m.get("repetition", 0)) for st in sorted(Path(root).rglob("run_status.json"))]
def events_by_backend(run_dir: Path, start_ns: int):
    if not (p := run_dir / "events.json").exists(): return {}
    out, open_ = {}, {}
    for e in jload(p):
        key, t = e.get("backend") or e.get("link"), (e["applied_unix_nano"] - start_ns) / 1e9
        if e["action"] == "impair" or (e["action"] == "backend_delay" and str(e.get("delay", "0")).strip() not in ("0", "0s", "0ms")): open_[key] = t
        elif key in open_: out.setdefault(key, []).append((open_.pop(key), t))
    for k, t0 in open_.items(): out.setdefault(k, []).append((t0, None))
    return out
def mean_ci(x, np):
    arr = np.asarray(list(x), dtype=float); n = len(arr)
    if n < 2: return (float(arr.mean()) if n else float("nan")), float("nan")
    try: from scipy import stats; tc = float(stats.t.ppf(0.975, n - 1))
    except Exception: tc = _T975.get(n - 1, 1.96)
    return float(arr.mean()), tc * float(arr.std(ddof=1)) / math.sqrt(n)
def _ana(root_arg: str):
    import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt, numpy as np, pandas as pd
    root = Path(root_arg); (root / "processed").mkdir(exist_ok=True); (root / "figures").mkdir(exist_ok=True)
    return root, plt, np, pd, lambda fig, p: (fig.tight_layout(), fig.savefig(p, dpi=140), plt.close(fig))
def _raw_series(d: Path, pd):
    s, raw = jload(d / "summary.json"), pd.read_csv(d / "raw.csv"); raw["t"] = raw.sched_offset_ms / 1000; raw["b"] = raw.t.astype(int)
    ok = raw[raw.code == "OK"]; sh0 = ok.groupby(["b", "backend"]).size().unstack(fill_value=0)
    return s, raw, ok, raw.groupby("b").lat_sched_ms.quantile(0.99), sh0.div(sh0.sum(axis=1), axis=0)
def cmd_analyze(root_arg: str) -> int:
    root, plt, np, pd, save = _ana(root_arg)
    if not (runs := find_runs(root)): sys.exit(f"no runs found under {root}")
    rows = []
    for r in runs:
        d, row = r["dir"], dict(scenario=r["scenario"], policy=r["policy"], rep=r["rep"], valid=r["valid"], dir=str(r["dir"]))
        if (d / "summary.json").exists():
            s = jload(d / "summary.json"); w = s["window"]
            row.update({f"lat_{k}": v for k, v in w["latency_ms_success"].items()}, offered_rps=w["offered_rps"], completed_rps=w["completed_rps"], success_rps=w["success_rps"], success=w["success"], errors=sum(w["errors_by_code"].values()), dropped=s["dropped_arrivals"], lag_p99_ms=s["send_lag_ms"].get("p99", float("nan")), **{f"share_{b}": sv for b, sv in w["per_backend_share"].items()})
            if (d / "resources.csv").exists() and len(rdf := pd.read_csv(d / "resources.csv")) >= 2:
                cpu, span = rdf.cpu_seconds.iloc[-1] - rdf.cpu_seconds.iloc[0], rdf.t_unix.iloc[-1] - rdf.t_unix.iloc[0]
                row.update(proxy_cpu_pct=100 * cpu / span if span else float("nan"), proxy_rss_mb=rdf.rss_kb.max() / 1024, proxy_cpu_ms_per_req=1000 * cpu / max(s["started"], 1) * (span / max((s["end_unix_nano"] - s["start_unix_nano"]) / 1e9, 1e-9)))
        rows.append(row)
    df, out, fig_dir = pd.DataFrame(rows), root / "processed", root / "figures"; df.to_csv(out / "runs.csv", index=False); bad, v = [r for r in runs if not r["valid"]], df[df.valid]
    if v.empty: sys.exit("no valid runs to compare")
    t = pd.DataFrame([dict(scenario=sc, policy=pol, n=len(g), **{k: val for m in METRICS if m in g for k, val in zip((m, f"{m}_ci95"), mean_ci(g[m].dropna(), np))}) for (sc, pol), g in v.groupby(["scenario", "policy"])])
    t["pi"] = t.policy.map({p: i for i, p in enumerate(POLICY_ORDER)}); t = t.sort_values(["scenario", "pi"]).drop(columns="pi"); t.to_csv(out / "policy_comparison.csv", index=False)
    L = ["# Policy comparison (generated by bench.py)", "", "Latency is from scheduled arrival (open loop), successful RPCs only, post warm-up.", ""] + ([f"**{len(bad)} invalid run(s) excluded:** " + ", ".join(f"{r['scenario']}/{r['policy']}/rep{r['rep']}" for r in bad), ""] if bad else [])
    for sc, g in t.groupby("scenario", sort=False):
        L += [f"## {sc}", "", "| policy | n | p50 ms | p95 ms | p99 ms | max ms | success rps | errors | p99 vs RR | CI overlap |", "|---|---|---|---|---|---|---|---|---|---|"]; rr = g[g.policy == "round-robin"]
        for _, r in g.iterrows():
            b = rr.iloc[0] if not rr.empty and r.policy != "round-robin" else None; rel = f"{100*(r.lat_p99-b.lat_p99)/b.lat_p99:+.0f}%" if b is not None else "-"
            ov = ("n/a (n<2)" if pd.isna(r.lat_p99_ci95) or pd.isna(b.lat_p99_ci95) else ("yes" if (r.lat_p99 - r.lat_p99_ci95 <= b.lat_p99 + b.lat_p99_ci95 and b.lat_p99 - b.lat_p99_ci95 <= r.lat_p99 + r.lat_p99_ci95) else "NO")) if b is not None else "-"
            fmt = lambda m, d=1: f"{r[m]:.{d}f} +/- {r[m+'_ci95']:.{d}f}" if pd.notna(r[m + "_ci95"]) else f"{r[m]:.{d}f}"
            L.append(f"| {r.policy} | {r.n} | {fmt('lat_p50',2)} | {fmt('lat_p95')} | {fmt('lat_p99')} | {r.lat_max:.0f} | {r.success_rps:.1f} | {r.errors:.0f} | {rel} | {ov} |")
        L.append("")
    (root / "report.md").write_text("\n".join(L)); print("\n".join(L)); scen = list(dict.fromkeys(v.scenario))
    def bars(ax, metric, ylabel, log=False, title=""):
        w = 0.8 / len(POLICY_ORDER)
        for i, pol in enumerate(POLICY_ORDER): mh = [mean_ci(v[(v.scenario == sc) & (v.policy == pol)][metric].dropna(), np) for sc in scen]; ax.bar(np.arange(len(scen)) + i * w, [m for m, _ in mh], w, yerr=[0 if np.isnan(h) else h for _, h in mh], capsize=3, label=pol, color=COLORS[pol])
        ax.set_xticks(np.arange(len(scen)) + w); ax.set_xticklabels(scen, rotation=15); ax.set_ylabel(ylabel); ax.set_title(title); log and ax.set_yscale("log")
    fig, axs = plt.subplots(1, 3, figsize=(16, 4.5)); [bars(ax, m, "latency (ms, log)", True, f"{lb} latency") for ax, (m, lb) in zip(axs, [("lat_p50", "p50"), ("lat_p95", "p95"), ("lat_p99", "p99")])]; axs[0].legend(); save(fig, fig_dir / "latency_percentiles.png")
    fig, ax = plt.subplots(figsize=(8, 4.5)); bars(ax, "success_rps", "successful RPCs / s", title="Completed throughput"); ax.legend(); save(fig, fig_dir / "throughput.png")
    if "proxy_cpu_pct" in v: fig, axs = plt.subplots(1, 2, figsize=(11, 4)); bars(axs[0], "proxy_cpu_pct", "proxy CPU (%)", title="Proxy CPU"); bars(axs[1], "proxy_rss_mb", "proxy RSS (MB)", title="Proxy memory"); axs[0].legend(); save(fig, fig_dir / "proxy_overhead.png")
    cols, pal = sorted(c for c in v.columns if c.startswith("share_")), plt.get_cmap("tab10"); fig, axs = plt.subplots(1, len(scen), figsize=(4.5 * len(scen), 4), sharey=True, squeeze=False)
    for ax, sc in zip(axs[0], scen):
        bot = np.zeros(len(POLICY_ORDER))
        for j, c in enumerate(cols): vals = np.nan_to_num([v[(v.scenario == sc) & (v.policy == p)][c].mean() for p in POLICY_ORDER]); ax.bar(range(len(POLICY_ORDER)), vals, bottom=bot, label=c.replace("share_", ""), color=pal(j)); bot += vals
        ax.set_xticks(range(len(POLICY_ORDER))); ax.set_xticklabels([p.replace("-", "\n") for p in POLICY_ORDER], fontsize=8); ax.set_title(sc)
    axs[0][0].set_ylabel("share of successful RPCs"); axs[0][-1].legend(title="backend"); save(fig, fig_dir / "routing_distribution.png")
    if (ev_runs := [r for r in runs if r["valid"] and (r["dir"] / "events.json").exists()]):
        rec_rows = []
        for sc in dict.fromkeys(r["scenario"] for r in ev_runs):
            sr, (fig, axs), target = [r for r in ev_runs if r["scenario"] == sc], plt.subplots(2, 1, figsize=(11, 7), sharex=True), None
            for pol in POLICY_ORDER:
                P99, SH = [], []
                for r in (x for x in sr if x["policy"] == pol):
                    s, _, _, p99, sh_df = _raw_series(r["dir"], pd); ev = events_by_backend(r["dir"], s["start_unix_nano"]); target = target or ev; P99.append(p99); SH.append(sh_df)
                    for be, ivs in ev.items():
                        for (t0, t1) in ivs:
                            if t1 is None or be not in sh_df: continue
                            hit = sh_df[be][sh_df.index >= t1]; hit = hit[hit >= 0.8 / sh_df.shape[1]]; base = p99[(p99.index >= max(0, t0 - 5)) & (p99.index < t0)].median(); ok = p99[p99.index >= t1]; ok = ok[ok <= 1.5 * base]
                            rec_rows.append(dict(scenario=sc, policy=pol, rep=r["rep"], backend=be, impaired_from_s=t0, cleared_at_s=t1, share_recovery_s=(hit.index[0] - t1) if len(hit) else None, latency_settle_s=(ok.index[0] - t1) if len(ok) else None))
                if P99:
                    axs[0].plot(pd.concat(P99, axis=1).median(axis=1), label=pol, color=COLORS[pol])
                    for be in (target or {}):
                        if (cs := [s_i[be] for s_i in SH if be in s_i]): axs[1].plot(pd.concat(cs, axis=1).mean(axis=1), color=COLORS[pol], ls={"b1": "-", "b2": "--", "b3": ":"}.get(be, "-"), label=f"{pol} -> {be}")
            for ax in axs: [ax.axvspan(t0, t1 if t1 is not None else ax.get_xlim()[1], color="red", alpha=0.07) for ivs in (target or {}).values() for (t0, t1) in ivs]
            axs[0].set_yscale("log"); axs[0].set_ylabel("p99 latency (ms)"); axs[0].legend(); axs[0].set_title(f"{sc}: congestion transitions"); axs[1].set_ylabel("traffic share"); axs[1].set_xlabel("time (s)"); axs[1].legend(fontsize=7, ncol=3); save(fig, fig_dir / f"transition_{sc}.png")
        pd.DataFrame(rec_rows).to_csv(out / "recovery.csv", index=False)
    return 0 if not bad else 1
def cmd_recovery(root_arg: str) -> int:
    root, plt, _, pd, save = _ana(root_arg); rows, curves = [], {}
    for r in find_runs(root):
        if not r["valid"]: continue
        s, raw, ok, _, sh_df = _raw_series(r["dir"], pd); t0, t1 = events_by_backend(r["dir"], s["start_unix_nano"])["b3"][0]; sh = sh_df["b3"]
        low = sh[sh.index >= t0]; low = low[low <= 0.05]; react = (low.index[0] - t0) if len(low) else None; thr, after1 = 0.8 / ok.backend.nunique(), sh[sh.index >= t1]; idx = list(after1.index)
        rec = next((b - t1 for i, b in enumerate(idx[:-2]) if all(after1.loc[idx[i + k]] >= thr for k in range(3))), None)
        variant = r["dir"].parts[len(root.parts)]; curves.setdefault(variant, []).append(sh); rows.append(dict(variant=variant, rep=r["rep"], reaction_s=react, recovery_s=rec, p99_during_ms=raw[(raw.t >= t0) & (raw.t < t1)].lat_sched_ms.quantile(0.99)))
    df = pd.DataFrame(rows).sort_values(["variant", "rep"]); df.to_csv(root / "processed/recovery_study.csv", index=False); print(df.to_string(index=False))
    fig, ax = plt.subplots(figsize=(10, 4.5)); [ax.plot(m.index, m.values, label=v) for v, ss in curves.items() for m in [pd.concat(ss, axis=1).mean(axis=1)]]
    ax.axvspan(6, 16, color="red", alpha=0.07); ax.axhline(1 / 3, color="k", lw=0.5, ls=":"); ax.set_xlabel("time (s); shaded = b3 degraded (+40 ms)"); ax.set_ylabel("b3 share"); ax.set_title("ewma-p2c recovery study"); ax.legend(); save(fig, root / "figures/recovery_study.png"); return 0
def main():
    ap = argparse.ArgumentParser(description=__doc__); sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run"); [r.add_argument(f, **kw) for f, kw in [("--scenario", dict(required=True)), ("--catalog", dict(default="configs/experiments.yaml")), ("--policy", dict(required=True)), ("--rep", dict(type=int, default=1)), ("--out", dict(default="results/adhoc")), ("--seed", dict(type=int, default=1)), ("--ewma-alpha", dict(type=float)), ("--stale-after", {}), ("--active-weight", dict(type=float)), ("--explore-probability", dict(type=float)), ("--tag", dict(default=""))]]
    m = sub.add_parser("matrix"); [m.add_argument(f, **kw) for f, kw in [("--matrix", dict(default="configs/experiments.yaml")), ("--group", dict(default="core")), ("--out", dict(required=True)), ("--reps", dict(type=int)), ("--only", {})]]
    [sub.add_parser(c).add_argument("dirs" if c == "validate" else "results_dir", **({"nargs": "+"} if c == "validate" else {})) for c in ("validate", "analyze", "recovery")]; args = ap.parse_args()
    if args.cmd == "validate":
        ok = True
        for arg in args.dirs: d = Path(arg); res = validate(d); jdump(d / "run_status.json", res); print(("VALID   " if res["valid"] else "INVALID ") + str(d)); ok &= res["valid"]; [print("  -", m) for m in res["errors"] + res["warnings"]]
        sys.exit(0 if ok else 1)
    if args.cmd in ("analyze", "recovery"): sys.exit((cmd_analyze if args.cmd == "analyze" else cmd_recovery)(args.results_dir))
    if args.cmd == "run":
        ov = {k: v for k, v in dict(ewma_alpha=args.ewma_alpha, stale_after=args.stale_after, active_weight=args.active_weight, explore_probability=args.explore_probability).items() if v is not None}
        p = resolve_path(args.scenario); sc, sc_path = (yaml.safe_load(p.read_text()), p) if p.is_file() else (yaml.safe_load(resolve_path(args.catalog).read_text())["scenarios"][args.scenario], None)
        sys.exit(0 if run_one(args, sc, args.policy, args.rep, Path(args.out) / (args.tag or ""), ov, sc_path) else 1)
    mx = yaml.safe_load(resolve_path(args.matrix).read_text()); args.seed, reps = mx.get("seed", 1), args.reps or mx["repetitions"]; out = Path(args.out); out.mkdir(parents=True, exist_ok=True); rng, bad = random.Random(args.seed), 0
    for sc in [sc for g in (mx["groups"].keys() if args.group == "all" else [args.group]) for n in mx["groups"][g] for sc in [mx["scenarios"][n]] if not args.only or sc["name"] in set(args.only.split(","))]:
        print(f"== {sc['name']}: {sc.get('description','')}")
        for rep in range(1, reps + 1):
            order = list(mx["policies"]); rng.shuffle(order)
            for pol in order: bad += 0 if run_one(args, sc, pol, rep, out, mx.get("proxy_overrides", {})) else 1
    (out / "skipped.json").write_text("[]"); print(f"\nfinished: {bad} invalid run(s). Results in {out}"); sys.exit(1 if bad else 0)
if __name__ == "__main__": main()
