#!/usr/bin/env python3

import glob
import os
import sys
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

R = "results"
ALGOS = ["rr", "probe", "inflight"]
BACKENDS = ["127.0.0.1:9001", "127.0.0.1:9002", "127.0.0.1:9003", "127.0.0.1:9004"]
SLOW = "127.0.0.1:9004"
VICTIM = "127.0.0.1:9002"
EXPECTED_FILES = {"small_short.txt", "medium_short.txt", "large_short.txt", "long_lines.txt"}
SEEDS = len(EXPECTED_FILES)
MIN_WINDOWS = 10
problems = []


def nearest_rank(vals, p):
    v = np.sort(np.asarray(vals))
    return v[max(0, int(np.ceil(p / 100 * len(v))) - 1)]


def load_requests(path):
    df = pd.read_csv(path).sort_values("timestamp").reset_index(drop=True)
    return df.iloc[SEEDS:].copy()


def served_files(rundir):
    names = set()
    for p in glob.glob(f"{rundir}/run/backend*/metrics.csv"):
        names |= set(pd.read_csv(p)["filename"])
    return names


# ------------------------------------------------------------------ B13 ----
def b13():
    rows, win_rows, wait_rows = [], [], []
    for a in ALGOS:
        d = f"{R}/b13_{a}"
        extra = served_files(d) - EXPECTED_FILES
        if extra:
            problems.append(f"{d}: backends served files outside the A27 workload: {sorted(extra)[:4]} "
                            "(stray files in workload/? e.g. Windows *:Zone.Identifier)")
        req = load_requests(f"{d}/lb_requests.csv")
        n = len(req)
        counts = req["backend"].value_counts()
        for b in BACKENDS:
            rows.append({"algo": a, "backend": b, "requests": int(counts.get(b, 0)),
                         "fraction": round(counts.get(b, 0) / n, 4)})

        h = pd.read_csv(f"{d}/health.csv")
        t0 = h["timestamp"].min()
        req["win"] = ((req["timestamp"] - t0) // 1.0).astype(int)      # health_interval = 1 s
        full = sorted(req["win"].unique())[1:-1]                        # drop partial first/last windows
        if len(full) < MIN_WINDOWS:
            problems.append(f"{d}: only {len(full)} full 1 s windows (< {MIN_WINDOWS}); "
                            "increase the request count so the run lasts longer")
        for w in full:
            g = req[req.win == w]
            share = g["backend"].value_counts(normalize=True)
            win_rows.append({"algo": a, "window": w, "n": len(g), "top_share": share.iloc[0],
                             "top_backend": share.index[0], "slow_share": share.get(SLOW, 0.0)})

        for i, b in enumerate(BACKENDS, start=1):
            p = f"{d}/run/backend{i}/metrics.csv"
            if os.path.exists(p):
                m = pd.read_csv(p)
                w = (m["start_ns"] - m["arrival_ns"]) / 1e6
                wait_rows.append({"algo": a, "backend": b, "n": len(m),
                                  "waiting_p50_ms": round(nearest_rank(w, 50), 3),
                                  "waiting_p99_ms": round(nearest_rank(w, 99), 3)})

    dist = pd.DataFrame(rows); dist.to_csv(f"{R}/b13_distribution.csv", index=False)
    wins = pd.DataFrame(win_rows); wins.to_csv(f"{R}/b13_probe_windows.csv", index=False)
    wait = pd.DataFrame(wait_rows); wait.to_csv(f"{R}/b13_backend_waiting.csv", index=False)

    print("\n== B13 distribution (fraction of requests) ==")
    print(dist.pivot(index="backend", columns="algo", values="fraction")[ALGOS])
    print("\n== per-window (1 s = one probe interval) concentration ==")
    print(wins.groupby("algo").agg(windows=("window", "count"), top_share_mean=("top_share", "mean"),
                                    top_share_max=("top_share", "max"),
                                    slow_share_mean=("slow_share", "mean")).round(3))
    print("\n== per-backend waiting (backend-side) ==")
    print(wait.to_string(index=False))

    fig, ax = plt.subplots(figsize=(6.4, 3.4))
    x = np.arange(len(BACKENDS)); wdt = 0.26
    for k, a in enumerate(ALGOS):
        f = dist[dist.algo == a].set_index("backend").loc[BACKENDS, "fraction"]
        ax.bar(x + (k - 1) * wdt, f.values * 100, wdt, label=a)
    ax.axhline(25, color="grey", ls=":", lw=1)
    ax.set_xticks(x)
    ax.set_xticklabels(["b1 (9001)", "b2 (9002)", "b3 (9003)", "b4 (9004)\nSLOW 1 thread"])
    ax.set_ylabel("% of requests"); ax.set_title("B13: share of requests per backend"); ax.legend()
    fig.tight_layout(); fig.savefig(f"{R}/plot_b13_distribution.png", dpi=150); plt.close(fig)

    fig, axs = plt.subplots(1, 2, figsize=(7.2, 2.9), sharey=True)
    for ax, a in zip(axs, ["probe", "inflight"]):
        h = pd.read_csv(f"{R}/b13_{a}/health.csv"); t0 = h["timestamp"].min()
        for b in BACKENDS:
            g = h[(h.backend == b) & (h.status == "healthy")]
            ax.plot(g["timestamp"] - t0, g["queue_depth"], marker=".", lw=0.8,
                    label=b.split(":")[1] + (" (slow)" if b == SLOW else ""))
        ax.set_title(f"queue depth seen by HEALTH ({a} run)", fontsize=9); ax.set_xlabel("seconds")
    axs[0].set_ylabel("queue depth"); axs[0].legend(fontsize=7)
    fig.tight_layout(); fig.savefig(f"{R}/plot_b13_depth.png", dpi=150); plt.close(fig)

    fig, ax = plt.subplots(figsize=(6.4, 2.8))
    for a in ALGOS:
        g = wins[wins.algo == a]
        ax.plot(g["window"], g["top_share"] * 100, marker=".", lw=0.8, label=a)
    ax.axhline(25, color="grey", ls=":", lw=1)
    ax.set_xlabel("probe interval (1 s windows)"); ax.set_ylabel("% to busiest backend")
    ax.set_title("share of each 1 s window sent to a single backend"); ax.legend(fontsize=8)
    fig.tight_layout(); fig.savefig(f"{R}/plot_b13_windows.png", dpi=150); plt.close(fig)


# ------------------------------------------------------------------ B14 ----
def read_events(path):
    ev = {}
    for line in open(path):
        parts = line.split()
        ev[parts[0]] = float(parts[1])
    return ev


def b14_row(d):
    name = os.path.basename(d)
    mode = "retry" if name.startswith("b14_retry") else "noretry"
    ev = read_events(f"{d}/events.txt")
    ev.setdefault("client_stop", ev.get("load_end"))   # runs made by older drivers
    h = pd.read_csv(f"{d}/health.csv")
    req_all = pd.read_csv(f"{d}/lb_requests.csv").sort_values("timestamp")
    req = req_all.iloc[SEEDS:]
    # drop the tail created by stopping the client (requests cut off by the stop)
    req = req[req.timestamp < ev["client_stop"] - 0.2]
    interval = 1.0
    algo = "inflight"
    for line in open(f"{d}/lb.log"):
        if "algo=" in line:
            algo = line.split("algo=")[1].split()[0]

    why = []
    extra = served_files(d) - EXPECTED_FILES
    if extra:
        why.append(f"served files outside the A27 workload: {sorted(extra)[:3]}")
    after_kill = req[req.timestamp > ev["kill"]]
    after_restart = req[req.timestamp > ev["restart"] + 1.5]
    if len(after_kill) < 100 or (len(after_kill) and after_kill.timestamp.max() < ev["restart"]):
        why.append("load ended before the restart (kill/restart did not happen under load)")
    if len(after_restart) < 100:
        why.append("too little load after the restart to observe re-entry")
    if why:
        problems.append(f"{name}: INVALID -- " + "; ".join(why))

    hv = h[h.backend == VICTIM]
    down = hv[(hv.timestamp >= ev["kill"]) & (hv.status == "down")]
    detect = down["timestamp"].min() - ev["kill"] if len(down) else np.nan
    back = hv[(hv.timestamp >= ev["restart"]) & (hv.status == "healthy")]
    reenter_probe = back["timestamp"].min() - ev["restart"] if len(back) else np.nan
    after = req[(req.timestamp >= ev["restart"]) & (req.backend == VICTIM) & (req.outcome == "ok")]
    first_dispatch = after["timestamp"].min() - ev["restart"] if len(after) else np.nan

    fails = req[~req.outcome.isin(["ok", "backend_err", "client_gone"])]
    window = fails[fails.timestamp >= ev["kill"] - 0.5]
    cl = open(f"{d}/client.log").read().splitlines()
    client_err = sum(1 for l in cl if l.startswith("error:"))
    prev = hv[hv.timestamp <= ev["kill"]]["timestamp"].max()
    win = req[(req.timestamp >= ev["kill"]) & (req.timestamp <= ev["kill"] + (0 if np.isnan(detect) else detect))]
    victim_share = float((win.backend == VICTIM).mean()) if len(win) else np.nan
    # Mechanism check for the probe algorithm: it routes on the LAST depth snapshot, so the
    # dead backend's expected share in the detection window is 1/k if it was one of the k
    # backends tied at the lowest reported depth, and 0 if it was not.
    last = h[h.timestamp <= ev["kill"]].sort_values("timestamp").groupby("backend").tail(1)
    last = last[last.status == "healthy"]
    dmap = dict(zip(last.backend, last.queue_depth))
    mn = min(dmap.values()) if dmap else 0
    tied = [b for b, v in dmap.items() if v == mn]
    stale_k = len(tied) if VICTIM in tied else 0
    stale_pred = (1.0 / len(tied)) if VICTIM in tied else 0.0
    victim_depth = int(dmap.get(VICTIM, -1))
    row = {
        "trial": name, "mode": mode, "algo": algo, "valid": not why,
        "victim_last_depth": victim_depth, "min_last_depth": int(mn),
        "stale_min_k": stale_k, "predicted_share_if_probe": round(stale_pred, 3),
        "victim_share_in_window": round(victim_share, 3),
        "kill_phase_s": round(ev["kill"] - prev, 3),
        "detect_s": round(detect, 3), "detect_over_interval": round(detect / interval, 2),
        "failed_lb_view": len(window), "failed_client_view": client_err,
        "failures_by_outcome": window["outcome"].value_counts().to_dict(),
        "last_failure_after_kill_s": round(window["timestamp"].max() - ev["kill"], 3) if len(window) else np.nan,
        "reenter_probe_s": round(reenter_probe, 3),
        "first_dispatch_after_restart_s": round(first_dispatch, 3),
        "requests_logged": len(req),
        "kill_at_s": round(ev["kill"] - ev["load_start"], 2),
        "load_s": round(ev["client_stop"] - ev["load_start"], 2),
    }
    return row, ev, hv, req, fails


def b14():
    rows = []
    fig, axs = plt.subplots(2, 1, figsize=(7.2, 4.6), sharex=True)
    main = {"b14_noretry": axs[0], "b14_retry": axs[1]}
    for d in sorted(glob.glob(f"{R}/b14_*")):
        if not os.path.exists(f"{d}/events.txt"):
            continue
        name = os.path.basename(d)
        row, ev, hv, req, fails = b14_row(d)
        rows.append(row)
        if name in main:
            ax = main[name]; t0 = ev["load_start"]
            ok = req[req.outcome == "ok"]
            ax.hist(ok["timestamp"] - t0, bins=np.arange(0, ev["client_stop"] - t0 + 0.5, 0.5),
                    color="#9ecae1", label="completed requests / 0.5 s")
            ax2 = ax.twinx()
            ax2.plot(fails["timestamp"] - t0, np.ones(len(fails)), "r|", ms=10)
            ax2.set_yticks([]); ax2.set_ylim(0, 1.5)
            for k, c in [("kill", "red"), ("restart", "green")]:
                ax.axvline(ev[k] - t0, color=c, ls="--", lw=1)
            dn = hv[hv.status == "down"]
            ax.plot(dn["timestamp"] - t0, np.zeros(len(dn)), "kx", label="probe: down")
            ax.set_title(f"B14 ({row['mode']}): kill -9 backend 2 (red), restart (green); red ticks = failed requests", fontsize=8)
            ax.set_ylabel("req / 0.5 s"); ax.legend(fontsize=7, loc="upper right")
    axs[-1].set_xlabel("seconds since load start")
    fig.tight_layout(); fig.savefig(f"{R}/plot_b14_timeline.png", dpi=150); plt.close(fig)
    s = pd.DataFrame(rows); s.to_csv(f"{R}/b14_summary.csv", index=False)
    print("\n== B14 ==")
    print(s.drop(columns=["failures_by_outcome"]).to_string(index=False))
    print(s[["trial", "failures_by_outcome"]].to_string(index=False))


if __name__ == "__main__":
    b13()
    b14()
    if problems:
        print("\n!! INVALID RESULTS -- do not build a report from this data:")
        for p in problems:
            print("   -", p)
        sys.exit(2)
    print("\nAll runs passed validation.")
