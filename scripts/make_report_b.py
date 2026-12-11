#!/usr/bin/env python3

import sys
import numpy as np
import pandas as pd
from reportlab.lib import colors
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import inch
from reportlab.platypus import Image, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

FORCE = "--force" in sys.argv
ss = getSampleStyleSheet()
ss.add(ParagraphStyle("H1", fontSize=14, leading=17, spaceAfter=5, fontName="Helvetica-Bold"))
ss.add(ParagraphStyle("H2", fontSize=10.5, leading=13, spaceBefore=7, spaceAfter=3, fontName="Helvetica-Bold"))
ss.add(ParagraphStyle("B", fontSize=8.7, leading=11.2, spaceAfter=4))
ss.add(ParagraphStyle("S", fontSize=7.4, leading=9))
P = lambda t, s="B": Paragraph(t, ss[s])


def table(data, widths, align_from=1, font=7.4):
    t = Table(data, colWidths=widths, hAlign="LEFT")
    t.setStyle(TableStyle([
        ("FONTSIZE", (0, 0), (-1, -1), font),
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#dde6f0")),
        ("GRID", (0, 0), (-1, -1), 0.35, colors.grey),
        ("ALIGN", (align_from, 0), (-1, -1), "RIGHT"),
        ("TOPPADDING", (0, 0), (-1, -1), 1.6), ("BOTTOMPADDING", (0, 0), (-1, -1), 1.6),
    ]))
    return t


dist = pd.read_csv("results/b13_distribution.csv")
wins = pd.read_csv("results/b13_probe_windows.csv")
wait = pd.read_csv("results/b13_backend_waiting.csv")
b14 = pd.read_csv("results/b14_summary.csv")
B = ["127.0.0.1:900%d" % i for i in (1, 2, 3, 4)]
SLOW = B[3]
FAST = B[:3]

# ---------------------------------------------------------------- numbers ----
share = {a: {b: float(dist[(dist.algo == a) & (dist.backend == b)].fraction.iloc[0]) * 100 for b in B}
         for a in ["rr", "probe", "inflight"]}
wmean = {a: float(wins[wins.algo == a].top_share.mean()) * 100 for a in share}
wmax = {a: float(wins[wins.algo == a].top_share.max()) * 100 for a in share}
nwin = {a: int((wins.algo == a).sum()) for a in share}
W = {(r.algo, r.backend): (r.waiting_p50_ms, r.waiting_p99_ms) for r in wait.itertuples()}
fast_p50_rr = np.mean([W[("rr", b)][0] for b in FAST])

# probe run: busiest vs least-busy of the three identical backends
pshare = {b: share["probe"][b] for b in FAST}
hi = max(pshare, key=pshare.get); lo = min(pshare, key=pshare.get)
bn = lambda b: "b" + b[-1]

# depth signal seen by the probe algorithm for the slow backend
hl = pd.read_csv("results/b13_probe/health.csv")
sd = hl[(hl.backend == SLOW) & (hl.status == "healthy")].queue_depth.values
flips = int(np.sum((sd[1:] > 0) != (sd[:-1] > 0)))

nr = b14[(b14["mode"] == "noretry") & (b14.algo == "inflight")]
pr = b14[(b14["mode"] == "noretry") & (b14.algo == "probe")]
rt = b14[b14["mode"] == "retry"]
assert len(nr) and len(pr) and len(rt), "B14 summary is missing trials"
rt0 = rt.iloc[0]


def nearest_phase(row, pool):
    return pool.iloc[(pool.kill_phase_s - row.kill_phase_s).abs().argmin()]


pair = nearest_phase(pr.iloc[0], nr)             # inflight trial at the most similar phase to probe #1
ratio = pair.failed_lb_view / max(1, pr.iloc[0].failed_lb_view)
retry_pair = nearest_phase(rt0, nr)
fd_gap = (b14.first_dispatch_after_restart_s - b14.reenter_probe_s)
sumpd = (b14.kill_phase_s + b14.detect_s)

# ----------------------------------------------------------- claim checks ----
pr_err = (pr.victim_share_in_window - pr.predicted_share_if_probe).abs()
claims = [
    ("inflight gives the slow backend less than a fair share", share["inflight"][SLOW] < 25),
    ("probe gives the slow backend less than a fair share", share["probe"][SLOW] < 25),
    ("probe herds more than inflight (busiest-window share)", wmean["probe"] > wmean["inflight"] + 3),
    ("inflight improves the slow backend's waiting p99 over rr", W[("inflight", SLOW)][1] < W[("rr", SLOW)][1]),
    ("inflight keeps routing to the dead backend (mean share in window > 25%)", nr.victim_share_in_window.mean() > 0.25),
    ("probe keeps routing to the dead backend in at least one trial (share > 20%)", pr.victim_share_in_window.max() > 0.20),
    ("probe's dead-backend share follows the stale snapshot (|observed - 1/k| <= 0.2 in every trial)", bool((pr_err <= 0.2).all())),
    ("retry loses fewer requests than the same-phase no-retry run", rt0.failed_lb_view < retry_pair.failed_lb_view),
    ("phase + detect ~ one interval in every trial", bool(((sumpd - 1.0).abs() < 0.06).all())),
    ("every trial is valid", bool(b14.valid.all())),
    ("LB view == client view of failures in every trial", bool((b14.failed_lb_view == b14.failed_client_view).all())),
]
bad = [d for d, ok in claims if not ok]
for d, ok in claims:
    print(("  ok   " if ok else "  FAIL ") + d)
if bad and not FORCE:
    print("\nThe data does not support the report's qualitative claims listed as FAIL.")
    print("Edit the prose in this script to match the data, or rerun with --force.")
    sys.exit(1)

# ------------------------------------------------------------------ story ----
story = [P("Assignment 2, Part B &mdash; Load Balancer: Report", "H1")]

story.append(P("1. Design and the two algorithms (B12)", "H2"))
story.append(P(
    "The LB is thread-per-connection (B4) with one independent <b>prober thread per backend</b> (B7). "
    "It is protocol-aware: it parses the request line (and the PUT size / GET <i>OK n</i>) so it can apply "
    "B6 exactly &mdash; <i>ERR</i> if the backend fails before any response byte reached the client, connection "
    "close afterwards. The unmodified Part A client works through it by pointing "
    "<code>server.ip/port</code> of its config at the LB (B2); the four backends are the unmodified Part A server. "
    "Probes run on an absolute 1 s cadence; a probe fails on connect error, malformed reply, or no complete reply "
    "within the interval, and every probe is logged (<code>timestamp,backend,status,rtt_ms,queue_depth</code>; depth "
    "is &minus;1 for a failed probe)."))
_rows = [
    ["--algo", "Selects the healthy backend with the lowest&hellip;", "State class (B12)", "Staleness"],
    ["probe", "queue depth <b>reported by the last HEALTH probe</b>", "probe-cadence", "up to 1 interval (1 s)"],
    ["inflight", "<b>requests in flight</b> from this LB (+1 on dispatch, &minus;1 on completion)", "real-time, LB-local", "none"],
    ["rr (baseline)", "&mdash; next in rotation", "reads no state", "&mdash;"],
]
_t = Table([[P(c, "S") for c in r] for r in _rows], colWidths=[58, 232, 92, 90], hAlign="LEFT")
_t.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#dde6f0")),
                        ("GRID", (0, 0), (-1, -1), 0.35, colors.grey),
                        ("TOPPADDING", (0, 0), (-1, -1), 1.6), ("BOTTOMPADDING", (0, 0), (-1, -1), 1.6)]))
story += [_t, Spacer(1, 3), P(
    "Ties are broken round-robin <i>among the tied backends</i>, so each is picked equally often (an earlier rotating-start-index "
    "scan was not uniform: replaying the logged snapshots through it reproduced its skew exactly, so it was replaced). "
    "Choose-and-increment is done under one mutex so two threads "
    "cannot pick the same &ldquo;least-loaded&rdquo; backend from the same snapshot. <b>Extra:</b> an optional "
    "<code>--retry</code> flag (off by default = spec-literal B6) ejects a backend that fails before the first response "
    "byte and retries elsewhere; it is used only to answer B14.")]

# ---- B13
nreq = int(dist[dist.algo == "rr"].requests.sum())
story.append(P("2. Per-backend distribution with one slow backend (B13)", "H2"))
story.append(P(
    "<b>Setup.</b> Backends 9001&ndash;9004 all run <code>--sched fcfs</code> (B8); backend 4 has "
    "<code>server_threads=1</code>, the others 4. Load: Part A <code>client load</code> through the LB, the four-file "
    f"A27 workload, <b>{nreq:,} requests</b>, 16 closed-loop client threads, health interval 1 s, one run per algorithm "
    f"(seed PUTs excluded; {min(nwin.values())}&ndash;{max(nwin.values())} full one-second probe windows per run). "
    "Each backend has its own storage, pre-populated with the workload. Analysis validates every run (only the four A27 "
    "files served; enough probe windows) and refuses to build otherwise."))
piv = {a: share[a] for a in share}
rows = [["Backend", "rr %", "probe %", "inflight %"]]
for i, b in enumerate(B):
    rows.append(["b%d (900%d)%s" % (i + 1, i + 1, " SLOW" if b == SLOW else "")] +
                [f"{piv[a][b]:.1f}" for a in ["rr", "probe", "inflight"]])
rows.append(["busiest backend per 1 s window: mean / max"] + [f"{wmean[a]:.0f} / {wmax[a]:.0f}" for a in ["rr", "probe", "inflight"]])
rows.append(["slow backend waiting p50 / p99 (ms)"] + [f"{W[(a, SLOW)][0]:.2f} / {W[(a, SLOW)][1]:.1f}" for a in ["rr", "probe", "inflight"]])
story += [table(rows, [190, 78, 78, 78]), Spacer(1, 3),
          Image("results/plot_b13_distribution.png", width=3.25 * inch, height=1.72 * inch)]
story.append(P(
    f"<b>rr</b> is exactly 25% each by construction; it reads nothing, so the slow backend gets a full quarter and "
    f"queues (waiting p50 {W[('rr', SLOW)][0]:.2f} ms vs ~{fast_p50_rr:.2f} ms on the fast ones). <b>inflight</b> gives the slow "
    f"backend {share['inflight'][SLOW]:.1f}% and the others {min(share['inflight'][b] for b in FAST):.1f}&ndash;"
    f"{max(share['inflight'][b] for b in FAST):.1f}%: a slow backend's requests stay in flight longer, so its counter is higher "
    f"at more decision points and it is skipped more often; equalising in-flight counts makes shares track completion rates, "
    f"and its waiting p99 falls from {W[('rr', SLOW)][1]:.1f} ms (rr) to {W[('inflight', SLOW)][1]:.1f} ms. It stays above the "
    f"capacity-proportional 1/13 &asymp; 7.7% because the counter only reflects load, not service rate, and on a shared machine "
    f"four workers need not deliver 4&times; the throughput of one. <b>probe</b> gives the slow backend "
    f"{share['probe'][SLOW]:.1f}% &mdash; the right direction &mdash; but its shares among the three <i>identical</i> backends "
    f"differ by {max(pshare.values()) - min(pshare.values()):.1f} points "
    f"({' / '.join(f'{share['probe'][b]:.1f}' for b in FAST)}%), against {max(share['inflight'][b] for b in FAST) - min(share['inflight'][b] for b in FAST):.1f} for inflight."))
story.append(P(
    f"<b>Behaviour between probes.</b> The depth the algorithm sees is a once-per-second sample of a quantity that changes in "
    f"milliseconds, and it is not updated by the algorithm's own decisions. Whichever backend showed the lowest depth keeps "
    f"winning every decision until the next probe, so the LB <i>herds</i>: in its worst window the busiest backend received "
    f"<b>{wmax['probe']:.0f}%</b> of a full second of traffic, and on average {wmean['probe']:.0f}% per window (rr "
    f"{wmean['rr']:.0f}%, inflight {wmean['inflight']:.0f}%). The herded backend then reports a deep queue at the next probe and "
    f"is abandoned &mdash; the slow backend's reported depth swings between zero and non-zero {flips} times in {len(sd)} probes "
    f"(max {int(sd.max())}). Backend-side, the busiest identical backend ({bn(hi)}, {pshare[hi]:.1f}% of requests) has waiting "
    f"p99 {W[('probe', hi)][1]:.1f} ms vs {W[('probe', lo)][1]:.1f} ms on the least busy ({bn(lo)})."))
story += [Image("results/plot_b13_windows.png", width=3.3 * inch, height=1.45 * inch),
          Image("results/plot_b13_depth.png", width=4.4 * inch, height=1.77 * inch)]

# ---- B14
story.append(P("3. Fault injection (B14)", "H2"))
story.append(P(
    "<b>Setup.</b> Four equal backends, 16 clients. The load is unbounded and is stopped by the driver 6 s <i>after</i> the "
    "restart, so the kill (t&asymp;5 s) and the restart (6 s later) are guaranteed to land under load however fast the "
    "machine is (a fixed request count can finish before the kill and silently test nothing &mdash; the analysis checks "
    "this). A request counts as failed if the client got <i>ERR</i> or the connection closed before the declared byte "
    "count (B6); the LB's log and the client's error lines agreed exactly in every trial. <i>phase</i> = time from the "
    "victim's last probe to the kill."))
order = list(nr.trial) + list(pr.trial) + list(rt.trial)
lab = {}
for grp, name in ((nr, "inflight"), (pr, "probe")):
    for k, t in enumerate(grp.trial, 1):
        lab[t] = f"{name} #{k}"
lab[rt0.trial] = "inflight + retry"
rows = [["Trial", "algo", "retry", "phase s", "detect s", "failed", "victim share*", "re-entry: probe s", "first dispatch s"]]
for t in order:
    r = b14[b14.trial == t].iloc[0]
    rows.append([lab[t], r["algo"], "on" if r["mode"] == "retry" else "off", f"{r['kill_phase_s']:.2f}",
                 f"{r['detect_s']:.2f}", int(r["failed_lb_view"]), f"{r['victim_share_in_window']*100:.0f}%",
                 f"{r['reenter_probe_s']:.2f}", f"{r['first_dispatch_after_restart_s']:.2f}"])
story += [table(rows, [78, 42, 34, 40, 42, 38, 62, 74, 70], align_from=3),
          P("*share of all requests dispatched to the dead backend between the kill and its detection (fair share = 25%).", "S"),
          Spacer(1, 2)]
allnr = b14[b14["mode"] == "noretry"]
mid = int(sum(eval(x).get("closed_midstream", 0) for x in allnr.failures_by_outcome))
# probe mechanism table
mrows = [[P(h, "S") for h in ["Trial", "phase s", "victim depth / lowest depth at last probe", "tied at lowest (k)", "predicted share", "observed share", "failed"]]]
for t in pr.trial:
    r = b14[b14.trial == t].iloc[0]
    mrows.append([lab[t], f"{r['kill_phase_s']:.2f}", (f"{int(r['victim_last_depth'])} / {int(r['min_last_depth'])}" if r['victim_last_depth'] >= 0 else "n/a (probe in flight at kill)"),
                  (str(int(r['stale_min_k'])) if r['stale_min_k'] else "victim not tied"),
                  f"{r['predicted_share_if_probe']*100:.0f}%", f"{r['victim_share_in_window']*100:.0f}%", int(r['failed_lb_view'])])
in_set = pr[pr.stale_min_k > 0]; out_set = pr[pr.stale_min_k == 0]
rng = lambda a, b: (f'{int(a)}' if int(a) == int(b) else f'{int(a)}&ndash;{int(b)}')
story.append(P(
    f"<b>Detection.</b> <i>phase + detect &asymp; 1.0 s</i> (&plusmn;{float((sumpd-1).abs().max()):.2f}) in every trial, so detection time "
    f"ranges over (0, 1 interval] depending on where in the cycle the kill lands (mean &asymp; 0.5 interval; observed "
    f"{b14.detect_s.min():.2f}&ndash;{b14.detect_s.max():.2f} s). The worst case is one interval because a refused connect fails "
    f"instantly; a <i>hung</i> backend would need up to one more interval for the reply timeout. <b>Failures and why.</b> "
    f"Requests routed to the dead backend before detection fail at once with <i>ERR backend unreachable</i> (connection refused, "
    f"before any byte &mdash; B6's ERR clause); the few requests mid-transfer at the instant of the kill lose their connection "
    f"(close clause; {mid} such across the {len(allnr)} no-retry trials). Neither algorithm has a liveness signal faster than the "
    f"probe, so <b>both keep routing to the dead backend until detection</b>, and the loss is roughly share &times; request rate "
    f"&times; detection time: {int(allnr.failed_lb_view.min())}&ndash;{int(allnr.failed_lb_view.max())} failures across the "
    f"{len(allnr)} no-retry trials. What differs is <i>why</i> the victim keeps getting traffic. <b>inflight:</b> a failed request "
    f"releases its in-flight slot immediately, so the dead backend's counter sits near 0 and it looks idle; it took "
    f"{nr.victim_share_in_window.min()*100:.0f}&ndash;{nr.victim_share_in_window.max()*100:.0f}% of requests in the detection window "
    f"(fair share 25%). <b>probe:</b> the share is fixed by the last depth snapshot &mdash; 1/k if the dead backend was one of "
    f"the k backends tied at the lowest reported depth, otherwise 0 &mdash; and the table below shows observed shares "
    f"({pr.victim_share_in_window.min()*100:.0f}&ndash;{pr.victim_share_in_window.max()*100:.0f}%) matching that prediction (largest "
    f"error {pr_err.max()*100:.0f} points). When the victim was in the lowest-depth set it lost "
    f"{rng(in_set.failed_lb_view.min(), in_set.failed_lb_view.max()) if len(in_set) else '0'} requests; when it was not, "
    f"{rng(out_set.failed_lb_view.min(), out_set.failed_lb_view.max()) if len(out_set) else '0'}. So probe's exposure is decided by "
    f"the luck of the snapshot (it can even herd a whole window onto a dead backend), inflight's by a systematic idle-looking "
    f"counter; with {len(pr)} trials each we do <b>not</b> rank them on failures &mdash; the dominant factors are where the kill "
    f"falls in the probe cycle and which snapshot was current. <b>Re-entry.</b> After the restart the first healthy probe came "
    f"{b14.reenter_probe_s.min():.2f}&ndash;{b14.reenter_probe_s.max():.2f} s later (probe phase plus a few ms for the server to bind) and "
    f"the first request reached the backend {fd_gap.min()*1000:.0f}&ndash;{fd_gap.max()*1000:.0f} ms after that &mdash; re-entry takes up to one interval."))
_mt = table(mrows, [78, 44, 126, 82, 62, 62, 40], align_from=1)
from reportlab.platypus import KeepTogether
story += [KeepTogether([_mt]), Spacer(1, 3)]
story.append(Image("results/plot_b14_timeline.png", width=4.6 * inch, height=2.9 * inch))
story.append(P(
    f"<b>What would be required to reach zero failures.</b> (i) Failover before the first response byte &mdash; implemented as "
    f"<code>--retry</code>: {int(rt0.failed_lb_view)} failures vs {int(retry_pair.failed_lb_view)} at a similar phase "
    f"({rt0.kill_phase_s:.2f} vs {retry_pair.kill_phase_s:.2f} s); the remainder are requests already mid-transfer. (ii) Those cannot be hidden by an "
    f"LB that streams: bytes have already reached the client. Zero needs the LB to <i>buffer</i> the whole response (GET) or "
    f"request body (PUT) so it can replay the request on another backend, or the client to retry the idempotent request; both "
    f"cost latency/memory or client changes. Faster detection (shorter interval) only shrinks the window."))

story.append(P("4. Trade-offs between the algorithms", "H2"))
story.append(P(
    f"<b>probe (probe-cadence state)</b> is cheap and sees <i>backend-side</i> truth, including load from clients that bypass this "
    f"LB, but the snapshot is stale and not updated by its own choices, so it herds and oscillates (busiest 1 s window "
    f"{wmean['probe']:.0f}% on average, {wmax['probe']:.0f}% at worst, vs {wmean['inflight']:.0f}% for inflight). The same staleness decides "
    f"its fault behaviour: a dead backend that was lowest at the last probe gets 1/k of the window's traffic (up to "
    f"{pr.victim_share_in_window.max()*100:.0f}% observed), one that was not gets none &mdash; high variance, no liveness awareness. "
    f"<b>inflight (real-time state)</b> reacts instantly and spreads load smoothly (busiest-window share {wmean['inflight']:.0f}% on average), gives the "
    f"slow backend a smaller share ({share['inflight'][SLOW]:.0f}% vs 25%) <i>and</i> a better slow-backend tail (waiting p99 "
    f"{W[('inflight', SLOW)][1]:.1f} ms vs {W[('rr', SLOW)][1]:.1f} for rr), and its load decisions need no probe data &mdash; but it only knows what "
    f"<i>this</i> LB sent, and a backend that fails <i>fast</i> looks idle to it (share {nr.victim_share_in_window.min()*100:.0f}&ndash;"
    f"{nr.victim_share_in_window.max()*100:.0f}% of the window) until a probe or passive ejection intervenes. <b>rr</b> is trivially fair and never "
    f"herds, but is blind to both slowness and death (25% to each until the probe notices). Neither state-based algorithm protects "
    f"against a dead backend by itself; in practice the combination is best: real-time in-flight counts for load, health probes "
    f"for liveness and queue visibility, and eject-and-retry for the window before a probe fires."))

doc = SimpleDocTemplate("report_B.pdf", pagesize=(612, 792), topMargin=0.5 * inch, bottomMargin=0.5 * inch,
                        leftMargin=0.62 * inch, rightMargin=0.62 * inch)
doc.build(story)
print("wrote report_B.pdf")
