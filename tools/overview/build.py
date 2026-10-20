"""Build docs/RescueMesh-Phase1-overview.pdf: the system, its design decisions, the measured
results, what is done and what is not, and how to test it on six physical machines.

    python tools/overview/build.py

Needs reportlab and matplotlib, and the result sets in results/ (tools/fetch_results.sh)."""
import datetime
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))

from reportlab.lib import colors  # noqa: E402
from reportlab.lib.enums import TA_CENTER  # noqa: E402
from reportlab.lib.pagesizes import A4  # noqa: E402
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet  # noqa: E402
from reportlab.lib.units import cm  # noqa: E402
from reportlab.platypus import (Image, KeepTogether, PageBreak, Paragraph, Preformatted, SimpleDocTemplate, Spacer, Table,  # noqa: E402
                                TableStyle)
from reportlab.platypus.tableofcontents import TableOfContents  # noqa: E402

import data  # noqa: E402
import figures  # noqa: E402
import keyfigures  # noqa: E402

ROOT = data.ROOT
OUT_PDF = os.path.join(ROOT, "docs", "RescueMesh-Phase1-overview.pdf")
FIG_DIR = os.path.join(ROOT, "results", "overview-figs")

BLUE = colors.HexColor("#2a6fd6")
INK = colors.HexColor("#1d2330")
MUTED = colors.HexColor("#5b6472")
RULE = colors.HexColor("#d5dbe5")
SHADE = colors.HexColor("#f2f5fa")

ss = getSampleStyleSheet()
S = {
    "title": ParagraphStyle("title", parent=ss["Title"], fontName="Helvetica-Bold", fontSize=24, leading=29, textColor=INK, spaceAfter=10),
    "subtitle": ParagraphStyle("subtitle", parent=ss["Normal"], fontSize=12.5, leading=17, textColor=MUTED, alignment=TA_CENTER),
    "h1": ParagraphStyle("h1", parent=ss["Heading1"], fontName="Helvetica-Bold", fontSize=16, leading=20, textColor=INK, spaceBefore=4, spaceAfter=8),
    "h2": ParagraphStyle("h2", parent=ss["Heading2"], fontName="Helvetica-Bold", fontSize=12, leading=15, textColor=BLUE, spaceBefore=10, spaceAfter=4),
    "h3": ParagraphStyle("h3", parent=ss["Heading3"], fontName="Helvetica-Bold", fontSize=10, leading=13, textColor=INK, spaceBefore=6, spaceAfter=2),
    "body": ParagraphStyle("body", parent=ss["Normal"], fontName="Helvetica", fontSize=9.3, leading=13.2, textColor=INK, spaceAfter=5),
    "bullet": ParagraphStyle("bullet", parent=ss["Normal"], fontName="Helvetica", fontSize=9.3, leading=13, textColor=INK, leftIndent=12, bulletIndent=2, spaceAfter=2),
    "small": ParagraphStyle("small", parent=ss["Normal"], fontName="Helvetica", fontSize=7.8, leading=10, textColor=MUTED),
    "cell": ParagraphStyle("cell", parent=ss["Normal"], fontName="Helvetica", fontSize=7.9, leading=9.8, textColor=INK),
    "cellb": ParagraphStyle("cellb", parent=ss["Normal"], fontName="Helvetica-Bold", fontSize=7.9, leading=9.8, textColor=INK),
    "code": ParagraphStyle("code", parent=ss["Code"], fontName="Courier", fontSize=7.6, leading=9.4, textColor=INK, backColor=SHADE, borderPadding=(4, 4, 4, 4), leftIndent=4, spaceBefore=3, spaceAfter=7),
    "caption": ParagraphStyle("caption", parent=ss["Normal"], fontName="Helvetica-Oblique", fontSize=7.8, leading=10, textColor=MUTED, spaceAfter=8),
    "toc0": ParagraphStyle("toc0", fontName="Helvetica-Bold", fontSize=9.5, leading=13, leftIndent=0, spaceBefore=3),
    "toc1": ParagraphStyle("toc1", fontName="Helvetica", fontSize=8.3, leading=10.6, leftIndent=14, textColor=MUTED),
    "tochead": ParagraphStyle("tochead", fontName="Helvetica-Bold", fontSize=16, leading=20, textColor=INK, spaceAfter=10),
}


class Doc(SimpleDocTemplate):
    def afterFlowable(self, f):
        if isinstance(f, Paragraph) and f.style.name in ("h1", "h2"):
            level = 0 if f.style.name == "h1" else 1
            key = "h%d" % id(f)
            self.canv.bookmarkPage(key)
            self.notify("TOCEntry", (level, f.getPlainText(), self.page, key))


def page_decor(canvas, doc):
    canvas.saveState()
    canvas.setFont("Helvetica", 7.5)
    canvas.setFillColor(MUTED)
    canvas.drawString(2 * cm, 1.2 * cm, "RescueMesh - Phase 1 overview")
    canvas.drawRightString(A4[0] - 2 * cm, 1.2 * cm, str(doc.page))
    canvas.setStrokeColor(RULE)
    canvas.line(2 * cm, 1.5 * cm, A4[0] - 2 * cm, 1.5 * cm)
    canvas.restoreState()


def esc(t):
    return t.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def P(t, st="body"):
    return Paragraph(t, S[st])


def B(items):
    return [Paragraph(t, S["bullet"], bulletText="•") for t in items]


def code(t):
    return Preformatted(t.strip("\n"), S["code"])


def table(rows, widths, head=True, zebra=True):
    body = []
    for i, r in enumerate(rows):
        st = S["cellb"] if head and i == 0 else S["cell"]
        body.append([c if not isinstance(c, str) else Paragraph(c, st) for c in r])
    t = Table(body, colWidths=widths, repeatRows=1 if head else 0)
    style = [("VALIGN", (0, 0), (-1, -1), "TOP"), ("LINEBELOW", (0, 0), (-1, 0), 0.8, INK), ("LINEBELOW", (0, 1), (-1, -1), 0.25, RULE),
             ("TOPPADDING", (0, 0), (-1, -1), 2.5), ("BOTTOMPADDING", (0, 0), (-1, -1), 2.5), ("LEFTPADDING", (0, 0), (-1, -1), 3), ("RIGHTPADDING", (0, 0), (-1, -1), 3)]
    if head:
        style.append(("BACKGROUND", (0, 0), (-1, 0), SHADE))
    t.setStyle(TableStyle(style))
    return t


def fig(path, width_cm, caption):
    if not path or not os.path.exists(path):
        return [P("<i>(figure missing: no data)</i>", "small")]
    from reportlab.lib.utils import ImageReader
    iw, ih = ImageReader(path).getSize()
    w = width_cm * cm
    return [KeepTogether([Image(path, width=w, height=w * ih / iw), P(caption, "caption")])]


def f0(x):
    return f"{x:,.0f}"


def f1(x):
    return f"{x:,.1f}"


def build():
    K = keyfigures.key_numbers()
    el = K["election"]
    if "100-200" in el:
        K["election_text"] = (
            f"Shorter timeouts shorten the outage: {f0(el['100-200'][0])} ms at 100-200 against {f0(el['150-300'][0])} ms at the default "
            f"150-300. At 50-100 ms some runs started extra elections (up to {el['50-100'][2]:.0f} in a run). 150-300 ms stays the default "
            "for now: the campaign was measured with it, and on real machines, with real network jitter and disks that stall, a "
            "narrower margin may cause elections that the emulation did not show. 100-200 ms is a candidate to adopt if it starts no "
            "extra election on the physical machines (design log D65).")
    F = figures.all_figures(FIG_DIR)
    src = data.USED
    today = datetime.date.today().strftime("%B %d, %Y").replace(" 0", " ")
    W = A4[0] - 4 * cm
    story = []

    # ------------------------------------------------------------------ title
    story += [Spacer(1, 4.5 * cm), P("RescueMesh", "title"), P("Phase 1 overview", "subtitle"), Spacer(1, 0.4 * cm),
              P("The system, the design decisions behind it, the measured results,<br/>what is done and what is not, and how to test it on six machines", "subtitle"),
              Spacer(1, 1.6 * cm),
              P(f"CSCE 4411, Fall 2026 term project<br/>Prepared {today}", "subtitle"), Spacer(1, 4.2 * cm),
              P("All numbers in this document come from the project's own measurements, made on six emulated machines on one host "
                "(three cloud peers and a client machine in Linux network namespaces, 0.2 ms links, one shared disk). "
                "Nothing has yet run on six physical machines; section 9 says how to do it. Each experiment is 30 runs of about "
                "10,000 requests unless stated otherwise; error bars and the &plusmn; values are 95% confidence intervals across runs.", "small"),
              PageBreak()]
    toc = TableOfContents()
    toc.levelStyles = [S["toc0"], S["toc1"]]
    story += [P("Contents", "tochead"), toc, PageBreak()]

    # ------------------------------------------------------------------ 1 summary
    story += [P("1. Summary", "h1"),
              P("RescueMesh is a three-peer cloud, written in Rust, that coordinates a simulated emergency response on a campus. "
                "Users report incidents and offer resources; the cloud computes a response plan for each incident (who goes, by "
                "which route, with what). Phase 1 asks for that service plus election-based load balancing, tolerance of a peer that "
                "stops responding for up to 20 seconds, recovery of that peer, and statistically meaningful stress measurements."),
              P("<b>What was built.</b> Two elections, kept apart. For every request the three peers elect the <i>worker</i> by "
                "exchanging bids that measure their current load. Rarely, they elect a <i>coordinator</i> with Raft, written for this "
                "project; the coordinator only orders commands in a replicated log, which keeps all three copies of the state identical. "
                "Every replicated command is conditional, so a retry or a duplicate is harmless and each request has exactly one "
                "accepted result."),
              P("<b>What the measurements say.</b>")]
    story += B([
        f"Across {f0(K['runs'])} runs of the final campaign ({K['requests'] / 1e6:.1f} million answered requests) and {K['study_runs']} study runs: "
        f"<b>{K['failed']} failed requests</b> and <b>{K['inconsistent']} runs with diverging replicas</b>.",
        f"With one peer made slow, metric bidding served {f0(K['imb_metric_thr'])} requests per second, against {f0(K['imb_random_thr'])} for a "
        f"random choice and {f0(K['imb_static_thr'])} for always picking the highest ID; the slow peer received {K['imb_metric_share'] * 100:.0f}% of the work.",
        f"On a healthy cluster bidding brings no clear gain: at 16 users metric served {f0(K['scale_metric_16_thr'])} and random "
        f"{f0(K['scale_random_16_thr'])} requests per second, at 32 users both about {f0(K['scale_metric_32_thr'])}. Its value is under imbalance, "
        "which is the trade-off the survey predicted.",
        f"When the coordinator stops responding, service resumes after {f0(min(K['fail_8_gap'], K['fail_32_gap'], K['fail_64_gap']))}-"
        f"{f0(max(K['fail_8_gap'], K['fail_32_gap'], K['fail_64_gap']))} ms on average (worst run {f0(max(K['fail_8_gapmax'], K['fail_32_gapmax'], K['fail_64_gapmax']))} ms); "
        f"the returning peer catches up in {f1(min(K['fail_8_rec'], K['fail_32_rec'], K['fail_64_rec']) / 1000)}-"
        f"{f1(max(K['fail_8_rec'], K['fail_32_rec'], K['fail_64_rec']) / 1000)} s.",
        f"Pre-vote matters: without it a returning peer forced {f1(K['prevote_no-pre-vote_elections'])} elections per run, with it "
        f"{f1(K['prevote_default_elections'])}.",
    ])
    story += [P("<b>What is not done.</b> Nothing has run on six physical machines. The Phase 1 report and each member's contribution "
                "section are not written. A few items of the team's own survey were judged not worth doing (section 5.3). "
                "Section 8 is the full checklist.")]

    # ------------------------------------------------------------------ 2 system
    story += [PageBreak(), P("2. What the system is", "h1"),
              P("Six machines take part: three run the cloud peers (<font face='Courier'>rm-node</font>), three run many simulated "
                "users each (<font face='Courier'>rm-load</font>). The peers are equals; none is configured as the master. Each has "
                "its own disk for its copy of the log.")]
    story += fig(F.get("architecture"), 16.5, "Figure 1. The six machines. Every user sends each request to all three peers; the peers talk to each other "
                                              "over their own links; each keeps its log on its own disk.")
    story += [P("2.1 Inside one peer", "h2"),
              P("One event loop owns all protocol state: Raft, the replicated state machine, the open bid rounds and the work in progress. "
                "Nothing else touches that state, so there are no locks to get wrong. Around it:")]
    story += B([
        "network tasks, one pair per connection, which encode and decode messages off the loop;",
        "a log-writer thread, so a slow disk never blocks the loop (a blocked loop sends no heartbeats and looks dead);",
        "a pool of planner threads, because computing a plan is CPU work that must not delay message handling;",
        "an event-log writer, which records elections, suspicions, recoveries and slow disk syncs as JSON lines.",
    ])
    story += [P("Under overload, messages that keep the cluster alive (Raft, pings, disk reports) are handled before client requests and bids, "
                "so a busy peer is slow for clients but does not look dead to the other peers."),
              P("2.2 The code", "h2")]
    story += [table([
        ["Part", "Files", "What it does"],
        ["Transport, types", "<font face='Courier'>net.rs, types.rs, util.rs</font>", "Framed TCP links that drop instead of queueing; every message and command type; clocks, PRNG"],
        ["Coordinator election and log", "<font face='Courier'>raft/</font>", "Raft with pre-vote, check-quorum, read index, snapshots, leadership transfer; durable storage; simulation tests"],
        ["Replicated state", "<font face='Courier'>sm.rs</font>", "Incidents, resources, leases, assignments, configuration; deterministic and conditional"],
        ["Planner", "<font face='Courier'>planner.rs</font>", "Dijkstra over the campus grid, Hungarian matching, voting over many travel-time scenarios"],
        ["Worker election", "<font face='Courier'>select.rs, loadmon.rs</font>", "Cost function, tie rule, baselines; the six load measurements"],
        ["Node", "<font face='Courier'>node.rs</font>", "The event loop: bidding, applying commands, failure detection, recovery, faults"],
        ["Client side", "<font face='Courier'>client.rs, stats.rs, bin/rm-load.rs</font>", "Multicast client with retries; workload generator and experiment runner; statistics"],
        ["Baselines", "<font face='Courier'>baseline.rs</font>", "Bully and Chang-Roberts, in simulation, for comparison with Raft"],
    ], [3.3 * cm, 4.2 * cm, W - 7.5 * cm])]

    # ------------------------------------------------------------------ 3 how it works
    story += [PageBreak(), P("3. How it works", "h1"), P("3.1 One request", "h2")]
    story += fig(F.get("request_path"), 16.5, "Figure 2. The life of one request.")
    story += B([
        "<b>The client multicasts.</b> The request gets an ID before the first send and keeps it through every retry, so a retry is "
        "the same request and the cloud returns the stored result instead of computing it again.",
        "<b>Bids.</b> Each eligible peer computes a cost: a weighted mean of its queue length, CPU use, delay to the other peers, recent "
        "time per plan, disk sync time and recent reliability, each normalized to 0..1. It sends the cost with a random nonce.",
        "<b>The winner.</b> Costs are grouped into buckets of width 0.05; the lowest bucket wins, the nonce breaks ties, then the node ID. "
        "Every peer holding the same bids computes the same winner. Only the peer that believes it won proposes the assignment.",
        "<b>The log decides.</b> Raft orders the assignment; every replica checks the attached bids again before applying it. If two "
        "peers each believed they won, the first valid proposal wins and the second is a no-op.",
        "<b>The work.</b> The winner plans against a fresh snapshot of the state and proposes <i>Complete(request, attempt, plan)</i>. It "
        "is accepted only if the attempt is still current and every resource the plan claims is unchanged since the snapshot; accepting "
        "it reserves (leases) those resources. Any peer that holds the client's connection then answers.",
    ])
    story += [P("3.2 A peer that stops responding", "h2")]
    story += B([
        "The coordinator suspects a peer after 400 ms without an acknowledgement and commits <i>MarkIneligible</i>. A suspicion can be "
        "wrong; a wrongly suspected peer simply asks to be let back in.",
        "That peer's open requests are bid for again as attempt 2. If the old worker finishes later, its result names attempt 1 and is "
        "rejected, so each request still has one accepted completion.",
        "If the silent peer was the coordinator, the other two elect a new one (randomized timeouts of 150-300 ms, pre-vote, majority of two).",
        "Work that stays assigned for over 5 s although its worker looks alive is offered again too.",
    ])
    story += [P("3.3 Coming back", "h2"),
              P("A returning peer catches up from the coordinator: missing log entries, paced two batches at a time, or a snapshot if it is "
                "too far behind. It may take work again only after it has heard from the current coordinator, applied everything that "
                "coordinator had committed, and been marked eligible through the log. Pre-vote stops it from deposing the working "
                "coordinator with the higher term it accumulated while cut off."),
              P("3.4 Failures the peers inject themselves", "h2"),
              P("The project's failure model is that the peers periodically elect one of themselves to go silent for up to 20 s. Here the "
                "coordinator nominates a victim and a duration, and the choice takes effect only when a majority has committed it; the "
                "state machine refuses a second fault while one is pending. The victim counts the duration on its own clock from the moment "
                "it applies the decision, so clocks that disagree cannot stretch or cancel it.")]
    story += [P("3.5 Timers", "h2"), table([
        ["Timer", "Default", "Why this value"],
        ["Election timeout", "150-300 ms, random", "Measured against 50-100, 75-150, 100-200 and 500-1000 ms (section 6.7)"],
        ["Coordinator heartbeat", "50 ms", "A third of the shortest election timeout"],
        ["Suspicion of a peer", "400 ms without an acknowledgement", "150-2000 ms made no measurable difference and no false suspicion (D43)"],
        ["Bid window", "20 ms", "5 ms would do on a 0.2 ms LAN; kept larger for real networks (D43)"],
        ["Assignment not committed: bid again", "250 ms", ""],
        ["Unapplied command re-sent", "every 150 ms, 40 times", "Re-sent at once when a new coordinator is known"],
        ["Work not completed: reassign", "5 s", "Measured on the deciding node's own clock (D44)"],
        ["Client re-send", "1 s, doubling to 4 s; 60 s deadline", "The deadline equals the retention of completed requests"],
        ["Resource lease", "1 s", ""],
        ["Snapshot", "every 20,000 entries, staggered per node", "Staggered so the peers never all rewrite their logs at once (D33)"],
    ], [4.3 * cm, 4.3 * cm, W - 8.6 * cm])]

    # ------------------------------------------------------------------ 4 decisions
    story += [Spacer(1, 10), P("4. The main design decisions", "h1"),
              P("Every decision, alternative and reversal is recorded in <font face='Courier'>docs/design-log.md</font> (entries D1-D69); "
                "this table is the short version. The numbers are the ones that settled each decision.")]
    dec = [
        ["Decision", "Instead of", "Why", "Log"],
        ["Two separate elections: worker per request, coordinator rarely", "One leader that also does all the work; a Raft election per request",
         "One leader does no load balancing; an election per request costs a timeout. This was the survey's conclusion.", "D1"],
        ["Only the peer that believes it won proposes the assignment", "Every peer proposes; the coordinator collects the bids",
         "One log entry per request instead of three; the peers, not the coordinator, elect the worker.", "D4"],
        ["Buckets for ties, then a random nonce", "\"Equal if within 0.05\"",
         "A tolerance is not transitive, so the winner could depend on the order bids are read. Buckets give a total order; the nonce spreads work.", "D5"],
        ["Integer costs", "Floating point", "Every replica re-computes the winner; integers give the same answer on every machine.", "D6"],
        ["Service time weighted most (250/100/50/500/50/50)", "400/150/50/250/50/100",
         f"With a slow peer {f0(K.get('w_new_thr', 0))} against {f0(K.get('w_old_thr', 0))} requests per second and p99 {f0(K.get('w_new_p99', 0))} against "
         f"{f0(K.get('w_old_p99', 0))} ms over 30 runs; no difference on a healthy cluster.", "D42, D63"],
        ["Raft, written for the project, with pre-vote and check-quorum", "Bully, a ring, Paxos",
         "Survives false suspicion and keeps every committed decision when the coordinator changes. Pre-vote cut elections per returning peer "
         f"from {f1(K['prevote_no-pre-vote_elections'])} to {f1(K['prevote_default_elections'])}.", "D10, D56"],
        ["Log writes on their own thread; nothing revealed before it is on disk", "Write and sync on the event loop",
         "A blocking sync took a light-load request to 40 ms and froze the loop for up to 1.7 s, causing false elections.", "D9, D23, D48"],
        ["One accepted completion, not one execution", "Stopping the old worker",
         "A node cannot tell a slow peer from a dead one. A late result names an old attempt and is rejected; the cost is wasted CPU.", "D15"],
        ["Optimistic check of resource versions", "Locking resources before planning",
         "A lock held by a worker that then goes silent blocks everyone. A version check never blocks and detects a conflict at one point.", "D16"],
        ["Time in the state machine comes only from commands", "Each replica's own clock", "Replicas apply the same command at different real times.", "D18"],
        ["Timeouts measured on the deciding node's own clock", "Comparing timestamps from other machines",
         "With clocks 6 s apart, 862 reassignments per run instead of 3; after the change, 4.", "D44"],
        ["Peer links drop instead of queueing", "Buffering for an unreachable peer",
         "Every protocol above retries on its own; a backlog delivered after a reconnect would be stale.", "D20"],
        ["Keep-alive traffic before load", "One queue",
         "Under overload heartbeats waited behind client requests and healthy peers looked dead.", "D29"],
        ["Catch-up paced by acknowledgements", "Sending the whole backlog",
         "A peer 20,000 entries behind was sent 80 MB at once; the longest gap at 64 users fell from 16 s to under 0.4 s.", "D31, D34"],
        ["Fault injection is a committed command", "Each node decides with its own timer", "Two nodes could go silent together and lose the majority.", "D12"],
    ]
    story += [table(dec, [4.1 * cm, 3.4 * cm, W - 9.0 * cm, 1.5 * cm])]

    # ------------------------------------------------------------------ 5 survey
    story += [Spacer(1, 10), P("5. The algorithms, against the team's Phase 0 survey", "h1"),
              P("The survey concluded with \"metric bidding for the worker and full Raft agreement for the coordinator and shared records\". "
                "That is what was built. This section checks the rest of what the survey proposed and planned.")]
    story += [P("5.1 Used as proposed", "h2")]
    story += B([
        "The cost of a server, Equation (1): a weighted sum of six measurements in [0, 1] (in integers, so every replica agrees).",
        "The tie rule, Equation (2): bucket, then nonce, then node ID.",
        "The bid message BID(request, attempt, node, cost, sample version, nonce), with a round number added for retries.",
        "Assignments that carry their bid set, missing bids and configuration version, re-checked by every replica, including that they "
        "were made under the configuration in force.",
        "Raft for a fixed group of three: persistent term, vote and log; full replication; snapshots; catch-up; read index for "
        "authoritative status queries; pre-vote and check-quorum; leadership transfer.",
        "The conditional commands AssignIfUnassigned, ReassignIfCurrent, CompleteIfCurrent and ExpireIfVersion.",
        "Static-ID and uniform-random baselines on the same agreement layer.",
    ])
    story += [P("5.2 Changed on purpose", "h2"), table([
        ["The survey said", "The code does", "Why"],
        ["Any peer may submit the proposed winner", "Only the believed winner proposes", "One log entry per request instead of three"],
        ["A status query is forwarded to the coordinator", "Only the coordinator answers", "The client already sends to all three; forwarding adds a hop"],
        ["I/O term is 1 - available I/O capability", "Normalized log sync time", "Same direction; the log is the only I/O a peer does"],
        ["A conflict causes retry or visible reconciliation", "Retry three times, then escalate with nothing claimed", "The reconciliation state belongs to client claims in Phase 2"],
    ], [5.0 * cm, 5.0 * cm, W - 10.0 * cm])]
    story += [P("5.3 Judged not worth doing", "h2")]
    story += B([
        "<b>Delay to the originating client in the bid.</b> Not promised by the survey (it says \"communication delay\" without saying to whom); "
        "every client shares a LAN with every peer, so the value would be the same for all three; it carries 5% of the cost.",
        "<b>Bully and the ring inside the running cloud.</b> Neither replicates state, so they could not order the shared records. They are "
        "compared with Raft in simulation instead (below).",
        "<b>Reordering on the running system.</b> One TCP link does not reorder; the Raft simulation covers it.",
    ])
    story += [P("5.4 Bully and the ring, measured in simulation", "h2"),
              P("Three peers, 2 ms per message, the leader fails. Bully and the ring are run under their own assumptions (no loss, a correct "
                "failure detector) and counted from the moment a node knows the leader is dead; Raft's time includes noticing, because its "
                "election timeout is its failure detector."),
              table([
                  ["Algorithm, who notices", "Messages", "Time to agree", "When the old leader returns", "If the leader is only slow"],
                  ["Bully, node 2", "2", "7 ms", "takes the role back at once, without catching up", "two leaders at once"],
                  ["Bully, node 1 (worst case)", "5", "9 ms", "", ""],
                  ["Ring, node 2", "4", "8 ms", "", ""],
                  ["Ring, node 1 (worst case)", "5", "10 ms", "", ""],
                  ["Raft with pre-vote (20 seeds)", "8.0", "199 ms", "stays a follower and catches up (20 of 20)", "only one of them can commit"],
              ], [4.2 * cm, 1.6 * cm, 2.1 * cm, 4.6 * cm, W - 12.5 * cm]),
              P("The Bully counts match the cases worked by hand in the survey. The textbook algorithms are cheaper per election; what they "
                "cost instead is exactly what RescueMesh cannot afford: a stale leader after a 20-second silence, and two leaders after a "
                "false suspicion. Run it with <font face='Courier'>cargo run --release --example election_baselines</font>.", "body")]

    # ------------------------------------------------------------------ 6 results
    story += [PageBreak(), P("6. Measured results", "h1"),
              P("<b>Method.</b> Three cloud peers in Linux network namespaces with four cores each, one client machine with six cores, links "
                "with a constant 0.2 ms delay, every node syncing its log to disk. Each run has a 2 s warm-up; each configuration is 30 runs "
                "of about 10,000 requests (or 20-60 s for the failure experiments); every run is one sample. Users are closed-loop: each waits "
                "for its answer before sending the next request. Every reported number was recomputed independently from the raw request "
                "log by <font face='Courier'>tools/verify_run.py</font>. "
                f"Sources: {', '.join(f'{k} from {v}' for k, v in sorted(src.items()))}.")]
    story += [P("6.1 A healthy cluster under increasing load", "h2")]
    story += fig(F.get("scale"), 16.5, "Figure 3. Throughput and p99 latency against the number of concurrent users, for the three ways of choosing the worker.")
    story += [P(f"Metric bidding and random choice perform the same on a healthy cluster: {f0(K['scale_metric_16_thr'])} against "
                f"{f0(K['scale_random_16_thr'])} requests per second at 16 users, {f0(K['scale_metric_32_thr'])} against {f0(K['scale_random_32_thr'])} at 32, "
                f"{f0(K['scale_metric_128_thr'])} against {f0(K['scale_random_128_thr'])} at 128. Always choosing the highest ID saturates one peer "
                f"from 16 users on ({f0(K['scale_static_16_thr'])} requests per second). Throughput peaks around 32 users; beyond that the coordinator's "
                f"event loop, which orders every command, is the limit, and latency grows with the queue (p99 {f0(K['scale_metric_128_p99'])} ms "
                f"at 128 users). Bidding costs {K['scale_bid_per_req_16']:.1f} bid messages per request. "
                "An earlier campaign on older code had shown bidding ahead of random on a healthy cluster; on the final code it is not.")]
    story += [P("6.2 One slow peer", "h2")]
    story += fig(F.get("imbalance"), 16.5, "Figure 4. One peer takes 60 ms longer per plan; 16 users.")
    story += [P(f"This is what bidding is for. Metric bidding moves work away from the slow peer ({K['imb_metric_share'] * 100:.0f}% of the work) and serves "
                f"{f0(K['imb_metric_thr'])} &plusmn; {f0(K['imb_metric_thr_ci'])} requests per second with p95 {f0(K['imb_metric_p95'])} ms. Random choice gives the "
                f"slow peer a third of the work and serves {f0(K['imb_random_thr'])}; static choice gives it everything and serves {f0(K['imb_static_thr'])}.")]
    if "cpu_metric_thr" in K:
        story += [P(f"With real CPU load in place of the added delay (four busy threads on the peer's four cores, experiment cpuload) the effect "
                    f"is smaller but the same: the loaded peer gets {K['cpu_metric_share'] * 100:.0f}% of the work under bidding and "
                    f"{K['cpu_random_share'] * 100:.0f}% under random choice; {f0(K['cpu_metric_thr'])} &plusmn; {f0(K['cpu_metric_thr_ci'])} against "
                    f"{f0(K['cpu_random_thr'])} &plusmn; {f0(K['cpu_random_thr_ci'])} requests per second, p99 {f0(K['cpu_metric_p99'])} against "
                    f"{f0(K['cpu_random_p99'])} ms; static choice {f0(K['cpu_static_thr'])}. A peer that is short of CPU still finishes plans, only more slowly.")]
    story += fig(F.get("weights"), 16.5, "Figure 5. The old and new default cost weights with one slow peer, 30 runs each.")
    wh = ""
    if "wh_new_thr" in K:
        wh = (f" On a healthy cluster the two are indistinguishable ({f0(K['wh_new_thr'])} &plusmn; {f0(K['wh_new_thr_ci'])} against "
              f"{f0(K['wh_old_thr'])} &plusmn; {f0(K['wh_old_thr_ci'])} requests per second, 10 runs each).")
    story += [P(f"Weighting recent service time most is better where it matters: {f0(K['w_new_thr'])} against {f0(K['w_old_thr'])} requests per "
                f"second and p99 {f0(K['w_new_p99'])} against {f0(K['w_old_p99'])} ms.{wh} It is the default since D63.")]
    story += [P("6.3 The coordinator stops responding", "h2")]
    story += fig(F.get("failure"), 16.5, "Figure 6. The coordinator is silenced for a random 2-20 s during load.")
    first = ""
    if K.get("fail_8_first"):
        first = (f" The first answer for a request that had to move to another worker came {f0(K['fail_8_first'])}, {f0(K['fail_32_first'])} and "
                 f"{f0(K['fail_64_first'])} ms after the fault at 8, 32 and 64 users: a new coordinator must be elected first (about 200 ms), "
                 "then it suspects the silent peer after 400 ms and the work is bid for again.")
    story += [P(f"Service continues: the longest time without any answer was {f0(K['fail_8_gap'])}, {f0(K['fail_32_gap'])} and {f0(K['fail_64_gap'])} ms on "
                f"average at 8, 32 and 64 users (worst runs {f0(K['fail_8_gapmax'])}, {f0(K['fail_32_gapmax'])}, {f0(K['fail_64_gapmax'])} ms). That is the "
                f"election timeout: requests the silent peer was not holding are answered by the others as soon as there is a new coordinator.{first} "
                f"The returning peer replays {f0(K['fail_8_rec_entries'])} to {f0(K['fail_64_rec_entries'])} entries on average and is caught up after "
                f"{f1(min(K['fail_8_rec'], K['fail_32_rec'], K['fail_64_rec']) / 1000)} to {f1(max(K['fail_8_rec'], K['fail_32_rec'], K['fail_64_rec']) / 1000)} s; "
                "the time rises with the entries missed (about 42 ms per 1,000, correlation 0.45) but varies from run to run. "
                "No request failed and every run ended with identical replicas."
                + (f" Each fault caused exactly one election, with {f1(K['fail_32_votes'])} vote messages on average at 32 users; the peers that "
                   f"stayed up were without a coordinator for {f0(K['fail_32_cgap'])} ms after giving up on the old one. The rest of the outage "
                   "is detection, the election timeout." if "fail_32_cgap" in K else ""))]
    story += [P("6.4 The peers inject the failures themselves", "h2"),
              P(f"Every 30 s the peers agree on a victim, silent for a random time up to 20 s, during 60 s runs. Longest gap without an answer: "
                f"{f0(K['per_16_gap'])} ms on average at 16 users (worst {f0(K['per_16_gapmax'])}) and {f0(K['per_64_gap'])} ms at 64 users "
                f"(worst {f0(K['per_64_gapmax'])}); throughput {f0(K['per_16_thr'])} and {f0(K['per_64_thr'])} requests per second.")]
    story += [P("6.5 Pre-vote and check-quorum", "h2")]
    story += fig(F.get("prevote"), 14.5, "Figure 7. A follower is silent for 8 s and returns; 16 users.")
    story += [P(f"Without pre-vote, the returning follower comes back with a higher term and forces the cluster into new elections: "
                f"{f1(K['prevote_no-pre-vote_elections'])} per run, with gaps up to {f0(K['prevote_no-pre-vote_gapmax'])} ms. With pre-vote: "
                f"{f1(K['prevote_default_elections'])} elections, longest gap {f0(K['prevote_default_gap'])} ms on average.")]
    story += [P("6.6 The cost of durability", "h2")]
    story += fig(F.get("durability"), 10.5, "Figure 8. Syncing the log to disk against not syncing it.")
    story += [P(f"Syncing every batch of log entries costs about a third of the throughput at low load ({f0(K['dur_fsync_1'])} against "
                f"{f0(K['dur_no-fsync_1'])} requests per second with one user) and nothing at high load, where one sync covers many requests "
                f"({f0(K['dur_fsync_128'])} against {f0(K['dur_no-fsync_128'])} at 128 users). Not syncing is unsafe: a crash can lose acknowledged entries.")]

    # 6.7 studies
    story += [P("6.7 Parameter studies (8 runs per setting)", "h2"), P("<b>Election timeout.</b>", "body")]
    story += fig(F.get("election"), 16.5, "Figure 9. The coordinator fails; five ranges of election timeout.")
    el = K["election"]
    rows = [["Timeout range", "Longest gap (ms)", "Elections per run (mean / max)", "Runs"]]
    for n in sorted(el, key=lambda x: int(x.split("-")[0])):
        g, e, emax, cnt = el[n]
        rows.append([n + " ms", f0(g), f"{e:.2f} / {emax:.0f}", str(cnt)])
    story += [table(rows, [4 * cm, 3.5 * cm, 5 * cm, 2 * cm]), Spacer(1, 4),
              P(K.get("election_text", "A shorter timeout shortens the outage roughly in proportion; the shortest range also starts extra "
                                       "elections. 150-300 ms is kept (section 7 of the design log, D65)."))]
    bu = K["bucket"]
    rows = [["Bucket width", "Slow peer: throughput", "Slow peer: p99 (ms)", "Slow peer's share", "Healthy: throughput"]]
    for n in sorted(bu, key=float):
        t, p99, sh, h = bu[n]
        rows.append([n, f0(t), f0(p99), f"{sh * 100:.0f}%", f0(h)])
    story += [P("<b>Bucket width of the tie rule.</b>", "body"), table(rows, [3 * cm, 3.6 * cm, 3.4 * cm, 3.2 * cm, 3.4 * cm]), Spacer(1, 4),
              P("Widths from 0.01 to 0.2 behave the same; a single bucket for the whole range (1.0) leaves the choice to the nonce, which "
                "gives the slow peer a third of the work. 0.05 is kept.")]
    story += fig(F.get("transfer"), 8, "Figure 10. A planned hand-over of the coordinator role against a failure.")
    story += [P(f"<b>Leadership transfer.</b> Handing the coordinator role over on purpose interrupts service for {f0(K['tr_gap'])} ms at most "
                f"(mean of the longest gaps), against {f0(K['tr_fail_gap'])} ms when the coordinator fails.")]
    story += fig(F.get("lossy"), 16.5, "Figure 11. Every peer drops a share of its peer messages and sends the same share twice.")
    lo = K["lossy"]
    story += [P(f"<b>Lost and duplicated messages.</b> At 1% the p99 latency rises from {f0(lo[0][1])} to {f0(lo[1][1])} ms (a lost bid waits for "
                f"its window, a lost forwarded command for its 150 ms retry); at 10% throughput falls to {f0(lo[10][0])} requests per second. "
                f"No request failed and no election was triggered at any rate: loss costs time, not correctness.")]
    if "cold_n" in K:
        story += [P(f"<b>Cold starts.</b> All three peers started at the same moment, {K['cold_n']} times: a coordinator after {f0(K['cold_ms'])} ms on "
                    f"average (at most {f0(K['cold_max'])} ms); in {K['cold_multi']} starts more than one peer stood as candidate, yet every "
                    f"coordinator was elected in term 1 ({K['cold_term1']} of {K['cold_n']}): pre-vote resolves the contest before terms are spent.")]
    story += fig(F.get("growth"), 16.5, "Figure 12. Ten minutes at 32 users, sampled every second.")
    if "g_req" in K:
        story += [P(f"<b>Long run.</b> {f0(K['g_req'])} requests in 10 minutes ({f0(K['g_thr'])} per second; the three peers used {K['g_cpu']:.1f} cores "
                    f"together). Memory settles at about {f0(K['g_rss_late'])} MB per peer after two minutes and stays there; the log is compacted "
                    f"to about {K['g_log']:.0f} MB; at most {f0(K['g_records'])} request records are kept for duplicate detection (60 s of completed "
                    "requests). Nothing grows without bound.")]

    # ------------------------------------------------------------------ 7 verification
    story += [Spacer(1, 10), P("7. How it is checked", "h1"), table([
        ["Check", "What it covers"],
        ["80 unit tests", "Raft under a simulated network with virtual time, loss, delay, reordering, silence, restarts, power loss and snapshots "
                          "(15 seeds of random churn); the state machine with two property tests over 20 x 1,500 random commands; selection, "
                          "planner, transport, client, statistics; Bully and the ring; one node applying a conflicting completion that is in the log twice"],
        ["13 end-to-end tests", "Three real nodes over TCP: agreement, idempotent retry, coordinator failure under load, reassignment with one "
                                "accepted completion, agreed and periodic faults, snapshot restore, a slow peer avoided, overdue work, loss of a "
                                "majority, leadership transfer, 10% lost and duplicated messages"],
        ["Mutation check", "tools/mutation_check.py removes each of 30 fixes in turn; its test must fail. All 30 are caught"],
        ["Raw-data recomputation", "tools/verify_run.py recomputes every reported number from each run's request log, in Python, independently of rm-load"],
        ["Seven examples", "Runnable programs that show one part each (cargo run --release --example NAME)"],
    ], [4 * cm, W - 4 * cm])]
    story += [P("All 101 tests pass in release and debug builds, last checked on Oct 20 on Linux by tools/close_phase1.sh, which also runs every "
                "example, the raw-data recomputation and the mutation check (D69).")]

    # ------------------------------------------------------------------ 8 status
    story += [PageBreak(), P("8. What is done and what is not", "h1"), P("8.1 Against the project text", "h2"), table([
        ["Phase 1 requirement", "State"],
        ["Three-node cloud and the incident service", "<b>Done</b>"],
        ["Distributed election for workload assignment, with justified metrics", "<b>Done</b>; weights chosen from 30-run measurements"],
        ["Concurrent processing; parallelization models documented", "Done in code; to be written in the report"],
        ["Failures of up to 20 s with transparent continuation", "<b>Done</b>; agreed by the peers, periodic or on demand"],
        ["Rejoin and state recovery", "<b>Done</b>"],
        ["Stress with statistically meaningful data", "<b>Done</b> on emulated machines; not on physical machines"],
        ["Latency, throughput, election overhead, load distribution, failure and recovery behaviour", "<b>Measured</b>"],
        ["CPU, memory, network, queue behaviour", "<b>Measured</b> per run since D60; to be written up in the report"],
        ["Demo scenarios: normal, imbalance, failure, recovery, scale", "Scripted (scripts/demo.sh); <b>not yet rehearsed on six machines</b>"],
        ["Design log with alternatives and reversals", "<b>Done</b> (D1-D69)"],
        ["Version control with a clear history", "<b>Done</b>; public repository without course material or personal data"],
        ["Phase 1 report and contribution sections", "<b>Not started</b>"],
    ], [8.5 * cm, W - 8.5 * cm])]
    story += [P("8.2 What is left before November 4", "h2")]
    story += B([
        "<b>Run on six physical machines</b> (section 9): the four demo scenarios, then at least the imbalance, cpuload, failure and scale experiments.",
        "<b>Write the report</b>: architecture, protocols and messages, election rationale, load-balancing evidence, fault model and "
        "recovery, consistency model, test plan, methodology, the decisions that changed, and each member's contribution.",
        "<b>Rehearse the demo</b>; every member should be able to explain the whole architecture.",
        "Phase 2 (discovery, peer-to-peer, offline reconciliation, due December 5) has not been started.",
    ])
    story += [P("8.3 Limits to state in the report", "h2")]
    story += B([
        "Three fixed peers; progress needs two. The coordinator orders every command and is the throughput ceiling (about one core).",
        "The control channel (rm-ctl) and peer messages are not authenticated; use an isolated lab network.",
        "The delay term in a bid is between peers, not to the client.",
        "Running without log sync (--no-fsync) can lose acknowledged entries if a machine crashes.",
        "Retention of completed requests (60 s) and incident lifetimes still compare clocks of different machines; a skew of seconds is harmless.",
        "Latency is measured with closed-loop users, so a stall delays the next request rather than piling requests up.",
        "Every number so far comes from one host emulating six machines: one shared disk and memory, no per-machine CPU counters.",
    ])

    # ------------------------------------------------------------------ 9 physical testing
    story += [PageBreak(), P("9. Testing on six physical machines", "h1"),
              P("This is the procedure for the demo and for repeating the key experiments on real hardware. Machines 1-3 are the cloud, "
                "4-6 the clients. The commands assume Linux with bash on all six; the last part covers Windows lab machines."),
              P("9.1 Before you start", "h2")]
    story += B([
        "<b>Network.</b> All six on one switched LAN. Give the cloud machines fixed addresses (below: 10.0.0.1-3). Open TCP port 7001 on the "
        "cloud machines for the other five (Ubuntu: <font face='Courier'>sudo ufw allow 7001/tcp</font>).",
        "<b>Clocks.</b> Run chrony or NTP on all six. Timeouts do not depend on clocks agreeing, but retention and lifetimes assume they agree "
        "to within seconds, and comparing logs across machines needs them.",
        "<b>Software.</b> Rust 1.75 or newer on every machine that builds (<font face='Courier'>curl https://sh.rustup.rs -sSf | sh</font>), "
        "git, rsync, Python 3 with matplotlib on the machine that analyses results.",
        "<b>Control machine.</b> Use client machine 4. It needs password-less SSH to the three cloud machines (<font face='Courier'>ssh-keygen; "
        "ssh-copy-id you@10.0.0.1</font>, and the same for .2 and .3).",
        "<b>Isolation.</b> Anyone who can reach port 7001 can silence a node or change the configuration. Keep the lab network closed.",
    ])
    story += [P("9.2 Deploy and start the cloud (on machine 4)", "h2"), code("""
git clone https://github.com/mmohamedkhaled/rescuemesh-rs && cd rescuemesh-rs
cargo build --release
# SSH targets of node 1, 2, 3 (in that order), and where the nodes listen
export CLOUD_HOSTS=you@10.0.0.1,you@10.0.0.2,you@10.0.0.3
export NODES=10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001
# lets the demo and the experiments start and restart the nodes
export CLUSTER=scripts/ssh-cluster.sh MANAGED=1

scripts/ssh-cluster.sh deploy     # copy the sources to each cloud machine, build there
scripts/ssh-cluster.sh clocks     # offsets should be a few ms
scripts/ssh-cluster.sh start      # rm-node on all three, with --system-cpu
target/release/rm-ctl --nodes $NODES status    # three "ready", one "leader"
target/release/rm-ctl --nodes $NODES check     # CONSISTENT
"""), P("<font face='Courier'>scripts/ssh-cluster.sh</font> starts, stops and restarts the nodes over SSH, with the same commands as the local "
        "and emulated cluster scripts, so <font face='Courier'>scripts/demo.sh</font> and <font face='Courier'>scripts/experiments.sh</font> run unchanged. "
        "<font face='Courier'>deploy-bin</font> copies ready-made binaries instead, if the cloud machines have no Rust and run the same Linux. "
        "It was tested against three stand-in machines on one host, not yet on real ones."),
              P("9.3 Choose the planner effort for this hardware", "h2"),
              P("The effort setting is how much CPU each plan costs. It was chosen on a laptop; on the lab machines pick the value at which the "
                "peers are busy, but not saturated, at the intended load. Try a few and read the <font face='Courier'>cpu_cores</font> and "
                "<font face='Courier'>throughput</font> columns:"), code("""
for e in 300 1000 3000; do
  target/release/rm-load --nodes $NODES run --effort $e --users 32 --duration 20 \\
      --label effort$e --out results/real/effort/e$e
done
cut -d, -f1,3,7,11 results/real/effort/runs.csv    # label, effort, throughput, p99
target/release/rm-ctl --nodes $NODES config --effort 1000    # keep the chosen value
"""), P("9.4 The demonstration", "h2"), code("""
scripts/demo.sh    # restarts the cluster; normal, imbalance, failure, recovery, agreed fault
scripts/ssh-cluster.sh collect results/demo-events    # the nodes' event logs
grep -h -E '"ev":"(silent_start|silent_end|recovered|eligible|became_leader)"' \\
    results/demo-events/node*/events.jsonl
"""), P("Individual steps, while load is running from any client machine:"), code("""
alias ctl="target/release/rm-ctl --nodes $NODES"
target/release/rm-load --nodes $NODES run --users 32 --duration 120 --label live &
ctl slow --node 3 --delay-ms 60 --ms 20000     # imbalance: node 3 slower per plan
ctl burn --node 3 --threads 4 --ms 20000       # imbalance: real CPU load on node 3
ctl silence --node 2 --ms 8000                 # failure: node 2 silent for 8 s
ctl watch                                      # recovery: syncing -> ready, eligible
ctl fault --ms 5000                            # the peers agree on a victim
ctl config --fault-period 30000                # ... every 30 s (0 turns it off)
ctl transfer --to 1                            # planned change of coordinator
ctl chaos --drop 5 --dup 5 --ms 20000          # lossy peer links for 20 s
"""), P("<font face='Courier'>burn</font> needs the peer to have cores of its own: separate machines, or the emulated machines, where each node is pinned to four cores. "
      "<font face='Courier'>scripts/experiments.sh full cpuload</font> measures it for all three policies (D69)."),
              P("9.5 Load from three client machines", "h2"),
              P("Build on machines 5 and 6 as well (<font face='Courier'>cargo build --release</font>), then start the same command on all "
                "three client machines at the same time, with different seeds and labels, and add their throughputs:"), code("""
# machine 4; on machine 5 use --seed 2 and clientB, on machine 6 --seed 3 and clientC
target/release/rm-load --nodes $NODES run --users 64 --duration 60 --warmup 5 --seed 1 \\
    --label clientA --out results/real/three/clientA_r1
"""), P("On the emulated machines one client machine and three gave the same result (D45), so the experiments below drive one."),
              P("9.6 The experiments", "h2"), code("""
scripts/experiments.sh quick                   # a few minutes: checks the whole pipeline
RUNS=30 scripts/experiments.sh full imbalance   # then each experiment in turn: imbalance,
RUNS=30 scripts/experiments.sh full failure     #   failure, periodic, prevote, scale,
RUNS=30 scripts/experiments.sh full scale       #   durability (results/full/<name>)
python3 tools/verify_run.py --all results/full  # every number recomputed from raw data
python3 tools/summ.py results/full              # one line per configuration
python3 scripts/plot.py results/full            # figures in results/full/figures
"""), P("Record the environment with the results: CPU model and cores, memory, disk type, kernel, and the clock offsets "
        "(<font face='Courier'>scripts/ssh-cluster.sh clocks &gt; results/full/clocks.txt</font>). Compare throughput only between runs "
        "with similar <font face='Courier'>fsync_ms</font>: log sync time bounds it. On the emulated machines the full set took about 14 hours."),
              P("9.7 If the lab machines run Windows", "h2"),
              P("Everything builds and its tests pass on Windows, but the scripts are bash, and a node inside WSL is not reachable from other "
                "machines by default. Run the native programs instead, one node per cloud machine, in PowerShell:"), code("""
cargo build --release
# allow the port once, in an administrator PowerShell
New-NetFirewallRule -DisplayName rescuemesh -Direction Inbound -Protocol TCP `
    -LocalPort 7001 -Action Allow
# cloud machine 1 (on machines 2 and 3: --id 2 / --id 3, the same --cluster string)
$C = "1=10.0.0.1:7001,2=10.0.0.2:7001,3=10.0.0.3:7001"
target\\release\\rm-node.exe --id 1 --cluster $C --data data\\node1 --system-cpu
# any client machine
$N = "10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001"
target\\release\\rm-ctl.exe --nodes $N status
target\\release\\rm-load.exe --nodes $N run --users 32 --duration 60 --label run1
"""), P("The demo steps of 9.4 then work with rm-ctl.exe; the experiment scripts and the analysis need a Linux shell (WSL is fine on the "
        "client side, since it only connects out)."),
              P("9.8 When something goes wrong", "h2")]
    story += B([
        "<b>\"Address already in use\"</b>: a node from an earlier run is still alive. <font face='Courier'>scripts/ssh-cluster.sh stop</font>.",
        "<b>A node stays \"syncing\"</b>: it cannot reach the coordinator. Check the firewall and <font face='Courier'>data/nodeN/stderr.log</font> on that machine.",
        "<b>Elections keep happening</b>: look for slow disk syncs (<font face='Courier'>slow_fsync</font> in the event log) and packet loss between "
        "the machines before suspecting the protocol.",
        "<b>The numbers look wrong</b>: <font face='Courier'>tools/verify_run.py</font> recomputes them from the raw data; "
        "<font face='Courier'>tools/inspect_runs.py</font> shows the longest gaps of a run and the requests that were open across them.",
    ])

    # ------------------------------------------------------------------ appendix
    story += [PageBreak(), P("Appendix: where to read more", "h1"), table([
        ["Document", "What it holds"],
        ["README.md", "How to build, run, test; message formats; timers; command reference"],
        ["docs/design-log.md", "Every decision (D1-D69): what, what else was considered, why, and the number behind it"],
        ["docs/phase1-remaining-work.md", "The remaining Phase 1 work, divided among five students, with a timeline"],
        ["docs/physical-testing.md", "Section 9 of this document as a Markdown file in the repository"],
        ["docs/phase1-status.md", "The project text and the team's survey, item by item"],
        ["docs/verification.md", "Which test or measurement supports each claim, and what has none"],
        ["docs/known-issues.md", "Open items and accepted limits"],
        ["examples/", "Seven programs: quickstart, failover, worker_election, conflicting_claims, planner, raft_in_memory, election_baselines"],
    ], [4.5 * cm, W - 4.5 * cm])]

    doc = Doc(OUT_PDF, pagesize=A4, leftMargin=2 * cm, rightMargin=2 * cm, topMargin=1.8 * cm, bottomMargin=2 * cm,
              title="RescueMesh - Phase 1 overview", author="RescueMesh team", subject="CSCE 4411 term project")
    doc.multiBuild(story, onFirstPage=lambda c, d: None, onLaterPages=page_decor)
    return OUT_PDF, K


if __name__ == "__main__":
    path, K = build()
    print("wrote", path)
