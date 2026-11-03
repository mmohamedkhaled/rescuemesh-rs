# Animation review: baseline to acceptance

The [rubric](rubric.md) was defined before revisions. The acceptance threshold is
9.5 in every category, rather than an average that hides a weak category. Scores
are internal review judgments; intended-audience testing has not been conducted.

## Iteration record

| Round | Observed problem | Revision and evidence | Decision |
|---|---|---|---|
| Baseline, 4a27504 | Tiny mobile SVG text; counters conflict with final captions; mostly fixed compositions; distorted recording timing | All nine original screenshots and prior montage reviewed. Baseline 6.8–8.2 across categories | Below threshold |
| 1 | Responsive outer UI still compressed diagrams; too much interface during playback | Nine custom responsive mechanism close-ups, cinema mode, live running/target values, 30-second scenes and variable beat lengths | Readability improved; review still found semantic/control issues |
| 2 | Deadline successes, edited quorum, fragment arrivals, hidden camera controls and hidden-diagram exports could disagree | Shared deterministic clock, exact read-chunk boundaries, input-respecting quorum, visible-view SVG export, appropriate controls and shared request ID | Functional checks passed; scene composition still needed stronger progression |
| 3 | A chapter mostly kept one picture while its numbers changed | Authored alternate compositions: map→requirements→sum→handoff; protocol→disk gate→quorum→apply; normalized signal→weighted sum→candidate keys; owner race→lease→release→restart boundary; WAL→frontiers→recovery sequence | Visual review found painted overflow, arrow direction and ungated success |
| 4 | Zoomed paint escaped its viewport; arrowheads ignored direction; minority reached an Apply illustration; recovery ending and handoffs were unclear | Clipped illustration viewport and corrected shots; geometric arrowheads; explicit minority waiting state; separate recovery resolution; restored handoff text; readable raw→normalized→weighted calculation | No material visual blocker in second review. Two remaining clarity/evidence issues identified |
| 5 | Component navigation could imply the wrong protocol execution order; runtime samples did not cross composition changes | Explicit inspection-order navigation and Execution map shortcut; “Explore next…” handoffs; measured RAF samples crossing beat boundaries; model-clock entrance transforms and camera moves; final source-matched movie | All rubric acceptance criteria observed in the reviewed scope |

## Final internal scores

| Category | Score / 10 | Evidence for acceptance |
|---|---:|---|
| Engagement and story | 9.5 | Nine distinct questions, expanding mechanism shots, causal state changes, visible resolutions and shared request identity. Method-specific execution map remains available |
| Explanatory clarity | 9.5 | Running/target arithmetic agrees between views; fragments drive reassembly; minority cannot apply; attempt/version/lease checks remain conditional; forced-snapshot proof and illustrated recovery are distinct |
| Choreography and continuity | 9.5 | Per-beat compositions, authored focus, eased model-clock entrances, variable pacing and clear component navigation. Complete 135-second deterministic review movie verified |
| Visual hierarchy and readability | 9.5 | Cinema prioritizes mechanism and live calculation; phone uses readable compositions; 180 layout bounds and painted-viewport clipping checks pass |
| Teaching and authoring control | 9.5 | Timing, beat pacing, inputs and narration edit/replay correctly; saved stories restore them; visible-view SVG export and cinema chapter picker pass |
| Accessibility and runtime quality | 9.5 | Meaningful current-state text alternatives, keyboard/reduced-motion checks, zero browser errors or engine mutations. All nine measured transition-crossing samples have median 16.7ms and p95 ≤16.8ms, with no observed long tasks |

Weighted result: **9.5/10**. This is a review acceptance score, not a statistical
claim that every viewer or device will rate the experience 9.5. No intended-user
study or broad hardware/browser certification is represented by that number.

## Retained evidence

- [Cinema view](cinema.png), [phone view](cinema-390.png),
  [worked bid normalization](bidding-beat2.png), [TCP reassembly](transport-beat4.png).
- [189-scene check](studio-browser-check.json): 1,323 sampled frames, 189 backwards
  seek comparisons, six viewport sizes, editable calculations, narration/timing,
  JSON round trip, keyboard, reduced motion and SVG export.
- [Director review](review-check.json): 54 deterministic close-ups, 180 layout
  checks, synchronized calculations, fragment causality, edited quorum/deadline,
  authoring and actual RAF measurements crossing a composition boundary in every
  chapter. Each timing sample is 1.8s with its first 250ms excluded; this is a
  sampled observation, not a whole-session performance guarantee.
- [Existing execution-map review](legacy-browser-check.json): 21 walkthroughs,
  152 steps and 108 calculation stages still pass.
- [Recording metadata](recording.json): exactly 1,620 decoded frames at 12fps,
  135.000s, nine full 30-second chapters at 2×. Each frame has an explicit timeline
  timestamp, so screenshot/encoding speed cannot distort the film. This movie is
  a deterministic review capture; real RAF pacing is measured separately.
- [Evidence hashes](evidence.json): exact browser-loaded JS/CSS hashes match the
  retained source. The full movie remains in ignored local test artifacts at
  `dashboard/test-artifacts/director-reviewed/flow-studio-playback.webm`.

Later screenshots and the final movie supersede preliminary captures containing
the defects above. Raw physical measurements remain separate from this worked
animation model.
