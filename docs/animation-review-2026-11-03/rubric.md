# Flow Studio review rubric

Defined before revisions on 3 November 2026. Each category must score at least
9.5/10; a high average cannot compensate for an unreadable or misleading scene.
These are structured reviewer judgments, not a claim of audience testing.

| Category | Weight | A 9.5 requires | Evidence |
|---|---:|---|---|
| Engagement and story | 20% | A purposeful question, visible cause and consequence, a satisfying resolution in every chapter; connection between chapters is clear | Full playback and nine scene reviews |
| Explanatory clarity | 25% | One dominant idea per beat; inputs, intermediate values and result are distinct; captions agree with the displayed state; protocol limits remain accurate | Normal, failure and edited-input frames |
| Choreography and continuity | 20% | Directed reveals, readable dwell time, smooth focus moves, explicit handoffs; seeking/backtracking reproduce the same frame | Deterministic recording and scrub comparisons |
| Visual hierarchy and readability | 15% | Strong focal point, readable labels, no collisions or clipped content on desktop and phone; detail is available without guessing | 1440/1280/768/390px captures and geometry checks |
| Teaching and authoring control | 10% | Replay, inspect, pause, input edits and saved stories remain discoverable; edits visibly change the explanation; controls do not obscure the lesson | Interaction and JSON round-trip checks |
| Accessibility and runtime quality | 10% | Keyboard access, reduced motion, readable contrast, useful text alternative, no animation leaks/errors and measured responsive playback | Keyboard/reduced-motion QA and frame timing |

Score anchors: 5 = functional but hard to follow; 7 = useful with visible teaching
or presentation gaps; 8.5 = polished with specific remaining weaknesses; 9.5 = all
listed acceptance criteria observed, with only minor cosmetic limitations; 10 =
no remaining issue observed and independently validated with intended audiences.
Unknown evidence prevents a 9.5, especially for accessibility and runtime quality.

## Baseline, revision 4a27504

Review of all nine retained scene screenshots, the 390px capture, the recorded
montage and implementation. Recording timing is unreliable: 17.5s encoded despite
35.1s requested; this is an artifact defect, not evidence of runtime slowness.

| Category | Score | Main deficit |
|---|---:|---|
| Engagement | 7.2 | Diagrams mostly pre-exist; small packets carry much of the action |
| Clarity | 7.8 | Intermediate counters can conflict with final-result captions |
| Choreography | 6.8 | Equal-length beats; little causal expansion; montage timing defect |
| Readability | 7.1 | Desktop ~8.0, phone ~4.8: scaled SVG labels become too small |
| Authoring | 8.2 | Good controls, but worked chapters lack explicit story continuity |
| Accessibility/runtime | 7.4 provisional | Existing functional checks; no reliable playback timing measurement |

Priorities: synchronized explanations; directed beat close-ups and progressive
emphasis; a presentation surface; readable mobile detail; reliable deterministic
recording; explicit example identity and editable narrative continuity.

Subsequent rounds must name the observed defect, code change, evidence and revised
score. Do not award points merely because a test passes or a feature exists.

The completed [iteration record and final scores](iterations.md) retain the
observed defects, revisions and evidence for the final internal 9.5 threshold.
