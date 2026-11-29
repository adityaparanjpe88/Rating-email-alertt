# HANDOVER — Rating Monitoring Alert

This is the full story: what the alert does today, what was explored as possible redesigns, what
was learned, and what's still open. Written 2026-11-26, covering only the rating-monitoring alert
(not the other scripts that happen to sit in the same `Alerts` folder).

## 1. What this is, in plain words

Every Monday, a script compares each Amazon/Flipkart product's rating and review-count this week
against last week, and emails BI/CX a table of "these products need a look." Three independent
things can get a product flagged:

1. **Rating is below 4.0** right now.
2. **Rating dropped** by 0.2 or more vs. last week (e.g. 4.5 → 4.3).
3. **Bad-review count (1–3 star) rose** — the rule for "rose enough to count" is the part that's
   been explored (see below).

Flagged rows are grouped into 3 priority tiers for the email (worst first): low rating, then any
rating change, then count-only changes. On top of that, a product gets an extra **"HIGH SEVERITY"**
tag if its weekly rise has crossed its "severity bar" (see §3) for **3 weeks in a row** — a sustained
problem, not just one bad week.

## 2. Why this got looked at again (2026-11-24 onward)

The existing rule for "rose enough" is a **flat ≥3% rise** in bad-review count, the same cutoff for
every product regardless of size. The concern raised: a flat percentage treats a small product's
tiny absolute move (say 14→24 reviews, +71%) as instantly alarming, while a large product's genuinely
big real jump can look small as a percentage of its huge existing base. This kicked off a look at two
alternative ways to size "rose enough" relative to the product itself, instead of a flat %.

## 3. The three versions (Option 1 = live, Option 2 and 3 = exploratory only)

All three share rules 1 and 2 (rating < 4.0; rating dropped ≥0.2) unchanged. They differ only in
rule 3 — "did the bad-review count rise enough" — and, correspondingly, in how count-only rows get
sorted within the email.

### Option 1 — today's live rule (flat %)
- **Selection:** bad-review count rose **≥ 3%** vs. last week. Same cutoff for every product.
- **Sort (count-only rows):** biggest raw % rise first.
- File: `../Python/raitng_alerts_email.py` (live, unchanged).

### Option 2 — calibrated "severity bar" rule (explored, not live)
- **Selection:** bad-review count's *rise* (a plain count, not a %) must cross a **severity bar**
  that's specific to that product's **platform + size bracket**. The bar is the same one already
  used (in Option 1 too) to decide the "HIGH SEVERITY" tag — see the table below. So instead of
  "any product, +3%", it's "a jump this big is unusual *for a product this size on this platform*."
- **Sort (count-only rows):** by **(rise ÷ its bar)** — e.g. a small product that rose 2× its bar
  outranks a huge product that only just cleared its own (much bigger) bar, because the ratio
  puts every product on the same "how unusual for its size" scale instead of comparing raw numbers.
- A lighter version of just the **sort** change (keeping Option 1's flat-% selection) was also
  tried, to see the ranking effect alone without changing who gets flagged at all.
- Not live — exists only as scratch scripts and a mail-preview artifact.

**The severity bar itself** (3-tier, by platform + last week's bad-review count — this is what's
actually live today, used only for the HIGH SEVERITY tag, not for selection):

| Platform | Size bracket (last week's bad-review count) | Min. rise to count as "severe" |
|---|---|---|
| Amazon | 0–270 (small) | +6 |
| Amazon | 270–590 (medium) | +9 |
| Amazon | 590+ (large) | +30 |
| Flipkart | 0–2,100 (small) | +12 |
| Flipkart | 2,100–4,800 (medium) | +20 |
| Flipkart | 4,800+ (large) | +290 |

A separate 4-bracket (quartile) version of this same bar was also tried (Amazon +8/+8/+9/+34,
Flipkart +11/+22/+42/+351) — not live; the 3-bracket version above is what's actually in production.

### Option 3 — per-product personal ratio (newest idea, explored 2026-11-24 to 26)
Instead of comparing a product to *other* products its size, this gives each product its **own**
personal bar, learned from its own sales and rating history:

1. Pull the product's own history: bad-review count per week + units sold that week.
2. Keep only **true week-to-week pairs** — exactly 7 days apart (throw out gappy jumps).
3. For each valid pair: **ratio = (bad-review rise) ÷ (units sold that week)**.
4. "Enough" floor = 50% of that product's own median weekly sales — weeks selling below that are
   dropped, so a freak low-sales week can't fake a scary ratio.
5. From the remaining ratios: "normal" = median, "threshold" = 75th percentile (busiest 1-in-4 week).
6. This week's ratio vs. its own threshold → over it means flag.

**Real result, run against actual BigQuery data (2026-11-09 vs 02-11-2026), all 12 testable flagged
products** (Pilgrim Kit excluded — see §4): today's flat rule flags all 12; this rule would flag
only **6 of 12** — roughly half, because a rise that crosses a flat % isn't always unusual for that
specific product's own volume and history. Full comparison table:
`exploratory/per_product_ratio_artifact.html` (also published as an artifact — ask whoever has the
link, or rebuild from `exploratory/per_product_calc.py` + `per_product_calc2.py`).

**Not production-ready — three known problems**, with the fix for each:

- **Leakage:** the current week's own ratio is one of the 4–5 points used to build its *own*
  threshold — like judging whether today is unusually hot using today's temperature as part of
  "normal." **Fix:** when building any week's threshold, only use weeks *strictly before* it —
  a one-line change (exclude the current week from the median/75th-percentile set), not yet made.
- **Thin history:** the rating scraper ran with irregular gaps (weeks to months) before August
  2026, so only 4–5 true back-to-back weeks survive the 7-day-pair filter per product — too few to
  call a personal baseline solid yet. **Fix:** check why the scraper has gaps (should it run every
  week?); until a product has ~8–10 real back-to-back weeks, fall back to today's flat/bar rule
  for that specific product rather than trusting its thin personal threshold.
- **Pilgrim Kit has no clean sales number:** its sales are recorded under shared component SKUs
  (Day Cream, Toner, Face Wash) that are also sold standalone and in other combos, so there's no
  "this kit only" units-sold figure to divide by. **Fix (simplest):** just keep using today's flat
  rule for kits/combos specifically — it's one product, not worth building shared-sales attribution
  for.

## 4. What's decided vs. what's still open
- **Decided:** nothing has changed in production. Option 1 (flat %) is still what sends every Monday.
- **Open:** whether to adopt Option 2 or Option 3, or stay with Option 1 — this is being presented
  to the team/manager; if Option 2 is picked, the change goes into `raitng_alerts_email.py` then.
- **Open:** Pilgrim Kit's sales attribution (excluded from Option 3 entirely, not solved).
- **Open:** whether the per-product ratio idea (Option 3) gets the leakage fix + a longer warm-up
  period before anyone looks at its numbers again.

## 5. People / access
- Email recipients (BI/CX, unchanged across all 3 options): see `RECIPIENT_EMAIL` in
  `../Python/raitng_alerts_email.py`.
- BigQuery access: same Google login used for the rest of this `Alerts` project (ask whoever
  manages BigQuery/Composer access for this team).
- No GitHub repo exists yet for this project specifically — see
  [docs/02_HOW_TO_RUN.md](docs/02_HOW_TO_RUN.md) for the current (local-only) setup.
