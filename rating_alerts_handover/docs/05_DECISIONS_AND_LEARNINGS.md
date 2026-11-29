# Decisions and learnings

## Why the flat 3% rule was questioned
A flat percentage rise doesn't mean the same thing for every product: a small product's tiny
absolute move reads as a huge %, while a large product's genuinely big jump can look small as a %
of its existing base. This is what started the Option 2 and Option 3 exploration — not a reported
bug, a design question.

## Decision: Option 2's bar re-derived from real history, not picked by feel
The platform+size severity bar (used today only for the "HIGH SEVERITY" tag) was originally set at
the 90th percentile of real historical weekly jumps, bucketed by size tercile. That made a 3-week
HIGH SEVERITY streak so rare (~1-in-1,000 shot per product) that it never once happened across the
full real history available. **Learning:** dropped to the 75th percentile instead — still means
"a jump this big only happens in the top quarter of weeks for a product this size," but makes a
3-week streak possible to actually observe, instead of a threshold nobody could ever cross three
times running.

## Decision: per-product history must be joined from two BigQuery regions in pandas
`Rating_Monitoring_Staging` (`US`) and `Master_SKU_mapping` / the sales table (`asia-south1`)
can't be joined in one query. **Learning:** reused the exact pattern the live script already uses
(`load_category_map()` — query each location separately, merge in pandas) rather than inventing a
new approach.

## Learning: Option 3's "right at the threshold" results were a red flag, not a coincidence
When the per-product ratio idea was run against all 12 testable products, several landed almost
exactly at their own threshold (ratio ≈ threshold, not comfortably above or below). Investigating
*why* surfaced the leakage problem (§HANDOVER.md 3): the current week's own number is one of only
4–5 points used to build its own threshold, so by construction some weeks will land right on the
line. This is a real methodological bug, not evidence the rule "just happens" to work — it needs
the fix described in HANDOVER.md before the numbers can be trusted.

## Learning: check the real schema before guessing column/table facts
Two concrete corrections made while building this: (1) the bad-review count column on
`Rating_Monitoring_Staging` is `current_low_star_ratings`, not an assumed `low_star_count`;
(2) `extraction_date` is a `DATETIME`, requiring explicit formatting before comparing to a string
date. Both were caught by querying `get_table_info` / checking the live query error, not by
re-guessing — worth doing that first next time rather than assuming a column name from memory.

## Rejected / set aside
- **4-bracket (quartile) severity bar** instead of the live 3-bracket (tercile) one — tried, not
  adopted; the 3-bracket version is what's actually in production today.
- **A more elaborate Pilgrim Kit sales-attribution fix** (e.g. using the smallest component's sales
  as a rough ceiling, or hunting for an existing combo-flag column) — set aside in favor of simply
  keeping today's flat rule for kits/combos specifically; it's one product, not worth the added
  complexity right now.
