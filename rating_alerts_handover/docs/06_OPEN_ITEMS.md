# Open items

## Decisions still needed from the team
- **Which rule goes live:** Option 1 (today, flat %), Option 2 (calibrated severity bar), or
  Option 3 (per-product personal ratio) — not yet presented/decided as of 2026-11-26.
- If Option 2 is picked: which bar set — the live 3-bracket (tercile) one, or the alternate
  4-bracket (quartile) one that was also tried (see `exploratory/` — not copied in, folded into
  HANDOVER.md §3 instead).

## Known problems, not yet fixed (all in Option 3 only — doesn't affect live Option 1)
1. **Leakage:** a product's current-week ratio leaks into its own threshold calculation. Fix is
   understood (exclude the current week when building the threshold) but not implemented —
   nobody has re-run the comparison with this fix applied yet.
2. **Thin history:** only 4–5 true back-to-back weekly pairs exist per product (scraper had gaps
   before August 2026). Needs (a) checking whether the scraper can/should run every week without
   gaps, and (b) a documented fallback: don't trust a product's personal threshold until it has
   ~8–10 real weeks, use the flat/bar rule for it until then.
3. **Pilgrim Kit sales attribution:** no clean standalone sales number exists for it (shared
   component SKUs). Recommended simplest fix (keep flat rule for kits) not yet formally adopted.

## Ideas raised but not pursued
- Smallest-component-sales ceiling or a combo-flag column for Pilgrim Kit's sales — set aside as
  not worth the complexity for one product.

## Not covered by this handover at all
Anything about the other alert pipelines in this `Alerts` repo (Freshness_Alert,
b2c_marketplace_pendency, handover_pending, pendency_snapshots, pilgrim_overshooting_alert,
regionalisation_metric, rto_delivered_email, source_freshness) — out of scope, not reviewed.
