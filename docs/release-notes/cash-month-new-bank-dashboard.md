# The New Bank Dashboard places budget-sheet adjustments in their cash month

**Date:** 2026-12-02
**Scope:** New Bank Dashboard (cash projection) only.

## What changed

The finance hub's `FCT_EXPENSE__FINANCE` has a second month column, `CASH_MONTH_START_DATE`: the month
the cash moves. It differs from the P&L month (`CAL_MONTH_START_DATE`) only for a manual forecast
adjustment that has a cash-flow offset in the budget sheet (`cashflow_offset_months`). Actuals and the
baseline forecast carry the same month in both columns.

Decision (Matan, 2 December 2026): the New Bank Dashboard is a cash view, so it puts each budget-sheet
adjustment (the overrides and increments) in its cash month. The P&L Projection, Metrics, the Bank
Dashboard, the nightly net-cash figure and every comparison with budget keep the P&L month, because the
budget has no cash month.

- Only the adjustment's change moves, never the budget under it: an increment moves as its amount, an
  override as the change it made. The total over the months is the same on both bases.
- The New Bank Dashboard's December closing equals the nightly figure unless an offset crosses the year
  end.
- `payload.adjustments` says which month the page uses (`cash`) and lists the adjustments that moved
  (account, P&L month, cash month, amount).
- Each page's footnote says which month it uses.

In 2026 one LSports adjustment, 574,000 EUR, has a different cash month.

## Code

- `snowflake-api.cjs` `fetchBudgetOverrides()`: each adjustment also carries `cashMonth`.
- `scripts/net-cash-forecast-compute.cjs`: the two override merges moved into `applyBudgetOverrides()`
  (unchanged, P&L month); `toCashMonths()` builds the cash-month copy; `gatherInputs()` returns it as
  `cashMonth` beside the unchanged `inputs`.
- `server/projection-inputs.cjs` passes `cashMonth` through; `server/cash-projection.cjs` uses it.
  `SCHEMA_VERSION` 5, so the old cache is recomputed.
- Tests: `scripts/test-cash-projection.cjs` (the merge, the copy, the page), `scripts/test-pnl-projection.cjs`
  (the P&L Projection ignores it).

## Deploy

Pull & Build, `pm2 restart finance-it-backend`, then prime the cache:
`node scripts/cash-projection.cjs --write-cache`.
