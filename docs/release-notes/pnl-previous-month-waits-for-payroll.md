# P&L Projection: the previous month waits for its payroll

**Date:** 2026-12-02
**Scope:** P&L Projection only. The New Bank Dashboard is unchanged: its actual months come from bank
activity, and its salary starts from the last closed payroll month.

## What was wrong

From the 1st of each month the page treated the previous month as an actual month. In the first days of
a month NetSuite has not booked that month's payroll yet. On 2 December 2026, November had −25K of
payroll in NetSuite against 2.0–2.4M a month in July to October, and 1.24M of operating expenses against
2.09M in October. As a result:

- November 2026 showed almost no payroll and incomplete costs as if they were final;
- the 2027 payroll, the October–December run-rate, averaged that empty November in: 1.38M a month,
  about a third too low;
- November 2027's operating expenses, which mirror November 2026, copied the incomplete month.

## What changed

The previous month counts as actual only once NetSuite has its payroll: at least half the largest
monthly payroll of the 12 months before it, the rule the salary basis already uses. Until then:

- it is projected like the current month (shown as Forecast);
- the actuals run through the month before ("Actuals: NetSuite P&L through October 2026");
- a note on the page names the month, and `payload.actuals.heldBack` carries it;
- the forecast run-rates (other revenue, finance, depreciation: the last 3 closed months; CAPEX: the
  last closed month) use the months before it.

Only the previous month is ever held back. Once its payroll is booked, the next refresh shows it as
actual again. `SCHEMA_VERSION` 3, so the old cache is recomputed.

## Code and tests

- `server/pnl-projection.cjs`: `closedMonthsOf()`; the month statuses, the engine's "now", the
  forecast rules, the actual accounts and `actuals.through` follow it.
- `scripts/test-pnl-projection.cjs`: a September without its payroll is projected (statuses, payroll,
  the note, the next year's mirror, the breakdowns), and a booked one stays actual.

## Deploy

Pull & Build, restart `finance-it-backend`, then `node scripts/pnl-projection.cjs --write-cache`.
