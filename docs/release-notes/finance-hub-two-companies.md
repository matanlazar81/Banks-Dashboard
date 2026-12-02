# The finance hub holds two companies: every Snowflake read scoped to LSports (CFO note)

**Date:** 2026-12-02
**Scope:** Bank Dashboard: every budget, expense and headcount figure read from Snowflake, and the
finance-it backend's budget-targets reads.
**Status:** Code on `claude/ecstatic-einstein-mase4s`. Deploy: merge, Pull & Build, restart, and the
finance-it backend patch below.

## What happened

On 2 December 2026 the finance hub's views (`CONSUMER_HUB__FINANCE`) started holding BringIts
(subsidiary 7) beside LSports (subsidiary 3). Every fact and dimension now carries `SUBSIDIARY_ID`, and
`DIM_GL_ACCOUNT__FINANCE` has one row per account per company, for five companies (1, 3, 5, 6, 7).

Every read already limited the budget and expense rows to LSports, but joined the account dimension on
the account id alone. Almost every LSports expense account is shared with the other companies in
NetSuite, so each LSports row was counted once per company. Measured on the server that day:

| LSports 2026 (EUR) | Correct | Joined on the account id alone | Joined on both keys |
|---|---|---|---|
| Budget | 53,931,135 | 265,728,162 | 53,931,135 |
| Expenses | 54,384,044 | 268,420,714 | 54,384,044 |

Also from that run: 20 of LSports' 35 department ids are BringIts' too; BringIts has 16 headcount
events in 2026 (no open positions); for 33 LSports people the NetSuite costing group (`EXPENSE_GROUP`)
differs from HiBob's group (`EMPLOYEE_GROUP`).

## What changed

- **Joins on both keys.** The 40 joins to `DIM_GL_ACCOUNT__FINANCE` and `DIM_DEPARTMENT__FINANCE`
  match `SUBSIDIARY_ID` as well as the id (`snowflake-api.cjs`, `server/cash-projection-breakdown.cjs`,
  `scripts/populate-budget-targets.cjs`, and the backend copy `docs/parent-backend-budget-targets.ts`).
- **Payroll accounts.** The lookups that list the payroll accounts read LSports' flags only.
- **Headcount.** Every read of `FCT_HEADCOUNT_EVENT__FINANCE` and `DIM_EMPLOYEE__FINANCE` is LSports':
  the planned hires and leavers, the salary levers and their detail, the monthly headcount impact and
  the payroll baseline. The planned-headcount read takes the company (`SUBSIDIARY_OF_COMPANY`, LSports 3,
  BringIts 7) and refuses one outside the finance hub, where it used to count every company's open
  positions.
- **Headcount by department** maps a person through `EXPENSE_GROUP`, their NetSuite costing group, and
  keeps anyone without a department as Unassigned instead of dropping them.
- **`scripts/test-finance-hub-scope.cjs`** reads the source and fails on any join or read that loses
  the company again. On the previous code it reports 50 findings.
- **`scripts/patch-finance-it-finance-hub-scope.cjs`** applies the same rule to the finance-it
  backend's own reads (dry run by default, `--apply` writes with `.bak` backups).

## What will look different after the deploy

- Budget and expense figures return to their real size, about a fifth of what the pages showed after
  the view change.
- The salary projection no longer counts BringIts' headcount events.
- Trade's (department 35) leave events now enter the LSports payroll forecast: about −57K EUR in 2026,
  as the finance hub's own note says.
- Headcount by department moves management and product people to their NetSuite groups, and may show
  an Unassigned row.

## Not changed, and open

- **Cash month.** `FCT_EXPENSE__FINANCE` now has `CASH_MONTH_START_DATE` beside the P&L month. In 2026
  one LSports adjustment, 574,000 EUR, has a different cash month. Decided the same day: the New Bank
  Dashboard's cash projection uses it, every other page keeps the P&L month
  (`docs/release-notes/cash-month-new-bank-dashboard.md`).
- **BringIts is shown nowhere.** Every read is LSports'.
- **The salary projection's headcount by HiBob group** stays on HiBob's `EMPLOYEE_GROUP`, by design.

## Deploy

1. Merge, Pull & Build, `pm2 restart finance-it-backend`.
2. finance-it backend, on the server:
   ```bash
   node /home/ubuntu/finance-it/extra-apps/bank-dashboard/scripts/patch-finance-it-finance-hub-scope.cjs
   node /home/ubuntu/finance-it/extra-apps/bank-dashboard/scripts/patch-finance-it-finance-hub-scope.cjs --apply
   cd /home/ubuntu/finance-it/backend && npm run build && pm2 restart finance-it-backend
   ```
3. Check: the 2026 LSports budget on the P&L Projection is about 54M EUR, not about 266M.
