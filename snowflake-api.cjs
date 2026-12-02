/**
 * Snowflake API Client — Key-Pair Authentication
 * Account: FQXIBQO-LSPORTS_GCP.snowflakecomputing.com
 * Warehouse: finance_wh | User: finance (service user)
 */
const snowflake = require('snowflake-sdk');
const fs = require('fs');
const crypto = require('crypto');

// ── Column B pipeline methodology — pure helpers (module scope, testable) ────
// Stage weights for open-pipeline contribution.
const PIPELINE_STAGE_WEIGHTS = [
  { match: /best\s*case/i,        weight: 0.90 },
  { match: /contract\s*sent/i,    weight: 0.60 },
  { match: /negotiat/i,           weight: 0.45 },
  { match: /test/i,               weight: 0.17 },
  { match: /new|qualif/i,         weight: 0.12 },
];
const PIPELINE_FALLBACK_FACTOR = 0.8489; // FY2025 calibration (per methodology doc); only used if the live compute fails/clamps
// BI-3228: all Snowflake reads are scoped to the CONSUMER_HUB__FINANCE schema — passthrough
// views suffixed __FINANCE (explicit column-list, no filters; value-identical to the source
// FINANCE/HR/CORE tables). This decouples the finance user from upstream schema changes; after
// the grant cutover the user can SELECT only from CONSUMER_HUB__FINANCE.
const CH = 'DL_PRODUCTION.CONSUMER_HUB__FINANCE';
// SF monthly-revenue source (Phase 1). 1-to-1 column mapping: REVENUE_AMOUNT_EUR,
// PAID_REVENUE_AMOUNT_EUR, UNPAID_REVENUE_AMOUNT_EUR, CUSTOMER_ID, OPPORTUNITY_ID,
// CAL_MONTH_START_DATE, OPPORTUNITY_NAME, CUSTOMER_STATUS, IS_INTEGRATION_MONTH.
const MR_TABLE = `${CH}.FCT_OPPORTUNITY_MONTHLY_REVENUE__SCD_DAILY__FINANCE`;
const T_FCT_BUDGET = `${CH}.FCT_BUDGET__FINANCE`;
const T_DIM_GL_ACCOUNT = `${CH}.DIM_GL_ACCOUNT__FINANCE`;
const T_FCT_EXPENSE = `${CH}.FCT_EXPENSE__FINANCE`;
const T_DIM_DEPARTMENT = `${CH}.DIM_DEPARTMENT__FINANCE`;
const T_FCT_REVENUE_TARGET = `${CH}.FCT_REVENUE_TARGET__FINANCE`;
const T_DIM_OPPORTUNITY = `${CH}.DIM_OPPORTUNITY__FINANCE`;
const T_FCT_OPPORTUNITY_MONTHLY = `${CH}.FCT_OPPORTUNITY__MONTHLY__FINANCE`;
const T_FCT_CUSTOMER_MONTHLY = `${CH}.FCT_CUSTOMER__MONTHLY__FINANCE`;
const T_FCT_MRR_Q_SNAPSHOT = `${CH}.FCT_MRR_Q_SNAPSHOT__FINANCE`;
const T_DIM_EMPLOYEE = `${CH}.DIM_EMPLOYEE__FINANCE`;
const T_FCT_HEADCOUNT_EVENT = `${CH}.FCT_HEADCOUNT_EVENT__FINANCE`;
const T_DIM_CUSTOMER = `${CH}.DIM_CUSTOMER__FINANCE`;

// The companies in the finance hub's views, by SUBSIDIARY_ID (Dudu, December 2026). Every fact and
// dimension carries SUBSIDIARY_ID; DIM_GL_ACCOUNT__FINANCE has one row per account per company, so a
// join to it, or to DIM_DEPARTMENT__FINANCE, must match SUBSIDIARY_ID as well as the id.
const SUBSIDIARY_OF_COMPANY = { lsports: 3, bringits: 7 };
function pipelineStageWeight(stage) {
  const s = String(stage || '');
  for (const w of PIPELINE_STAGE_WEIGHTS) if (w.match.test(s)) return w.weight;
  return 0; // unknown / early stages contribute nothing
}

// Pure assembly of the per-month Column B / Column D structure from already-
// gathered inputs. Kept side-effect-free so it can be unit-tested without a
// live Snowflake connection. Inputs:
//   yr               target fiscal year
//   refDate          "as of" date (drives past/current/future classification)
//   openOpps         [{ stage, amount, closeDate 'YYYY-MM-DD' }]  open pipeline
//   sfContribByMonth { 'YYYY-MM': eur }  real SF MR contribution per close-month
//   actualMrrByMonth { 'YYYY-MM': eur }  opp amounts closed each month (info)
//   calibrationFactor number
//   calibrationSource string
function assemblePipelineMethodology({ yr, refDate, openOpps, sfContribByMonth, actualMrrByMonth, priorYearClosedByQuarter, calibrationFactor, calibrationSource }) {
  const ref = refDate ? new Date(refDate) : new Date();
  const curYear = ref.getFullYear();
  const curMonthIdx = ref.getMonth(); // 0-based
  const curMonthKey = `${curYear}-${String(curMonthIdx + 1).padStart(2, '0')}`;
  const currentQuarter = Math.ceil((curMonthIdx + 1) / 3);
  const pyByQ = priorYearClosedByQuarter || {}; // prior-year closed-won by quarter (floor source)
  const monthState = (mIdx) => {
    if (yr < curYear) return 'past';
    if (yr > curYear) return 'future';
    if (mIdx < curMonthIdx) return 'past';
    if (mIdx === curMonthIdx) return 'current';
    return 'future';
  };

  // Quarterly open weighted pipeline (stage-weighted).
  const quarterWeighted = { 1: 0, 2: 0, 3: 0, 4: 0 };
  for (const o of (openOpps || [])) {
    const m = parseInt(String(o.closeDate || '').substring(5, 7), 10);
    if (!m) continue;
    const q = Math.ceil(m / 3);
    quarterWeighted[q] += (Number(o.amount) || 0) * pipelineStageWeight(o.stage);
  }
  const openMonthsInQuarter = (q) => {
    const months = [q * 3 - 2, q * 3 - 1, q * 3];
    return months.filter(m => monthState(m - 1) !== 'past').length;
  };
  // Raw model MRR: quarter's weighted open pipeline spread over its open months.
  const modelMrrForMonth = (mIdx) => {
    const q = Math.ceil((mIdx + 1) / 3);
    const openMo = openMonthsInQuarter(q);
    return openMo > 0 ? Math.round(quarterWeighted[q] / openMo) : 0;
  };
  // Prior-year floor (per month) for a quarter = prior-year closed-won in that quarter × 0.80 ÷ 3.
  const floorMrrForQuarter = (q) => Math.round(((Number(pyByQ[q]) || 0) * 0.80) / 3);
  // Effective projected MRR for a month, per the methodology:
  //  • current month  → model minus what already closed this month: max(0, model − cur_mrr)
  //  • future quarter (beyond the current quarter, or any quarter of a future year)
  //                   → max(model, prior-year floor)
  //  • current-quarter future months → model only (no floor)
  const projectedMrrForMonth = (mIdx, state) => {
    const q = Math.ceil((mIdx + 1) / 3);
    const model = modelMrrForMonth(mIdx);
    if (state === 'current') {
      const closedSoFar = Math.round((actualMrrByMonth || {})[curMonthKey] || 0);
      return Math.max(0, model - closedSoFar);
    }
    if (state === 'future' && (yr > curYear || q > currentQuarter)) {
      return Math.max(model, floorMrrForQuarter(q));
    }
    return model;
  };

  const byMonth = {};
  let footerTotal = 0;
  let columnDTotal = 0;
  let monthlyContribTotal = 0;
  for (let mIdx = 0; mIdx < 12; mIdx++) {
    const mKey = `${yr}-${String(mIdx + 1).padStart(2, '0')}`;
    const state = monthState(mIdx);
    const monthsRemaining = 12 - mIdx; // Jan=12 … Dec=1 (June idx5 → 7, Dec idx11 → 1)
    const projectedMrr = projectedMrrForMonth(mIdx, state);
    const sfContribution = Math.round((sfContribByMonth || {})[mKey] || 0);
    const actualMRR = Math.round((actualMrrByMonth || {})[mKey] || 0);
    // Per-month cashflow contribution from open pipeline (vs columnD's annual roll-forward).
    // = expected MRR closing this month from pipeline, calibrated for churn/integration drag.
    const monthlyContribution = state === 'past' ? 0 : Math.round(projectedMrr * calibrationFactor);

    if (state === 'past') {
      byMonth[mKey] = { state, actualMRR, sfContribution, projectedMrr: 0, monthsRemaining, monthlyContribution: 0, columnB: sfContribution, columnD: 0 };
      footerTotal += sfContribution;
    } else if (state === 'current') {
      const projected = Math.round(projectedMrr * monthsRemaining * calibrationFactor);
      const columnB = sfContribution + projected;
      byMonth[mKey] = { state, actualMRR, sfContribution, projectedMrr, monthsRemaining, closedSoFar: actualMRR, projected, monthlyContribution, columnB, columnD: projected };
      footerTotal += columnB;
      columnDTotal += projected;
      monthlyContribTotal += monthlyContribution;
    } else {
      const projected = Math.round(projectedMrr * monthsRemaining * calibrationFactor);
      byMonth[mKey] = { state, actualMRR: 0, sfContribution: 0, projectedMrr, monthsRemaining, projected, monthlyContribution, columnB: projected, columnD: projected };
      footerTotal += projected;
      columnDTotal += projected;
      monthlyContribTotal += monthlyContribution;
    }
  }

  return {
    year: yr,
    calibrationFactor,
    calibrationSource: calibrationSource || 'fallback',
    stageWeights: PIPELINE_STAGE_WEIGHTS.map(w => ({ pattern: String(w.match), weight: w.weight })),
    quarterWeighted,
    byMonth,
    footerTotal: Math.round(footerTotal),
    columnDTotal: Math.round(columnDTotal),
    monthlyContribTotal: Math.round(monthlyContribTotal),
  };
}

function createSnowflakeClient(env) {
  const account = env.SNOWFLAKE_ACCOUNT;
  const username = env.SNOWFLAKE_USER;
  const warehouse = env.SNOWFLAKE_WAREHOUSE;
  const privateKeyPath = env.SNOWFLAKE_PRIVATE_KEY_PATH;

  if (!account || !username || !privateKeyPath) {
    console.warn('[Snowflake] Missing config — SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, or SNOWFLAKE_PRIVATE_KEY_PATH');
    return null;
  }

  // Read and parse the private key
  let privateKey;
  try {
    const keyContent = fs.readFileSync(privateKeyPath, 'utf-8');
    // snowflake-sdk expects the key as a string in PEM format
    privateKey = keyContent.trim();
  } catch (e) {
    console.error(`[Snowflake] Failed to read private key from ${privateKeyPath}:`, e.message);
    return null;
  }

  let connection = null;

  async function getConnection() {
    if (connection && connection.isUp()) return connection;

    return new Promise((resolve, reject) => {
      const conn = snowflake.createConnection({
        account,
        username,
        authenticator: 'SNOWFLAKE_JWT',
        privateKey,
        warehouse,
        database: 'DL_PRODUCTION',
        schema: 'CONSUMER_HUB__FINANCE',
        application: 'BanksDashboardRead',
      });

      conn.connect((err, conn) => {
        if (err) {
          console.error('[Snowflake] Connection failed:', err.message);
          reject(err);
        } else {
          console.log('[Snowflake] Connected successfully (read-only mode)');
          // Set session to read-only — prevent any accidental writes
          conn.execute({ sqlText: 'ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 30', complete: () => {} });
          connection = conn;
          resolve(conn);
        }
      });
    });
  }

  // The SDK's isUp() can report true after Snowflake has closed an idle connection server-side;
  // the next execute then fails with "Unable to perform operation using terminated connection"
  // and — without this check — the dead connection stays cached for every later query too
  // (observed as: pipeline calibration falling back, live-MRR/ARR failing, churn intermittents).
  function _isDeadConnErr(msg) {
    return /terminated connection|connection was closed|not connected|ECONNRESET|socket hang up/i.test(String(msg || ''));
  }

  async function query(sql, binds = []) {
    // READ-ONLY GUARD: Only allow SELECT, SHOW, DESCRIBE, WITH statements
    const trimmed = sql.trim().toUpperCase();
    if (!trimmed.startsWith('SELECT') && !trimmed.startsWith('SHOW') && !trimmed.startsWith('DESCRIBE') && !trimmed.startsWith('WITH') && !trimmed.startsWith('ALTER SESSION')) {
      throw new Error(`[Snowflake] READ-ONLY: Blocked non-SELECT query: ${trimmed.substring(0, 50)}`);
    }
    for (let attempt = 0; attempt < 2; attempt++) {
      const conn = await getConnection();
      try {
        return await new Promise((resolve, reject) => {
          conn.execute({
            sqlText: sql,
            binds,
            complete: (err, _stmt, rows) => (err ? reject(err) : resolve(rows || [])),
          });
        });
      } catch (err) {
        const msg = err && err.message ? err.message : String(err);
        if (attempt === 0 && _isDeadConnErr(msg)) {
          console.warn(`[Snowflake] Dead connection detected — reconnecting and retrying once (${msg})`);
          connection = null; // evict the corpse; getConnection() builds a fresh one
          continue;
        }
        console.error('[Snowflake] Query failed:', msg);
        throw err;
      }
    }
  }

  // ── Test connection ──
  async function testConnection() {
    try {
      const rows = await query('SELECT CURRENT_TIMESTAMP() AS now, CURRENT_WAREHOUSE() AS wh, CURRENT_USER() AS usr');
      console.log('[Snowflake] Test:', rows[0]);
      return rows[0];
    } catch (e) {
      return { error: e.message };
    }
  }

  // ── Budget by category (vendor expenses, excl. salary & finance) ──
  async function fetchBudgetByCategory(year) {
    const yr = year || 2026;
    console.log(`[Snowflake] Fetching vendor budget by category for ${yr}...`);
    const rows = await query(`
      SELECT BUDGET_MONTH_DATE::VARCHAR AS MONTH_STR,
             LEFT(g.GL_ACCOUNT_NUMBER, 3) AS ACCT_PREFIX,
             g.PARENT_GL_ACCOUNT_NAME AS CATEGORY,
             ROUND(SUM(b.AMOUNT_EUR_CC)) AS BUDGET_EUR,
             ROUND(SUM(b.AMOUNT_ILS_CC)) AS BUDGET_ILS
      FROM ${T_FCT_BUDGET} b
      JOIN ${T_DIM_GL_ACCOUNT} g ON b.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = b.SUBSIDIARY_ID
      WHERE b.SUBSIDIARY_ID = 3
        AND g.GL_ACCOUNT_TYPE = 'Expense'
        AND g.IS_PAYROLL = FALSE
        AND g.GL_ACCOUNT_NUMBER NOT LIKE '800%'
        AND g.GL_ACCOUNT_NUMBER NOT IN ('780502')
        AND b.BUDGET_MONTH_DATE >= '${yr}-01-01'
        AND b.BUDGET_MONTH_DATE <= '${yr}-12-31'
      GROUP BY BUDGET_MONTH_DATE::VARCHAR, LEFT(g.GL_ACCOUNT_NUMBER, 3), g.PARENT_GL_ACCOUNT_NAME
      HAVING ABS(SUM(b.AMOUNT_EUR_CC)) > 10
      ORDER BY MONTH_STR, BUDGET_EUR DESC
    `);

    // Group by month
    const byMonth = {};
    let totalBudgetByMonth = {};
    for (const r of rows) {
      const month = (r.MONTH_STR || '').substring(0, 7); // "2026-01-01" → "2026-01"
      if (!byMonth[month]) byMonth[month] = {};
      if (!totalBudgetByMonth[month]) totalBudgetByMonth[month] = { eur: 0, ils: 0 };
      const cat = r.CATEGORY || `Acct ${r.ACCT_PREFIX}`;
      byMonth[month][cat] = (byMonth[month][cat] || 0) + (r.BUDGET_EUR || 0);
      totalBudgetByMonth[month].eur += r.BUDGET_EUR || 0;
      totalBudgetByMonth[month].ils += r.BUDGET_ILS || 0;
    }

    // Also fetch Finance/currency defense budget (800% GL accounts) in the same call
    const finRows = await query(`
      SELECT BUDGET_MONTH_DATE::VARCHAR AS MONTH_STR,
             ROUND(SUM(b.AMOUNT_EUR_CC)) AS BUDGET_EUR,
             ROUND(SUM(b.AMOUNT_ILS_CC)) AS BUDGET_ILS
      FROM ${T_FCT_BUDGET} b
      JOIN ${T_DIM_GL_ACCOUNT} g ON b.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = b.SUBSIDIARY_ID
      WHERE b.SUBSIDIARY_ID = 3
        AND g.GL_ACCOUNT_NUMBER LIKE '800%'
        AND b.BUDGET_MONTH_DATE >= '${yr}-01-01'
        AND b.BUDGET_MONTH_DATE <= '${yr}-12-31'
      GROUP BY BUDGET_MONTH_DATE::VARCHAR
      ORDER BY MONTH_STR
    `);
    const financeBudget = {};
    for (const r of finRows) {
      const month = (r.MONTH_STR || '').substring(0, 7);
      financeBudget[month] = { eur: Math.round(r.BUDGET_EUR || 0), ils: Math.round(r.BUDGET_ILS || 0) };
    }
    console.log(`[Snowflake] Budget: ${Object.keys(byMonth).length} months, ${rows.length} category-months, finance(800%): ${Object.keys(financeBudget).length} months${Object.values(financeBudget)[0] ? ` sample: ${JSON.stringify(Object.values(financeBudget)[0])}` : ''}`);
    return { byMonth, totalByMonth: totalBudgetByMonth, financeBudget };
  }

  // ── Monthly actual expenses (all, for budget vs actual comparison) ──
  async function fetchActualExpenses() {
    console.log('[Snowflake] Fetching actual expenses...');
    const rows = await query(`
      SELECT DATE_TRUNC('month', CAL_MONTH_START_DATE)::VARCHAR AS MONTH_STR,
             ROUND(SUM(AMOUNT_EUR)) AS TOTAL_EUR,
             ROUND(SUM(AMOUNT_ILS)) AS TOTAL_ILS
      FROM ${T_FCT_EXPENSE}
      WHERE SUBSIDIARY_ID = 3
        AND SOURCE = 'netsuite'
        AND CAL_MONTH_START_DATE >= '2025-01-01'
      GROUP BY DATE_TRUNC('month', CAL_MONTH_START_DATE)::VARCHAR
      ORDER BY MONTH_STR
    `);

    const byMonth = {};
    for (const r of rows) {
      const month = (r.MONTH_STR || '').substring(0, 7);
      byMonth[month] = { eur: Math.round(r.TOTAL_EUR || 0), ils: Math.round(r.TOTAL_ILS || 0) };
    }

    console.log(`[Snowflake] Actuals: ${Object.keys(byMonth).length} months`);
    return byMonth;
  }

  // ── Revenue projection: monthly SF MR sums (new table) + FCT_REVENUE_TARGET ──
  // Replaces the retired FCT_REVENUE__MONTHLY_ACTUAL_VS_TARGET. `budget` = live monthly MR (target
  // fallback where no MR yet); `actuals` = same MR sum but only for elapsed months (old ACTUAL_EUR
  // only existed for closed months). `actuals` feeds only the AI-summary text; targets unchanged.
  async function fetchRevenueProjection(year) {
    const yr = year || 2026;
    console.log(`[Snowflake] Fetching revenue projection for ${yr}...`);

    const rows = await query(`
      SELECT CAL_MONTH_START_DATE::VARCHAR AS MONTH_STR,
             ROUND(SUM(REVENUE_AMOUNT_EUR)) AS REV_EUR
      FROM ${MR_TABLE}
      WHERE CAL_MONTH_START_DATE >= '${yr - 1}-01-01'
        AND CAL_MONTH_START_DATE <= '${yr}-12-31'
      GROUP BY CAL_MONTH_START_DATE
      ORDER BY CAL_MONTH_START_DATE
    `);

    // Revenue targets — now the sole source for the target fallback.
    let targets = {};
    try {
      const targetRows = await query(`
        SELECT CAL_MONTH_START_DATE::VARCHAR AS MONTH_STR,
               ROUND(REVENUE_TARGET_EURO) AS TARGET_EUR
        FROM ${T_FCT_REVENUE_TARGET}
        WHERE CAL_MONTH_START_DATE >= '${yr}-01-01'
        ORDER BY CAL_MONTH_START_DATE
      `);
      for (const r of targetRows) {
        const m = (r.MONTH_STR || '').substring(0, 7);
        targets[m] = Math.round(r.TARGET_EUR || 0);
      }
    } catch {}

    const budget = {};
    const actuals = {};
    const nowYM = new Date().toISOString().substring(0, 7); // elapsed-month guard for actuals
    for (const r of rows) {
      const m = (r.MONTH_STR || '').substring(0, 7);
      const rev = Math.round(r.REV_EUR || 0);
      const target = targets[m] || 0;
      // Projected inflow: live monthly MR when present, else the target.
      if (rev > 0) budget[m] = { eur: rev, ils: Math.round(rev * 3.68) };
      else if (target > 0) budget[m] = { eur: target, ils: Math.round(target * 3.68) };
      // Actuals: only elapsed months, so future months don't appear as "actuals" in the AI summary.
      if (rev > 0 && m <= nowYM) actuals[m] = { eur: rev, ils: Math.round(rev * 3.68) };
    }

    console.log(`[Snowflake] Revenue: ${Object.keys(budget).length} budget months, ${Object.keys(actuals).length} actual months`);
    return { budget, actuals, targets };
  }

  // ── Monthly actuals split by Salary / Vendors / Finance (from FCT_EXPENSE) ──
  async function fetchMonthlyActualsSplit() {
    console.log('[Snowflake] Fetching monthly actuals split...');
    const rows = await query(`
      SELECT DATE_TRUNC('month', e.CAL_MONTH_START_DATE)::VARCHAR AS MONTH_STR,
             CASE WHEN g.IS_PAYROLL THEN 'Salary'
                  WHEN g.GL_ACCOUNT_NUMBER LIKE '800%' THEN 'Finance'
                  ELSE 'Vendors' END AS EXPENSE_TYPE,
             ROUND(SUM(e.AMOUNT_EUR)) AS AMOUNT_EUR,
             ROUND(SUM(e.AMOUNT_ILS)) AS AMOUNT_ILS
      FROM ${T_FCT_EXPENSE} e
      JOIN ${T_DIM_GL_ACCOUNT} g ON e.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      WHERE e.SUBSIDIARY_ID = 3
        AND e.SOURCE = 'netsuite'
        AND e.CAL_MONTH_START_DATE >= '2025-01-01'
      GROUP BY DATE_TRUNC('month', e.CAL_MONTH_START_DATE)::VARCHAR,
               CASE WHEN g.IS_PAYROLL THEN 'Salary'
                    WHEN g.GL_ACCOUNT_NUMBER LIKE '800%' THEN 'Finance'
                    ELSE 'Vendors' END
      ORDER BY MONTH_STR, EXPENSE_TYPE
    `);

    const byMonth = {};
    for (const r of rows) {
      const m = (r.MONTH_STR || '').substring(0, 7);
      if (!byMonth[m]) byMonth[m] = { salary: 0, salaryILS: 0, vendors: 0, vendorsILS: 0 };
      if (r.EXPENSE_TYPE === 'Salary') {
        byMonth[m].salary = Math.round(r.AMOUNT_EUR || 0);
        byMonth[m].salaryILS = Math.round(r.AMOUNT_ILS || 0);
      } else if (r.EXPENSE_TYPE === 'Vendors') {
        byMonth[m].vendors = Math.round(r.AMOUNT_EUR || 0);
        byMonth[m].vendorsILS = Math.round(r.AMOUNT_ILS || 0);
      }
    }

    console.log(`[Snowflake] Monthly actuals: ${Object.keys(byMonth).length} months`);
    return byMonth;
  }

  // ── Vendor breakdown by category for a specific month (from FCT_EXPENSE) ──
  async function fetchVendorBreakdown(month) {
    console.log(`[Snowflake] Fetching vendor breakdown for ${month}...`);
    const startDate = `${month}-01`;
    const rows = await query(`
      SELECT d.DEPARTMENT_NAME AS DEPT,
             g.PARENT_GL_ACCOUNT_NAME AS CATEGORY,
             g.GL_ACCOUNT_NUMBER AS ACCT_NUM,
             g.GL_ACCOUNT_NAME AS ACCT_NAME,
             g.GL_ACCOUNT_ID AS ACCT_ID,
             ROUND(SUM(e.AMOUNT_EUR)) AS AMOUNT_EUR,
             ROUND(SUM(e.AMOUNT_ILS)) AS AMOUNT_ILS
      FROM ${T_FCT_EXPENSE} e
      JOIN ${T_DIM_GL_ACCOUNT} g ON e.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      LEFT JOIN ${T_DIM_DEPARTMENT} d ON e.DEPARTMENT_ID = d.DEPARTMENT_ID AND d.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      WHERE e.SUBSIDIARY_ID = 3
        AND e.SOURCE = 'netsuite'
        AND g.IS_PAYROLL = FALSE
        AND g.GL_ACCOUNT_NUMBER NOT LIKE '800%'
        AND g.GL_ACCOUNT_NUMBER NOT IN ('780502')
        AND g.GL_ACCOUNT_TYPE = 'Expense'
        AND DATE_TRUNC('month', e.CAL_MONTH_START_DATE) = TO_DATE('${startDate}')
      GROUP BY d.DEPARTMENT_NAME, g.PARENT_GL_ACCOUNT_NAME, g.GL_ACCOUNT_NUMBER, g.GL_ACCOUNT_NAME, g.GL_ACCOUNT_ID
      HAVING ABS(SUM(e.AMOUNT_EUR)) > 10
      ORDER BY SUM(e.AMOUNT_EUR) DESC
    `);

    return rows.map(r => ({
      department: r.DEPT || 'Unassigned',
      category: r.CATEGORY || 'Other',
      account: r.ACCT_NUM,
      accountId: r.ACCT_ID,
      name: r.ACCT_NAME,
      amountEUR: Math.round(r.AMOUNT_EUR || 0),
      amountILS: Math.round(r.AMOUNT_ILS || 0),
    }));
  }

  // ── Salary breakdown by account for a specific month (from FCT_EXPENSE) ──
  async function fetchSalaryBreakdown(month) {
    console.log(`[Snowflake] Fetching salary breakdown for ${month}...`);
    const startDate = `${month}-01`;
    const rows = await query(`
      SELECT g.GL_ACCOUNT_NUMBER AS ACCT_NUM,
             g.GL_ACCOUNT_NAME AS ACCT_NAME,
             ROUND(SUM(e.AMOUNT_EUR)) AS AMOUNT_EUR,
             ROUND(SUM(e.AMOUNT_ILS)) AS AMOUNT_ILS
      FROM ${T_FCT_EXPENSE} e
      JOIN ${T_DIM_GL_ACCOUNT} g ON e.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      WHERE e.SUBSIDIARY_ID = 3
        AND e.SOURCE = 'netsuite'
        AND g.IS_PAYROLL = TRUE
        AND DATE_TRUNC('month', e.CAL_MONTH_START_DATE) = TO_DATE('${startDate}')
      GROUP BY g.GL_ACCOUNT_NUMBER, g.GL_ACCOUNT_NAME
      HAVING ABS(SUM(e.AMOUNT_EUR)) > 10
      ORDER BY SUM(e.AMOUNT_EUR) DESC
    `);

    return rows.map(r => ({
      account: r.ACCT_NUM,
      name: r.ACCT_NAME,
      amountEUR: Math.round(r.AMOUNT_EUR || 0),
      amountILS: Math.round(r.AMOUNT_ILS || 0),
    }));
  }

  // ── Budget breakdown by department for a category + month ──
  async function fetchBudgetCategoryDetail(month, category) {
    console.log(`[Snowflake] Fetching budget detail: ${month} / ${category}...`);
    const startDate = `${month}-01`;
    const rows = await query(`
      SELECT d.DEPARTMENT_NAME AS DEPT,
             g.GL_ACCOUNT_NUMBER AS ACCT_NUM,
             g.GL_ACCOUNT_NAME AS ACCT_NAME,
             g.GL_ACCOUNT_ID AS ACCT_ID,
             ROUND(SUM(b.AMOUNT_EUR_CC)) AS BUDGET_EUR,
             ROUND(SUM(b.AMOUNT_ILS_CC)) AS BUDGET_ILS
      FROM ${T_FCT_BUDGET} b
      JOIN ${T_DIM_GL_ACCOUNT} g ON b.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = b.SUBSIDIARY_ID
      LEFT JOIN ${T_DIM_DEPARTMENT} d ON b.DEPARTMENT_ID = d.DEPARTMENT_ID AND d.SUBSIDIARY_ID = b.SUBSIDIARY_ID
      WHERE b.SUBSIDIARY_ID = 3
        AND g.GL_ACCOUNT_TYPE = 'Expense'
        AND g.IS_PAYROLL = FALSE
        AND g.PARENT_GL_ACCOUNT_NAME = '${category.replace(/'/g, "''")}'
        AND b.BUDGET_MONTH_DATE = TO_DATE('${startDate}')
      GROUP BY d.DEPARTMENT_NAME, g.GL_ACCOUNT_NUMBER, g.GL_ACCOUNT_NAME, g.GL_ACCOUNT_ID
      HAVING ABS(SUM(b.AMOUNT_EUR_CC)) > 10
      ORDER BY SUM(b.AMOUNT_EUR_CC) DESC
    `);

    console.log(`[Snowflake] Budget detail: ${rows.length} rows for ${category} in ${month}`);
    const detail = rows.map(r => ({
      department: r.DEPT || 'Unassigned',
      account: r.ACCT_NUM,
      accountId: r.ACCT_ID,
      name: r.ACCT_NAME,
      amountEUR: Math.round(r.BUDGET_EUR || 0),
      amountILS: Math.round(r.BUDGET_ILS || 0),
    }));

    // Reconcile to the category-list total. The /api/sf-budget rollup merges FCT_EXPENSE
    // future-cost overrides/increments into each category total, but this raw FCT_BUDGET detail
    // does not include them — so the drill-down sums LOW (e.g. Cloud Infra & DevOps showed
    // €434,942 in the drill-down vs €606,371 in the category list, a €171,429 forward-cost
    // increment). Append ONE reconciliation row for the override delta, mirroring the merge in
    // server/api-routes.cjs (/api/sf-budget), so the detail sums to the figure shown in the list.
    try {
      const year = String(month).slice(0, 4);
      const [catData, overrides] = await Promise.all([
        fetchBudgetByCategory(year),
        fetchBudgetOverrides().catch(() => []),
      ]);
      let catTotal = (catData && catData.byMonth && catData.byMonth[month] && catData.byMonth[month][category]) || 0;
      for (const ov of overrides) {
        const ovCat = ov.category || `Acct ${(ov.account || '').substring(0, 3)}`;
        if (ovCat !== category || ov.month !== month || ovCat === 'Payroll') continue;
        catTotal = ov.mode === 'Override' ? ov.amountEUR : catTotal + ov.amountEUR;
      }
      const detailSum = detail.reduce((s, r) => s + (r.amountEUR || 0), 0);
      const detailSumIls = detail.reduce((s, r) => s + (r.amountILS || 0), 0);
      const adj = Math.round(catTotal - detailSum);
      if (Math.abs(adj) > 1) {
        const ilsRate = detailSum > 0 ? detailSumIls / detailSum : 3.68;
        detail.push({
          department: 'Future-cost override',
          account: '',
          accountId: null,
          name: 'Forward-cost override / increment (not in base budget)',
          amountEUR: adj,
          amountILS: Math.round(adj * ilsRate),
          isOverride: true,
        });
        console.log(`[Snowflake] Budget detail: +reconciliation row ${adj} EUR (catTotal ${catTotal} − detailSum ${detailSum}) for ${category} ${month}`);
      }
    } catch (e) {
      console.warn(`[Snowflake] Budget detail override merge failed: ${e && e.message ? e.message : e}`);
    }

    return detail;
  }

  // ── Budget overrides from FCT_EXPENSE (source = future_cost_override / future_cost_increment) ──
  // The budget sheet's manual adjustments. `month` is the P&L month (CAL_MONTH_START_DATE), which every
  // page uses except the New Bank Dashboard's cash projection: it places an adjustment in `cashMonth`,
  // the month the cash moves (CASH_MONTH_START_DATE, December 2026: the P&L month shifted by the sheet's
  // cash-flow offset, the same month when there is none).
  async function fetchBudgetOverrides() {
    console.log('[Snowflake] Fetching budget overrides from FCT_EXPENSE...');
    const rows = await query(`
      SELECT e.GL_ACCOUNT_ID, g.GL_ACCOUNT_NUMBER, g.PARENT_GL_ACCOUNT_NAME AS CATEGORY,
             e.DEPARTMENT_ID, e.CAL_MONTH_START_DATE::VARCHAR AS MONTH_STR,
             COALESCE(e.CASH_MONTH_START_DATE, e.CAL_MONTH_START_DATE)::VARCHAR AS CASH_MONTH_STR,
             ROUND(e.AMOUNT_EUR) AS AMOUNT_EUR,
             e.SOURCE, e.MEMO
      FROM ${T_FCT_EXPENSE} e
      JOIN ${T_DIM_GL_ACCOUNT} g ON e.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      WHERE e.SOURCE IN ('future_cost_override', 'future_cost_increment')
        AND e.SUBSIDIARY_ID = 3
    `);
    console.log(`[Snowflake] Budget overrides: ${rows.length} rows from FCT_EXPENSE`);
    return rows.map(r => ({
      account: r.GL_ACCOUNT_NUMBER,
      glAccountId: r.GL_ACCOUNT_ID,
      category: r.CATEGORY,
      month: (r.MONTH_STR || '').substring(0, 7),
      cashMonth: (r.CASH_MONTH_STR || r.MONTH_STR || '').substring(0, 7),
      department: r.DEPARTMENT_ID,
      amountEUR: r.AMOUNT_EUR || 0,
      mode: r.SOURCE === 'future_cost_override' ? 'Override' : 'Increment',
      comments: r.MEMO || '',
    }));
  }

  // ── The override file's payroll rows (the Salary Projection page) ──
  // FCT_EXPENSE rows loaded from the override file (OVERIDE_TEMP): SOURCE future_cost_override (replaces the
  // budget of that account and month) or future_cost_increment (adds to it), on every payroll account (IS_PAYROLL,
  // i.e. 76xxxx, as the old Bank Dashboard's salary overrides), LSports only, from January fromYear.
  // The department is the row's department group (DIM_DEPARTMENT.GROUP_NAME): the level of the file's Department
  // column and of the payroll order (IT, October 2026). DEPARTMENT_NAME is the finance department above the group
  // (group Data Collection sits under Playmakers), so it is only the fallback for a row with no group.
  // Returns [{ month, acct, name, department, mode, eur, ils, memo }].
  async function fetchPayrollOverrides(fromYear) {
    const from = parseInt(fromYear);
    if (!(from >= 2000 && from <= 2100)) throw new Error('fetchPayrollOverrides: invalid year');
    console.log(`[Snowflake] Fetching payroll overrides from ${from}...`);
    const rows = await query(`
      SELECT TO_VARCHAR(DATE_TRUNC('month', e.CAL_MONTH_START_DATE), 'YYYY-MM') AS M,
             g.GL_ACCOUNT_NUMBER AS ACCT,
             MAX(g.GL_ACCOUNT_NAME) AS NAME,
             COALESCE(d.GROUP_NAME, d.DEPARTMENT_NAME) AS DEPT,
             e.SOURCE AS SRC,
             e.MEMO AS MEMO,
             SUM(e.AMOUNT_EUR) AS EUR,
             SUM(e.AMOUNT_ILS) AS ILS
      FROM ${T_FCT_EXPENSE} e
      JOIN ${T_DIM_GL_ACCOUNT} g ON e.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      LEFT JOIN ${T_DIM_DEPARTMENT} d ON e.DEPARTMENT_ID = d.DEPARTMENT_ID AND d.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      WHERE e.SUBSIDIARY_ID = 3
        AND e.SOURCE IN ('future_cost_override', 'future_cost_increment')
        AND (g.IS_PAYROLL = TRUE OR g.GL_ACCOUNT_NUMBER LIKE '76%')
        AND e.CAL_MONTH_START_DATE >= '${from}-01-01'
      GROUP BY 1, 2, 4, 5, 6
      ORDER BY 1, 2
    `);
    return rows.map(r => ({
      month: String(r.M || ''),
      acct: String(r.ACCT || ''),
      name: String(r.NAME || ''),
      department: r.DEPT ? String(r.DEPT) : '',
      mode: r.SRC === 'future_cost_override' ? 'Override' : 'Increment',
      eur: Number(r.EUR) || 0,
      ils: Number(r.ILS) || 0,
      memo: r.MEMO ? String(r.MEMO) : '',
    }));
  }

  // ── Planned payroll changes from Snowflake's payroll forecast (the Salary Projection page) ──
  // FCT_EXPENSE rows of the HR-driven payroll forecast: SOURCE 'Open position' (planned hires), 'Terminated'
  // (leavers, negative) and 'Leave end' (returns from leave). Each row is that month's amount on top of the
  // forecast baseline. On every payroll account (IS_PAYROLL, i.e. 76xxxx), LSports only, from January fromYear;
  // summed by month, account, source, department and IS_SOURCE_ACTUAL (TRUE = a change that counts; FALSE ones
  // do not), with no employee detail. The department is the department group, as in fetchPayrollOverrides.
  // Returns [{ month, acct, name, source, department, actual, eur, ils }].
  async function fetchPayrollChanges(fromYear) {
    const from = parseInt(fromYear);
    if (!(from >= 2000 && from <= 2100)) throw new Error('fetchPayrollChanges: invalid year');
    console.log(`[Snowflake] Fetching planned payroll changes from ${from}...`);
    const rows = await query(`
      SELECT TO_VARCHAR(DATE_TRUNC('month', e.CAL_MONTH_START_DATE), 'YYYY-MM') AS M,
             g.GL_ACCOUNT_NUMBER AS ACCT,
             MAX(g.GL_ACCOUNT_NAME) AS NAME,
             e.SOURCE AS SRC,
             COALESCE(d.GROUP_NAME, d.DEPARTMENT_NAME) AS DEPT,
             IFF(e.IS_SOURCE_ACTUAL = TRUE, 1, 0) AS ACT,
             SUM(e.AMOUNT_EUR) AS EUR,
             SUM(e.AMOUNT_ILS) AS ILS
      FROM ${T_FCT_EXPENSE} e
      JOIN ${T_DIM_GL_ACCOUNT} g ON e.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      LEFT JOIN ${T_DIM_DEPARTMENT} d ON e.DEPARTMENT_ID = d.DEPARTMENT_ID AND d.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      WHERE e.SUBSIDIARY_ID = 3
        AND e.SOURCE IN ('Open position', 'Terminated', 'Leave end')
        AND (g.IS_PAYROLL = TRUE OR g.GL_ACCOUNT_NUMBER LIKE '76%')
        AND e.CAL_MONTH_START_DATE >= '${from}-01-01'
      GROUP BY 1, 2, 4, 5, 6
      ORDER BY 1, 2, 4, 5, 6
    `);
    return rows.map(r => ({
      month: String(r.M || ''),
      acct: String(r.ACCT || ''),
      name: String(r.NAME || ''),
      source: String(r.SRC || ''),
      department: r.DEPT ? String(r.DEPT) : '',
      actual: Number(r.ACT) === 1,
      eur: Number(r.EUR) || 0,
      ils: Number(r.ILS) || 0,
    }));
  }

  // ── HiBob's planned headcount events (the Salary Projection's headcount forecast) ──
  // FCT_HEADCOUNT_EVENT rows from January fromYear, counted by month, EVENT_TYPE ('increase' / 'decrease'),
  // EVENT_SUB_TYPE, whether the event is a known employee's (else an opening), the opening's status, the HiBob
  // group (DEPARTMENT) and, for an opening only, its position (a role, not a person). Events of a known employee
  // count only when DIM_EMPLOYEE puts them in `company`; openings carry no company and all count.
  // Counts only: no names, ids or costs. Returns [{ month, type, subType, employee, status, department, position, count }].
  async function fetchHeadcountPlan(fromYear, company) {
    const from = parseInt(fromYear);
    if (!(from >= 2000 && from <= 2100)) throw new Error('fetchHeadcountPlan: invalid year');
    // The finance hub holds two companies since December 2026, so an opening (no employee, no
    // company of its own) is placed by the event's SUBSIDIARY_ID; before, every opening counted.
    const sub = SUBSIDIARY_OF_COMPANY[String(company || '').trim().toLowerCase()];
    if (!sub) throw new Error(`fetchHeadcountPlan: ${company || 'no company'} is not a finance hub company`);
    console.log(`[Snowflake] Fetching planned headcount events from ${from}...`);
    const rows = await query(`
      SELECT TO_VARCHAR(DATE_TRUNC('month', h.EVENT_MONTH_DATE), 'YYYY-MM') AS M,
             h.EVENT_TYPE AS T,
             h.EVENT_SUB_TYPE AS S,
             IFF(h.EMPLOYEE_ID IS NULL, 0, 1) AS HAS_EMPLOYEE,
             h.OPENING_STATUS AS STATUS,
             h.DEPARTMENT AS DEPT,
             IFF(h.EMPLOYEE_ID IS NULL, h.POSITION_NAME, NULL) AS POS,
             COUNT(*) AS N
      FROM ${T_FCT_HEADCOUNT_EVENT} h
      WHERE h.SUBSIDIARY_ID = ${sub}
        AND h.EVENT_MONTH_DATE >= '${from}-01-01'
        AND (h.EMPLOYEE_ID IS NULL
             OR h.EMPLOYEE_ID IN (SELECT e.EMPLOYEE_ID FROM ${T_DIM_EMPLOYEE} e WHERE e.COMPANY_NAME = ?))
      GROUP BY 1, 2, 3, 4, 5, 6, 7
      ORDER BY 1, 2, 3, 4, 5, 6, 7
    `, [String(company || '')]);
    return rows.map(r => ({
      month: String(r.M || ''),
      type: String(r.T || ''),
      subType: String(r.S || ''),
      employee: Number(r.HAS_EMPLOYEE) === 1,
      status: r.STATUS ? String(r.STATUS) : '',
      department: r.DEPT ? String(r.DEPT) : '',
      position: r.POS ? String(r.POS) : '',
      count: Number(r.N) || 0,
    }));
  }

  // ── Finance budget per month (800% GL accounts = currency defense / hedging from FCT_BUDGET) ──
  async function fetchFinanceBudget(year) {
    const yr = year || 2026;
    console.log(`[Snowflake] Fetching finance/currency defense budget for ${yr}...`);
    const rows = await query(`
      SELECT BUDGET_MONTH_DATE::VARCHAR AS MONTH_STR,
             ROUND(SUM(b.AMOUNT_EUR_CC)) AS BUDGET_EUR,
             ROUND(SUM(b.AMOUNT_ILS_CC)) AS BUDGET_ILS
      FROM ${T_FCT_BUDGET} b
      JOIN ${T_DIM_GL_ACCOUNT} g ON b.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = b.SUBSIDIARY_ID
      WHERE b.SUBSIDIARY_ID = 3
        AND g.GL_ACCOUNT_NUMBER LIKE '800%'
        AND b.BUDGET_MONTH_DATE >= '${yr}-01-01'
        AND b.BUDGET_MONTH_DATE <= '${yr}-12-31'
      GROUP BY BUDGET_MONTH_DATE::VARCHAR
      ORDER BY MONTH_STR
    `);

    const byMonth = {};
    for (const r of rows) {
      const month = (r.MONTH_STR || '').substring(0, 7);
      byMonth[month] = { eur: Math.round(r.BUDGET_EUR || 0), ils: Math.round(r.BUDGET_ILS || 0) };
    }

    console.log(`[Snowflake] Finance budget: ${Object.keys(byMonth).length} months, sample: ${JSON.stringify(Object.values(byMonth)[0] || {})}`);
    return byMonth;
  }

  // ── P&L Projection: budget of the lines the cash engine does not forecast ──
  // Depreciation (7805xx), tax / IFRS16 / equity share (9xxxxx) and FA gain/loss (780030), by month
  // and account, for the given years. Amounts as FCT_BUDGET stores them (costs positive); the P&L
  // Projection turns them profit-signed.
  async function fetchPnlBudgetExtras(fromYear, toYear) {
    const y0 = parseInt(fromYear, 10);
    const y1 = parseInt(toYear ?? fromYear, 10);
    if (!Number.isInteger(y0) || !Number.isInteger(y1) || y0 > y1 || y0 < 2000 || y1 > 2100) throw new Error(`fetchPnlBudgetExtras: bad years ${fromYear}–${toYear}`);
    console.log(`[Snowflake] Fetching P&L budget extras for ${y0}–${y1}...`);
    const rows = await query(`
      SELECT TO_VARCHAR(b.BUDGET_MONTH_DATE, 'YYYY-MM') AS M,
             g.GL_ACCOUNT_NUMBER AS ACCT,
             MAX(g.GL_ACCOUNT_NAME) AS NAME,
             MAX(g.GL_ACCOUNT_TYPE) AS ACCT_TYPE,
             SUM(b.AMOUNT_EUR_CC) AS EUR,
             SUM(b.AMOUNT_ILS_CC) AS ILS
      FROM ${T_FCT_BUDGET} b
      JOIN ${T_DIM_GL_ACCOUNT} g ON b.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = b.SUBSIDIARY_ID
      WHERE b.SUBSIDIARY_ID = 3
        AND (g.GL_ACCOUNT_NUMBER LIKE '7805%' OR g.GL_ACCOUNT_NUMBER LIKE '9%' OR g.GL_ACCOUNT_NUMBER = '780030')
        AND b.BUDGET_MONTH_DATE >= '${y0}-01-01'
        AND b.BUDGET_MONTH_DATE <= '${y1}-12-31'
      GROUP BY 1, 2
      HAVING ABS(SUM(b.AMOUNT_EUR_CC)) > 0.5 OR ABS(SUM(b.AMOUNT_ILS_CC)) > 0.5
    `);
    const out = rows.map((r) => ({
      month: String(r.M || ''), acct: String(r.ACCT || ''), name: String(r.NAME || ''), type: String(r.ACCT_TYPE || ''),
      eur: Number(r.EUR) || 0, ils: Number(r.ILS) || 0,
    }));
    console.log(`[Snowflake] P&L budget extras: ${out.length} account-months`);
    return out;
  }

  // ── Salary budget per month (payroll accounts from FCT_BUDGET) ──
  async function fetchSalaryBudget(year) {
    const yr = year || 2026;
    console.log(`[Snowflake] Fetching salary budget by month for ${yr}...`);
    const rows = await query(`
      SELECT BUDGET_MONTH_DATE::VARCHAR AS MONTH_STR,
             ROUND(SUM(b.AMOUNT_EUR_CC)) AS BUDGET_EUR,
             ROUND(SUM(b.AMOUNT_ILS_CC)) AS BUDGET_ILS
      FROM ${T_FCT_BUDGET} b
      JOIN ${T_DIM_GL_ACCOUNT} g ON b.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = b.SUBSIDIARY_ID
      WHERE b.SUBSIDIARY_ID = 3
        AND g.IS_PAYROLL = TRUE
        AND b.BUDGET_MONTH_DATE >= '${yr}-01-01'
        AND b.BUDGET_MONTH_DATE <= '${yr}-12-31'
      GROUP BY BUDGET_MONTH_DATE::VARCHAR
      ORDER BY MONTH_STR
    `);

    const byMonth = {};
    for (const r of rows) {
      const month = (r.MONTH_STR || '').substring(0, 7);
      byMonth[month] = { eur: Math.round(r.BUDGET_EUR || 0), ils: Math.round(r.BUDGET_ILS || 0) };
    }

    console.log(`[Snowflake] Salary budget: ${Object.keys(byMonth).length} months`);
    return byMonth;
  }

  // ── Revenue budget per month (Income / 4xxxxx accounts from FCT_BUDGET) ──
  // The GL revenue budget (e.g. NetSuite account 400001 "REVENUES"), NOT the Salesforce
  // forecast/target. Income lines are stored as credits (often negative), so ABS the monthly
  // sum to read the budget as a positive inflow.
  async function fetchRevenueBudget(year) {
    const yr = year || 2026;
    console.log(`[Snowflake] Fetching revenue budget (Income accounts) by month for ${yr}...`);
    const rows = await query(`
      SELECT BUDGET_MONTH_DATE::VARCHAR AS MONTH_STR,
             ROUND(SUM(b.AMOUNT_EUR_CC)) AS BUDGET_EUR,
             ROUND(SUM(b.AMOUNT_ILS_CC)) AS BUDGET_ILS
      FROM ${T_FCT_BUDGET} b
      JOIN ${T_DIM_GL_ACCOUNT} g ON b.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = b.SUBSIDIARY_ID
      WHERE b.SUBSIDIARY_ID = 3
        AND g.GL_ACCOUNT_TYPE = 'Income'
        AND b.BUDGET_MONTH_DATE >= '${yr}-01-01'
        AND b.BUDGET_MONTH_DATE <= '${yr}-12-31'
      GROUP BY BUDGET_MONTH_DATE::VARCHAR
      ORDER BY MONTH_STR
    `);

    const byMonth = {};
    for (const r of rows) {
      const month = (r.MONTH_STR || '').substring(0, 7);
      byMonth[month] = { eur: Math.abs(Math.round(r.BUDGET_EUR || 0)), ils: Math.abs(Math.round(r.BUDGET_ILS || 0)) };
    }

    console.log(`[Snowflake] Revenue budget: ${Object.keys(byMonth).length} months, sample: ${JSON.stringify(Object.values(byMonth)[0] || {})}`);
    return byMonth;
  }

  // ── Salary budget breakdown by account for a specific month ──
  async function fetchSalaryBudgetBreakdown(month) {
    console.log(`[Snowflake] Fetching salary budget breakdown for ${month}...`);
    const startDate = `${month}-01`;
    const rows = await query(`
      SELECT d.DEPARTMENT_NAME AS DEPT,
             g.GL_ACCOUNT_NUMBER AS ACCT_NUM,
             g.GL_ACCOUNT_NAME AS ACCT_NAME,
             g.GL_ACCOUNT_ID AS ACCT_ID,
             ROUND(SUM(b.AMOUNT_EUR_CC)) AS BUDGET_EUR,
             ROUND(SUM(b.AMOUNT_ILS_CC)) AS BUDGET_ILS
      FROM ${T_FCT_BUDGET} b
      JOIN ${T_DIM_GL_ACCOUNT} g ON b.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = b.SUBSIDIARY_ID
      LEFT JOIN ${T_DIM_DEPARTMENT} d ON b.DEPARTMENT_ID = d.DEPARTMENT_ID AND d.SUBSIDIARY_ID = b.SUBSIDIARY_ID
      WHERE b.SUBSIDIARY_ID = 3
        AND g.IS_PAYROLL = TRUE
        AND b.BUDGET_MONTH_DATE = TO_DATE('${startDate}')
      GROUP BY d.DEPARTMENT_NAME, g.GL_ACCOUNT_NUMBER, g.GL_ACCOUNT_NAME, g.GL_ACCOUNT_ID
      HAVING ABS(SUM(b.AMOUNT_EUR_CC)) > 10
      ORDER BY SUM(b.AMOUNT_EUR_CC) DESC
    `);

    console.log(`[Snowflake] Salary budget breakdown: ${rows.length} rows for ${month}`);
    return rows.map(r => ({
      department: r.DEPT || 'Unassigned',
      account: r.ACCT_NUM,
      accountId: r.ACCT_ID,
      name: r.ACCT_NAME,
      amountEUR: Math.round(r.BUDGET_EUR || 0),
      amountILS: Math.round(r.BUDGET_ILS || 0),
    }));
  }

  // ── Headcount by department (for salary dept adjustment with +/- controls) ──
  // Maps sub-groups (e.g., Technology, R&D, SUPPORT) to Bob's parent departments
  // (e.g., Playmakers, Go To Market) via DIM_DEPARTMENT.GROUP_NAME → DEPARTMENT_NAME.
  // A person's group is EXPENSE_GROUP, the one NetSuite costs them under: it differs from HiBob's
  // EMPLOYEE_GROUP for management and product people. Anyone with no department stays, as Unassigned.
  async function fetchHeadcountByDepartment() {
    console.log('[Snowflake] Fetching headcount by department (mapped via DIM_DEPARTMENT)...');
    const rows = await query(`
      SELECT COALESCE(d.DEPARTMENT_NAME, 'Unassigned') AS DEPT,
             COUNT(*) AS HEADCOUNT,
             ROUND(AVG(e.PAYROLL_SALARY_MONTHLY_PAYMENT_AMOUNT)) AS AVG_SALARY_ILS
      FROM ${T_DIM_EMPLOYEE} e
      LEFT JOIN ${T_DIM_DEPARTMENT} d
        ON LOWER(d.GROUP_NAME) = LOWER(e.EXPENSE_GROUP) AND d.SUBSIDIARY_ID = e.SUBSIDIARY_ID AND d.SRC_IS_ACTIVE = TRUE
      WHERE e.STATUS = 'Active'
        AND e.SUBSIDIARY_ID = 3
      GROUP BY COALESCE(d.DEPARTMENT_NAME, 'Unassigned')
      ORDER BY HEADCOUNT DESC
    `);
    console.log(`[Snowflake] Headcount by dept: ${rows.length} departments`);
    // Convert ILS to EUR using ~3.75 rate (approximate, used for display only)
    return rows.map(r => ({
      department: r.DEPT,
      headcount: r.HEADCOUNT || 0,
      avgSalaryILS: r.AVG_SALARY_ILS || 0,
      avgSalaryEUR: Math.round((r.AVG_SALARY_ILS || 0) / 3.75),
    }));
  }

  // ── Headcount events (HiBob → Snowflake) — levers for salary projection ──
  async function fetchHeadcountEvents(month, year) {
    const yr = year || 2026;
    console.log(`[Snowflake] Fetching headcount events for ${month}...`);
    const startDate = `${month}-01`;

    // 1) Events for this specific month (deltas)
    const events = await query(`
      SELECT EVENT_TYPE, EVENT_SUB_TYPE, DEPARTMENT, POSITION_NAME,
             ROUND(EMPLOYER_COST) AS COST, CURRENCY_CODE,
             EMPLOYEE_ID, OPENING_ID, OPENING_STATUS
      FROM ${T_FCT_HEADCOUNT_EVENT}
      WHERE SUBSIDIARY_ID = 3
        AND EVENT_MONTH_DATE = TO_DATE('${startDate}')
      ORDER BY EVENT_TYPE, EMPLOYER_COST DESC
    `);

    // 2) Cumulative events from clicked month → Dec to show remaining projected impact
    //    Also include open positions from before this month (unfilled roles carry forward)
    const cumulative = await query(`
      SELECT EVENT_TYPE, EVENT_SUB_TYPE,
             COUNT(*) AS CNT,
             ROUND(SUM(EMPLOYER_COST)) AS TOTAL_COST,
             MAX(CURRENCY_CODE) AS CURRENCY
      FROM ${T_FCT_HEADCOUNT_EVENT}
      WHERE SUBSIDIARY_ID = 3
        AND EVENT_MONTH_DATE >= TO_DATE('${startDate}')
        AND EVENT_MONTH_DATE <= '${yr}-12-31'
      GROUP BY EVENT_TYPE, EVENT_SUB_TYPE
      ORDER BY EVENT_TYPE, EVENT_SUB_TYPE
    `);
    // Also get open positions from before the clicked month (unfilled roles still need hiring)
    const pastOpen = await query(`
      SELECT EVENT_TYPE, EVENT_SUB_TYPE,
             COUNT(*) AS CNT,
             ROUND(SUM(EMPLOYER_COST)) AS TOTAL_COST,
             MAX(CURRENCY_CODE) AS CURRENCY
      FROM ${T_FCT_HEADCOUNT_EVENT}
      WHERE SUBSIDIARY_ID = 3
        AND EVENT_MONTH_DATE < TO_DATE('${startDate}')
        AND EVENT_MONTH_DATE >= '${yr}-01-01'
        AND OPENING_STATUS = 'Open'
        AND EMPLOYEE_ID IS NULL
      GROUP BY EVENT_TYPE, EVENT_SUB_TYPE
      ORDER BY EVENT_TYPE, EVENT_SUB_TYPE
    `);
    // Merge past open positions into cumulative
    for (const po of pastOpen) {
      const existing = cumulative.find(c => c.EVENT_TYPE === po.EVENT_TYPE && c.EVENT_SUB_TYPE === po.EVENT_SUB_TYPE);
      if (existing) {
        existing.CNT += po.CNT;
        existing.TOTAL_COST = (existing.TOTAL_COST || 0) + (po.TOTAL_COST || 0);
      } else {
        cumulative.push(po);
      }
    }

    // 2b) Monthly breakdown of headcount events for timeline view (full year)
    const monthly = await query(`
      SELECT TO_CHAR(EVENT_MONTH_DATE, 'YYYY-MM') AS MONTH,
             EVENT_TYPE, EVENT_SUB_TYPE,
             COUNT(*) AS CNT,
             ROUND(SUM(EMPLOYER_COST)) AS TOTAL_COST
      FROM ${T_FCT_HEADCOUNT_EVENT}
      WHERE SUBSIDIARY_ID = 3
        AND EVENT_MONTH_DATE >= TO_DATE('${yr}-01-01')
        AND EVENT_MONTH_DATE <= '${yr}-12-31'
      GROUP BY TO_CHAR(EVENT_MONTH_DATE, 'YYYY-MM'), EVENT_TYPE, EVENT_SUB_TYPE
      ORDER BY MONTH, EVENT_TYPE, EVENT_SUB_TYPE
    `);

    // 3) Active headcount baseline
    const baseline = await query(`
      SELECT COUNT(*) AS HC,
             ROUND(SUM(PAYROLL_SALARY_MONTHLY_PAYMENT_AMOUNT)) AS BASE_MONTHLY
      FROM ${T_DIM_EMPLOYEE}
      WHERE SUBSIDIARY_ID = 3
        AND IS_ACTIVE_HEADCOUNT_PAYROLL = TRUE
        AND PAYROLL_SALARY_MONTHLY_PAYMENT_AMOUNT > 0
    `);

    console.log(`[Snowflake] Headcount events: ${events.length} events for ${month}, ${cumulative.length} cumulative categories`);
    return {
      events: events.map(r => ({
        type: r.EVENT_TYPE,
        subType: r.EVENT_SUB_TYPE,
        department: r.DEPARTMENT,
        position: r.POSITION_NAME,
        cost: r.COST || 0,
        currency: r.CURRENCY_CODE,
        employeeId: r.EMPLOYEE_ID,
        openingId: r.OPENING_ID,
        status: r.OPENING_STATUS,
      })),
      cumulative: cumulative.map(r => ({
        type: r.EVENT_TYPE,
        subType: r.EVENT_SUB_TYPE,
        count: r.CNT,
        totalCost: r.TOTAL_COST || 0,
        currency: r.CURRENCY,
      })),
      monthly: monthly.map(r => ({
        month: r.MONTH,
        type: r.EVENT_TYPE,
        subType: r.EVENT_SUB_TYPE,
        count: r.CNT,
        totalCost: r.TOTAL_COST || 0,
      })),
      baseline: {
        headcount: baseline[0]?.HC || 0,
        monthlyBase: baseline[0]?.BASE_MONTHLY || 0,
      },
    };
  }

  // ── Monthly headcount impact summary (for forecast calculation) ──
  // Returns net ILS impact per month from FUTURE HC events only (after lastActualMonth)
  async function fetchMonthlyHCImpact(year, lastActualMonth) {
    const yr = year || 2026;
    // Only count events AFTER the last actual month — earlier events are already in the actual salary base
    const startMonth = lastActualMonth ? lastActualMonth.replace(/-\d+$/, m => {
      const num = parseInt(m.slice(1)) + 1;
      return `-${String(num).padStart(2, '0')}`;
    }) : `${yr}-01`;
    console.log(`[Snowflake] Fetching monthly HC impact for ${yr} from ${startMonth}...`);
    const rows = await query(`
      SELECT TO_CHAR(h.EVENT_MONTH_DATE, 'YYYY-MM') AS MONTH,
             h.EVENT_TYPE, h.EVENT_SUB_TYPE,
             COALESCE(d.DEPARTMENT_NAME, h.DEPARTMENT, 'Unassigned') AS DEPARTMENT,
             COUNT(*) AS CNT,
             ROUND(SUM(h.EMPLOYER_COST)) AS TOTAL_COST
      FROM ${T_FCT_HEADCOUNT_EVENT} h
      LEFT JOIN ${T_DIM_DEPARTMENT} d
        ON h.DEPARTMENT = d.GROUP_NAME AND d.SUBSIDIARY_ID = 3 AND d.SRC_IS_ACTIVE = TRUE
      WHERE h.SUBSIDIARY_ID = 3
        AND h.EVENT_MONTH_DATE >= TO_DATE('${startMonth}-01')
        AND h.EVENT_MONTH_DATE <= '${yr}-12-31'
      GROUP BY TO_CHAR(h.EVENT_MONTH_DATE, 'YYYY-MM'), h.EVENT_TYPE, h.EVENT_SUB_TYPE, COALESCE(d.DEPARTMENT_NAME, h.DEPARTMENT, 'Unassigned')
      ORDER BY MONTH, EVENT_TYPE, EVENT_SUB_TYPE
    `);
    const byMonth = {};
    let running = 0;
    const allMonths = [];
    for (let m = 1; m <= 12; m++) allMonths.push(`${yr}-${String(m).padStart(2, '0')}`);
    // First pass: aggregate net per month + per-category detail
    const monthNet = {};
    const monthCategories = {}; // month → [{type, subType, count, cost, dept}]
    for (const r of rows) {
      const m = r.MONTH;
      if (!monthNet[m]) monthNet[m] = 0;
      if (!monthCategories[m]) monthCategories[m] = [];
      const signed = r.EVENT_TYPE === 'increase' ? (r.TOTAL_COST || 0) : -(r.TOTAL_COST || 0);
      monthNet[m] += signed;
      monthCategories[m].push({ type: r.EVENT_TYPE, subType: r.EVENT_SUB_TYPE, count: r.CNT, cost: Math.round(r.TOTAL_COST || 0), department: r.DEPARTMENT || 'Unassigned' });
    }
    // Second pass: build cumulative running totals (overall + per category + per dept)
    const categoryCumulative = {}; // subType → { type, cost, count }
    const deptCumulative = {}; // dept → running ILS total (signed)
    for (const m of allMonths) {
      running += (monthNet[m] || 0);
      // Update per-category + per-dept cumulative
      for (const cat of (monthCategories[m] || [])) {
        const key = cat.subType;
        if (!categoryCumulative[key]) categoryCumulative[key] = { type: cat.type, cost: 0, count: 0 };
        const signed = cat.type === 'increase' ? cat.cost : -cat.cost;
        categoryCumulative[key].cost += signed;
        categoryCumulative[key].count += cat.count;
        deptCumulative[cat.department] = (deptCumulative[cat.department] || 0) + signed;
      }
      // Deep-copy cumulative state so each month has its own snapshot
      const catSnapshot = Object.entries(categoryCumulative)
        .filter(([, v]) => v.cost !== 0)
        .map(([subType, v]) => ({ subType, type: v.type, count: v.count, runningCost: Math.round(v.cost) }));
      const deptSnapshot = Object.fromEntries(
        Object.entries(deptCumulative).filter(([, v]) => v !== 0).map(([dp, v]) => [dp, Math.round(v)])
      );
      byMonth[m] = {
        net: Math.round(monthNet[m] || 0),
        running: Math.round(running),
        categories: catSnapshot,
        byDept: deptSnapshot,
      };
    }
    console.log(`[Snowflake] Monthly HC impact: ${Object.keys(monthNet).length} months with events, final running=${Math.round(running)}`);
    return byMonth;
  }

  // Fetch all events for a specific lever type (e.g. all "Terminated" events in a year)
  async function fetchHeadcountLeverDetail(eventType, eventSubType, fromMonth, year) {
    const yr = year || 2026;
    // Always fetch full year — cumulative view shows Jan→Dec regardless of clicked month
    const fromDate = `${yr}-01-01`;
    console.log(`[Snowflake] Fetching lever detail: ${eventType}/${eventSubType} from ${fromDate}...`);
    let rows;
    // Try multiple possible name columns in DIM_EMPLOYEE
    const nameColumns = ['DISPLAY_NAME', 'FULL_NAME', 'FIRST_NAME || \' \' || LAST_NAME', 'EMPLOYEE_NAME', 'NAME'];
    let nameFound = false;
    for (const nameCol of nameColumns) {
      if (nameFound) break;
      try {
        rows = await query(`
          SELECT h.EVENT_MONTH_DATE::VARCHAR AS EVENT_MONTH,
                 h.DEPARTMENT, h.POSITION_NAME, h.EMPLOYEE_ID,
                 ${nameCol.includes('||') ? nameCol : 'e.' + nameCol} AS EMPLOYEE_NAME,
                 ROUND(h.EMPLOYER_COST) AS COST, h.CURRENCY_CODE,
                 h.OPENING_ID, h.OPENING_STATUS
          FROM ${T_FCT_HEADCOUNT_EVENT} h
          LEFT JOIN ${T_DIM_EMPLOYEE} e ON h.EMPLOYEE_ID = e.EMPLOYEE_ID
          WHERE h.SUBSIDIARY_ID = 3
            AND h.EVENT_TYPE = '${eventType}'
            AND h.EVENT_SUB_TYPE = '${eventSubType}'
            AND h.EVENT_MONTH_DATE >= TO_DATE('${fromDate}')
            AND h.EVENT_MONTH_DATE <= '${yr}-12-31'
          ORDER BY h.EVENT_MONTH_DATE, h.EMPLOYER_COST DESC
        `);
        nameFound = true;
        console.log(`[Snowflake] Employee name column found: ${nameCol}`);
      } catch (e) {
        console.log(`[Snowflake] Name column ${nameCol} failed, trying next...`);
      }
    }
    if (!nameFound) {
      console.log(`[Snowflake] No name column found, falling back without names`);
      rows = await query(`
        SELECT EVENT_MONTH_DATE::VARCHAR AS EVENT_MONTH,
               DEPARTMENT, POSITION_NAME, EMPLOYEE_ID,
               NULL AS EMPLOYEE_NAME,
               ROUND(EMPLOYER_COST) AS COST, CURRENCY_CODE,
               OPENING_ID, OPENING_STATUS
        FROM ${T_FCT_HEADCOUNT_EVENT}
        WHERE SUBSIDIARY_ID = 3
          AND EVENT_TYPE = '${eventType}'
          AND EVENT_SUB_TYPE = '${eventSubType}'
          AND EVENT_MONTH_DATE >= TO_DATE('${fromDate}')
          AND EVENT_MONTH_DATE <= '${yr}-12-31'
        ORDER BY EVENT_MONTH_DATE, EMPLOYER_COST DESC
      `);
    }
    return rows.map(r => ({
      month: (r.EVENT_MONTH || '').substring(0, 7),
      department: r.DEPARTMENT,
      position: r.POSITION_NAME,
      employeeId: r.EMPLOYEE_ID,
      employeeName: r.EMPLOYEE_NAME || null,
      cost: r.COST || 0,
      currency: r.CURRENCY_CODE,
      openingId: r.OPENING_ID,
      status: r.OPENING_STATUS,
    }));
  }

  // ── Open pipeline — opportunities not yet closed-won ──
  async function fetchOpenPipeline(year) {
    const yr = year || 2026;
    console.log(`[Snowflake] Fetching open pipeline for ${yr}...`);
    const rows = await query(`
      SELECT OPPORTUNITY_NAME AS OPP_NAME,
             OPPORTUNITY_STAGE AS STAGE,
             ROUND(OPPORTUNITY_AMOUNT) AS AMOUNT,
             OPPORTUNITY_PROBABILITY AS PROB,
             CURRENCY,
             SRC_CLOSE_DATE::VARCHAR AS CLOSE_DATE,
             TYPE,
             FEED_TYPE,
             OPPORTUNITY_OWNER_NAME AS OWNER
      , CASE WHEN IS_UPGRADE_DEAL OR IS_PRICE_UPDATE THEN TRUE ELSE FALSE END AS IS_UPSELL
      FROM ${T_DIM_OPPORTUNITY}
      WHERE IS_OPPORTUNITY_CLOSED = FALSE
        AND OPPORTUNITY_AMOUNT > 0
        AND SRC_CLOSE_DATE >= '${yr}-01-01'
        AND (
          (IS_UPGRADE_DEAL = FALSE AND IS_PRICE_UPDATE = FALSE)
          OR (IS_UPGRADE_DEAL = TRUE OR IS_PRICE_UPDATE = TRUE)
             AND CUSTOMER_ID IN (SELECT DISTINCT CUSTOMER_ID FROM ${T_DIM_OPPORTUNITY} WHERE IS_OPPORTUNITY_WON = TRUE)
        )
      ORDER BY SRC_CLOSE_DATE, OPPORTUNITY_AMOUNT DESC
    `);
    console.log('[Snowflake] Open pipeline: ' + rows.length + ' opportunities');
    return rows.map(r => ({
      name: r.OPP_NAME,
      stage: r.STAGE,
      amount: r.AMOUNT || 0,
      probability: r.PROB || 0,
      weighted: Math.round((r.AMOUNT || 0) * (r.PROB || 0) / 100),
      currency: r.CURRENCY,
      closeDate: (r.CLOSE_DATE || '').substring(0, 10),
      type: r.TYPE,
      feedType: r.FEED_TYPE,
      owner: r.OWNER,
      isUpsell: r.IS_UPSELL || false,
    }));
  }

  // ── Salesforce conversion rate analysis ──
  async function fetchConversionAnalysis() {
    console.log('[Snowflake] Fetching SF conversion analysis...');
    // 1. Stage summary (open pipeline — excludes upgrades, price updates)
    const stageRows = await query(`
      SELECT OPPORTUNITY_STAGE AS STAGE, COUNT(*) AS CNT,
             ROUND(SUM(OPPORTUNITY_AMOUNT)) AS TOTAL_AMT,
             ROUND(AVG(OPPORTUNITY_PROBABILITY), 1) AS AVG_PROB,
             ROUND(AVG(DATEDIFF('day', SRC_CREATE_AT, CURRENT_DATE())), 0) AS AVG_AGE_DAYS
      FROM ${T_DIM_OPPORTUNITY}
      WHERE IS_OPPORTUNITY_CLOSED = FALSE
        AND IS_UPGRADE_DEAL = FALSE AND IS_PRICE_UPDATE = FALSE
      GROUP BY OPPORTUNITY_STAGE ORDER BY AVG_PROB
    `);
    // 2. Historical win rate by year — split new clients vs upgrades
    const yearlyRows = await query(`
      SELECT EXTRACT(YEAR FROM COALESCE(CLOSED_WON_DATE, CLOSED_LOST_DATE)) AS CLOSE_YEAR,
             COUNT(CASE WHEN IS_OPPORTUNITY_WON AND IS_OPPORTUNITY_FIRST_WON THEN 1 END) AS WON,
             COUNT(CASE WHEN IS_OPPORTUNITY_WON AND (IS_UPGRADE_DEAL = TRUE OR IS_PRICE_UPDATE = TRUE) THEN 1 END) AS WON_UPGRADES,
             COUNT(CASE WHEN IS_OPPORTUNITY_LOST THEN 1 END) AS LOST,
             ROUND(COUNT(CASE WHEN IS_OPPORTUNITY_WON AND IS_OPPORTUNITY_FIRST_WON THEN 1 END) * 100.0 /
                   NULLIF(COUNT(CASE WHEN IS_OPPORTUNITY_LOST THEN 1 END) + COUNT(CASE WHEN IS_OPPORTUNITY_WON AND IS_OPPORTUNITY_FIRST_WON THEN 1 END), 0), 1) AS WIN_RATE,
             ROUND(AVG(CASE WHEN IS_OPPORTUNITY_WON AND IS_OPPORTUNITY_FIRST_WON AND DATEDIFF('day', SRC_CREATE_AT, CLOSED_WON_DATE) > 0 THEN DATEDIFF('day', SRC_CREATE_AT, CLOSED_WON_DATE) END), 0) AS AVG_WON_DAYS,
             ROUND(SUM(CASE WHEN IS_OPPORTUNITY_WON AND IS_OPPORTUNITY_FIRST_WON THEN OPPORTUNITY_AMOUNT END)) AS WON_NEW_AMT,
             ROUND(SUM(CASE WHEN IS_OPPORTUNITY_WON AND (IS_UPGRADE_DEAL = TRUE OR IS_PRICE_UPDATE = TRUE) THEN OPPORTUNITY_AMOUNT END)) AS WON_UPGRADE_AMT
      FROM ${T_DIM_OPPORTUNITY}
      WHERE IS_OPPORTUNITY_CLOSED = TRUE AND COALESCE(CLOSED_WON_DATE, CLOSED_LOST_DATE) IS NOT NULL
      GROUP BY CLOSE_YEAR HAVING CLOSE_YEAR >= 2020 ORDER BY CLOSE_YEAR
    `);
    // 3. Per-customer conversion (top customers with open pipeline + history)
    const customerRows = await query(`
      SELECT CUSTOMER_ID,
             MAX(OPPORTUNITY_NAME) AS SAMPLE_OPP,
             COUNT(*) AS TOTAL_OPPS,
             COUNT(CASE WHEN IS_OPPORTUNITY_WON THEN 1 END) AS WON_CNT,
             COUNT(CASE WHEN IS_OPPORTUNITY_LOST THEN 1 END) AS LOST_CNT,
             COUNT(CASE WHEN NOT IS_OPPORTUNITY_CLOSED THEN 1 END) AS OPEN_CNT,
             ROUND(AVG(CASE WHEN IS_OPPORTUNITY_WON AND DATEDIFF('day', SRC_CREATE_AT, CLOSED_WON_DATE) > 0
                   THEN DATEDIFF('day', SRC_CREATE_AT, CLOSED_WON_DATE) END), 0) AS AVG_WON_DAYS,
             ROUND(SUM(CASE WHEN IS_OPPORTUNITY_WON THEN OPPORTUNITY_AMOUNT END)) AS TOTAL_WON_AMT,
             ROUND(SUM(CASE WHEN NOT IS_OPPORTUNITY_CLOSED THEN OPPORTUNITY_AMOUNT END)) AS OPEN_AMT,
             MAX(CASE WHEN NOT IS_OPPORTUNITY_CLOSED THEN OPPORTUNITY_STAGE END) AS MAX_OPEN_STAGE,
             MAX(CASE WHEN NOT IS_OPPORTUNITY_CLOSED THEN OPPORTUNITY_PROBABILITY END) AS MAX_OPEN_PROB
      FROM ${T_DIM_OPPORTUNITY}
      GROUP BY CUSTOMER_ID
      HAVING OPEN_CNT > 0
      ORDER BY OPEN_CNT DESC, MAX_OPEN_PROB DESC, WON_CNT DESC
    `);
    // 4. Weighted pipeline projection (open opps with probability)
    const projectionRows = await query(`
      SELECT DATE_TRUNC('MONTH', SRC_CLOSE_DATE)::VARCHAR AS CLOSE_MONTH,
             COUNT(*) AS CNT,
             ROUND(SUM(OPPORTUNITY_AMOUNT)) AS TOTAL_AMT,
             ROUND(SUM(OPPORTUNITY_AMOUNT * OPPORTUNITY_PROBABILITY / 100)) AS WEIGHTED_AMT,
             ROUND(AVG(OPPORTUNITY_PROBABILITY), 0) AS AVG_PROB
      FROM ${T_DIM_OPPORTUNITY}
      WHERE IS_OPPORTUNITY_CLOSED = FALSE AND SRC_CLOSE_DATE IS NOT NULL AND OPPORTUNITY_AMOUNT > 0
        AND IS_UPGRADE_DEAL = FALSE AND IS_PRICE_UPDATE = FALSE
      GROUP BY CLOSE_MONTH ORDER BY CLOSE_MONTH
    `);
    console.log('[Snowflake] Conversion analysis: ' + customerRows.length + ' customers with open pipeline');
    return {
      stages: stageRows.map(r => ({ stage: r.STAGE, count: r.CNT, totalAmt: r.TOTAL_AMT || 0, avgProb: r.AVG_PROB, avgAgeDays: r.AVG_AGE_DAYS })),
      yearly: yearlyRows.filter(r => r.CLOSE_YEAR).map(r => ({ year: r.CLOSE_YEAR, won: r.WON, wonUpgrades: r.WON_UPGRADES || 0, lost: r.LOST, winRate: r.WIN_RATE, avgWonDays: r.AVG_WON_DAYS, wonNewAmt: r.WON_NEW_AMT || 0, wonUpgradeAmt: r.WON_UPGRADE_AMT || 0 })),
      customers: customerRows.map(r => ({
        customerId: r.CUSTOMER_ID, name: (r.SAMPLE_OPP || '').split(' - ')[0].split(' (')[0].trim(),
        totalOpps: r.TOTAL_OPPS, won: r.WON_CNT, lost: r.LOST_CNT, open: r.OPEN_CNT,
        winRate: (r.WON_CNT + r.LOST_CNT) > 0 ? Math.round(r.WON_CNT * 100 / (r.WON_CNT + r.LOST_CNT)) : null,
        avgWonDays: r.AVG_WON_DAYS, totalWonAmt: r.TOTAL_WON_AMT || 0, openAmt: r.OPEN_AMT || 0,
        maxOpenStage: r.MAX_OPEN_STAGE, maxOpenProb: r.MAX_OPEN_PROB,
      })),
      projection: projectionRows.map(r => ({ month: (r.CLOSE_MONTH || '').substring(0, 7), count: r.CNT, totalAmt: r.TOTAL_AMT || 0, weightedAmt: r.WEIGHTED_AMT || 0, avgProb: r.AVG_PROB })),
    };
  }

  // ── Column B — Pipeline revenue projection methodology ──────────────────────
  // Gathers warehouse data, then delegates to the pure assemblePipelineMethodology
  // (module scope) so the projection math is unit-testable without a live SF conn.
  //   Past months   → real SF Monthly_Revenue contribution (deals closed that month).
  //   Current month → SF actual-so-far + calibrated projection of the rest.
  //   Future months → quarterly open weighted pipeline / open months × months
  //                    remaining to Dec × calibration factor.
  // Column D (what feeds the cashflow) = the calibrated PROJECTED portion only,
  // from the current month onward — past actuals already live in Existing MR.
  async function fetchPipelineMethodology(year) {
    const yr = year || new Date().getFullYear();
    console.log(`[Snowflake] Fetching pipeline methodology for ${yr}...`);

    // MR source columns are fixed on the new table (1-to-1 mapping) — no probe/fallback needed.
    const MR_MONTH = 'CAL_MONTH_START_DATE';
    const MR_OPP = 'OPPORTUNITY_ID';
    const MR_AMOUNT = 'REVENUE_AMOUNT_EUR';
    // Zero filter kept (harmless; SUM skips NULLs) + integration-month exclusion. The new table
    // exposes IS_INTEGRATION_MONTH and the migration parity run matched the prior factor with it
    // applied. If a future source drops the column, remove the second line here.
    const mrWhere = `AND COALESCE(mr.${MR_AMOUNT}, 0) <> 0
        AND COALESCE(mr.IS_INTEGRATION_MONTH, FALSE) = FALSE`;
    const mrUsable = true; // constants above are always present now (kept so the guards below read clearly)
    console.log(`[Snowflake] Pipeline: using ${MR_TABLE} (amount=${MR_AMOUNT}, opp=${MR_OPP})`);

    // ── Calibration factor (computed from prior-year closed-won) ──────────────
    // factor = Σ(actual MR collected for prior-year closed-won deals)
    //          ÷ Σ(opp amount × months_remaining_at_close)
    // Exclusions (factor only): IS_OPPORTUNITY_REVENUE_SHARED, IS_PRICE_UPDATE.
    // Dedupe DIM_OPPORTUNITY via a CTE — defensive against any SCD-2 fanout
    // (multiple rows per OPPORTUNITY_ID would multiply numerator on join).
    let calibrationFactor = PIPELINE_FALLBACK_FACTOR;
    let calibrationSource = 'fallback';
    let calibrationRaw = null;
    try {
      const priorYr = yr - 1;
      const denomRows = await query(`
        WITH opp AS (
          SELECT OPPORTUNITY_ID,
                 ANY_VALUE(ROUND(OPPORTUNITY_AMOUNT)) AS AMT,
                 ANY_VALUE(EXTRACT(MONTH FROM CLOSED_WON_DATE)) AS MO
          FROM ${T_DIM_OPPORTUNITY}
          WHERE IS_OPPORTUNITY_WON = TRUE
            AND EXTRACT(YEAR FROM CLOSED_WON_DATE) = ${priorYr}
            AND OPPORTUNITY_AMOUNT > 0
            AND COALESCE(IS_OPPORTUNITY_REVENUE_SHARED, FALSE) = FALSE
            AND COALESCE(IS_PRICE_UPDATE, FALSE) = FALSE
          GROUP BY OPPORTUNITY_ID
        )
        SELECT SUM(AMT * (12 - (MO - 1))) AS DENOM, COUNT(*) AS N_OPPS
        FROM opp
      `);
      const denom = Number(denomRows[0]?.DENOM) || 0;
      let numer = 0;
      if (mrUsable) {
        const numRows = await query(`
          WITH opp AS (
            SELECT OPPORTUNITY_ID FROM ${T_DIM_OPPORTUNITY}
            WHERE IS_OPPORTUNITY_WON = TRUE
              AND EXTRACT(YEAR FROM CLOSED_WON_DATE) = ${priorYr}
              AND OPPORTUNITY_AMOUNT > 0
              AND COALESCE(IS_OPPORTUNITY_REVENUE_SHARED, FALSE) = FALSE
              AND COALESCE(IS_PRICE_UPDATE, FALSE) = FALSE
            GROUP BY OPPORTUNITY_ID
          )
          SELECT SUM(ROUND(mr.${MR_AMOUNT})) AS NUMER
          FROM ${MR_TABLE} mr
          WHERE EXTRACT(YEAR FROM mr.${MR_MONTH}) = ${priorYr}
            AND mr.${MR_OPP} IN (SELECT OPPORTUNITY_ID FROM opp)
            ${mrWhere}
        `);
        numer = Number(numRows[0]?.NUMER) || 0;
      }
      if (denom > 0 && numer > 0) {
        const raw = numer / denom;
        calibrationRaw = raw;
        // Sanity clamp: a calibration factor should land in [0.3, 2.0].
        // Anything outside means the source data is shaped differently than
        // the spec assumes (e.g., OPPORTUNITY_AMOUNT in different units, or
        // MR records fanout). Fall back to 0.8381 and surface a warning.
        if (raw >= 0.3 && raw <= 2.0) {
          calibrationFactor = raw;
          calibrationSource = 'computed';
        } else {
          calibrationSource = `fallback (raw=${raw.toFixed(4)} outside [0.3, 2.0])`;
          console.log(`[Snowflake] Pipeline calibration raw=${raw.toFixed(4)} is implausible — using fallback ${PIPELINE_FALLBACK_FACTOR}. numer=${numer}, denom=${denom}`);
        }
      }
    } catch (e) {
      console.log(`[Snowflake] pipeline calibration factor fell back: ${e.message}`);
    }

    // ── Open weighted pipeline by quarter (stage-weighted) ────────────────────
    // Pull open opps with a close date in the target year, apply stage weights,
    // group into quarters. "Open months in quarter" = quarter months that are
    // not yet past (>= current month in the live year; all 3 for future years).
    const openOpps = await query(`
      SELECT OPPORTUNITY_STAGE AS STAGE,
             ROUND(OPPORTUNITY_AMOUNT) AS AMOUNT,
             SRC_CLOSE_DATE::VARCHAR AS CLOSE_DATE
      FROM ${T_DIM_OPPORTUNITY}
      WHERE IS_OPPORTUNITY_CLOSED = FALSE
        AND OPPORTUNITY_AMOUNT > 0
        AND COALESCE(IS_OPPORTUNITY_REVENUE_SHARED, FALSE) = FALSE
        AND EXTRACT(YEAR FROM SRC_CLOSE_DATE) = ${yr}
    `).catch(() => []);

    const openOppsNorm = (openOpps || []).map(o => ({
      stage: o.STAGE, amount: Number(o.AMOUNT) || 0, closeDate: (o.CLOSE_DATE || '').substring(0, 10),
    }));

    // ── Past + current SF actual MR contribution per month ────────────────────
    // contribution(M) = Σ current-year MR for opps that closed-won in month M.
    // Dedupe DIM_OPPORTUNITY (one row per OPPORTUNITY_ID with its close month)
    // so any SCD-2 fanout cannot multiply the MR sum.
    const sfContribByMonth = {}; // 'YYYY-MM' → eur
    if (mrUsable) {
      const contribRows = await query(`
        WITH opp AS (
          SELECT OPPORTUNITY_ID,
                 ANY_VALUE(TO_VARCHAR(CLOSED_WON_DATE, 'YYYY-MM')) AS CLOSE_MONTH
          FROM ${T_DIM_OPPORTUNITY}
          WHERE IS_OPPORTUNITY_WON = TRUE
            AND EXTRACT(YEAR FROM CLOSED_WON_DATE) = ${yr}
          GROUP BY OPPORTUNITY_ID
        )
        SELECT opp.CLOSE_MONTH AS CLOSE_MONTH,
               SUM(ROUND(mr.${MR_AMOUNT})) AS CONTRIB
        FROM ${MR_TABLE} mr
        JOIN opp ON mr.${MR_OPP} = opp.OPPORTUNITY_ID
        WHERE EXTRACT(YEAR FROM mr.${MR_MONTH}) = ${yr}
          ${mrWhere}
        GROUP BY 1
      `).catch((e) => { console.log(`[Snowflake] pipeline MR contrib failed: ${e.message}`); return []; });
      for (const r of contribRows) sfContribByMonth[(r.CLOSE_MONTH || '').substring(0, 7)] = Number(r.CONTRIB) || 0;
    }

    // Actual MRR (opp amounts closed each month) — informational.
    const actualMrrByMonth = {};
    const wonRows = await query(`
      SELECT TO_VARCHAR(CLOSED_WON_DATE, 'YYYY-MM') AS M, SUM(ROUND(OPPORTUNITY_AMOUNT)) AS AMT
      FROM ${T_DIM_OPPORTUNITY}
      WHERE IS_OPPORTUNITY_WON = TRUE
        AND EXTRACT(YEAR FROM CLOSED_WON_DATE) = ${yr}
      GROUP BY 1
    `).catch(() => []);
    for (const r of wonRows) actualMrrByMonth[(r.M || '').substring(0, 7)] = Number(r.AMT) || 0;

    // ── Prior-year closed-won by quarter (floor for future quarters) ──────────
    // floor(q) = prior_year_closed_won[q] × 0.80 ÷ 3. Applied only to quarters
    // beyond the current one, to keep the model from underestimating when the
    // open pipeline for a future quarter is still thin.
    const priorYearClosedByQuarter = { 1: 0, 2: 0, 3: 0, 4: 0 };
    const pyqRows = await query(`
      SELECT QUARTER(CLOSED_WON_DATE) AS Q, SUM(ROUND(OPPORTUNITY_AMOUNT)) AS AMT
      FROM ${T_DIM_OPPORTUNITY}
      WHERE IS_OPPORTUNITY_WON = TRUE
        AND EXTRACT(YEAR FROM CLOSED_WON_DATE) = ${yr - 1}
        AND OPPORTUNITY_AMOUNT > 0
      GROUP BY 1
    `).catch((e) => { console.log(`[Snowflake] pipeline prior-year floor query failed: ${e.message}`); return []; });
    for (const r of pyqRows) priorYearClosedByQuarter[Number(r.Q)] = Number(r.AMT) || 0;

    const result = assemblePipelineMethodology({
      yr, refDate: new Date(), openOpps: openOppsNorm, sfContribByMonth, actualMrrByMonth,
      priorYearClosedByQuarter, calibrationFactor, calibrationSource,
    });
    result.priorYearClosedByQuarter = priorYearClosedByQuarter;
    result.mrColumnsResolved = { table: MR_TABLE, month: MR_MONTH, opp: MR_OPP, amount: MR_AMOUNT, integration: 'IS_INTEGRATION_MONTH' };
    result.calibrationRaw = calibrationRaw;
    console.log(`[Snowflake] Pipeline methodology: factor=${calibrationFactor.toFixed(4)} (${calibrationSource})${calibrationRaw != null ? `, raw=${calibrationRaw.toFixed(4)}` : ''}, footer=${result.footerTotal}, columnD=${result.columnDTotal}`);
    return result;
  }

  // ── Monthly revenue from the migrated opportunity SCD daily table (fresh semantic layer) ──
  async function fetchMonthlyRevenuePaid(year) {
    const yr = year || 2026;
    console.log(`[Snowflake] Fetching monthly revenue (paid subset) for ${yr}...`);
    const rows = await query(`
      SELECT CAL_MONTH_START_DATE::VARCHAR AS MONTH_STR,
             ROUND(SUM(REVENUE_AMOUNT_EUR)) AS TOTAL_REV,
             ROUND(SUM(PAID_REVENUE_AMOUNT_EUR)) AS PAID_REV,
             ROUND(SUM(UNPAID_REVENUE_AMOUNT_EUR)) AS UNPAID_REV,
             COUNT(DISTINCT CUSTOMER_ID) AS CUSTOMERS
      FROM ${MR_TABLE}
      WHERE CAL_MONTH_START_DATE >= '${yr}-01-01' AND CAL_MONTH_START_DATE < '${yr + 1}-01-01'
      GROUP BY CAL_MONTH_START_DATE
      ORDER BY CAL_MONTH_START_DATE
    `);

    const byMonth = {};
    for (const r of rows) {
      const m = (r.MONTH_STR || '').substring(0, 7);
      byMonth[m] = {
        revenue: Math.round(r.TOTAL_REV || 0),
        paid: Math.round(r.PAID_REV || 0),
        unpaid: Math.round(r.UNPAID_REV || 0),
        customers: r.CUSTOMERS || 0,
      };
    }
    console.log(`[Snowflake] Revenue paid: ${Object.keys(byMonth).length} months`);
    return byMonth;
  }

  // ── OKR: YoY revenue comparison (current year vs prior year, same months) ──
  async function fetchYoYRevenue(asOfDate) {
    const ref = asOfDate ? new Date(asOfDate + 'T12:00:00') : new Date();
    const curYear = ref.getFullYear();
    const prevYear = curYear - 1;
    const curMonth = ref.getMonth() + 1; // 1-based
    console.log(`[Snowflake] Fetching YoY revenue: ${prevYear} vs ${curYear}, months 1-${curMonth}...`);
    const rows = await query(`
      SELECT YEAR(CAL_MONTH_START_DATE) AS YR,
             ROUND(SUM(REVENUE_AMOUNT_EUR)) AS TOTAL_REV,
             ROUND(SUM(PAID_REVENUE_AMOUNT_EUR)) AS PAID_REV,
             COUNT(DISTINCT CUSTOMER_ID) AS CUSTOMERS
      FROM ${MR_TABLE}
      WHERE (
              (YEAR(CAL_MONTH_START_DATE) = ${curYear} AND MONTH(CAL_MONTH_START_DATE) <= ${curMonth})
           OR (YEAR(CAL_MONTH_START_DATE) = ${prevYear} AND MONTH(CAL_MONTH_START_DATE) <= ${curMonth})
            )
      GROUP BY YEAR(CAL_MONTH_START_DATE)
      ORDER BY YR
    `);
    const result = { currentYear: curYear, priorYear: prevYear, throughMonth: curMonth };
    for (const r of rows) {
      if (r.YR === prevYear) {
        result.priorYearRev = Math.round(r.TOTAL_REV || 0);
        result.priorYearPaid = Math.round(r.PAID_REV || 0);
        result.priorYearCustomers = r.CUSTOMERS || 0;
      } else if (r.YR === curYear) {
        result.currentYearRev = Math.round(r.TOTAL_REV || 0);
        result.currentYearPaid = Math.round(r.PAID_REV || 0);
        result.currentYearCustomers = r.CUSTOMERS || 0;
      }
    }
    console.log(`[Snowflake] YoY revenue: prior=${result.priorYearRev || 0}, current=${result.currentYearRev || 0}`);
    return result;
  }

  // ── Revenue drilldown — per-customer breakdown for a month ──
  async function fetchRevenueBreakdown(month, unpaidOnly = false) {
    console.log(`[Snowflake] Fetching revenue breakdown for ${month}${unpaidOnly ? ' (unpaid only)' : ''}...`);
    const startDate = `${month}-01`;
    const havingClause = unpaidOnly ? 'HAVING SUM(r.UNPAID_REVENUE_AMOUNT_EUR) > 0' : '';
    const orderCol = unpaidOnly ? 'SUM(r.UNPAID_REVENUE_AMOUNT_EUR)' : 'SUM(r.REVENUE_AMOUNT_EUR)';
    let rows = [];
    try {
      rows = await query(`
        SELECT r.OPPORTUNITY_NAME AS CUST_NAME,
               ROUND(SUM(r.REVENUE_AMOUNT_EUR)) AS REV_EUR,
               ROUND(SUM(r.PAID_REVENUE_AMOUNT_EUR)) AS PAID_EUR,
               ROUND(SUM(r.UNPAID_REVENUE_AMOUNT_EUR)) AS UNPAID_EUR,
               MAX(r.CUSTOMER_STATUS) AS STATUS
        FROM ${MR_TABLE} r
        WHERE r.CAL_MONTH_START_DATE = TO_DATE('${startDate}')
          AND r.REVENUE_AMOUNT_EUR > 0
        GROUP BY r.OPPORTUNITY_NAME
        ${havingClause}
        ORDER BY ${orderCol} DESC
        LIMIT 100
      `);
    } catch (e) {
      // No raw-table fallback anymore — the old FCT_MONTHLY_REVENUE base table is retired.
      console.log(`[Snowflake] Revenue breakdown query failed: ${e.message}`);
    }
    console.log(`[Snowflake] Revenue breakdown: ${rows.length} rows for ${month}${unpaidOnly ? ' (unpaid)' : ''}`);
    return rows.map(r => ({
      customer: r.CUST_NAME || r.CUSTOMER_ID || '-',
      revenue: Math.round(r.REV_EUR || 0),
      paid: Math.round(r.PAID_EUR || 0),
      unpaid: Math.round(r.UNPAID_EUR || 0),
      status: r.STATUS,
    }));
  }

  // ── Won opportunities detail by year (new clients or upgrades) ──
  async function fetchWonOpportunitiesDetail(year, type) {
    console.log(`[Snowflake] Fetching won opportunities detail: year=${year}, type=${type}`);
    const isNew = type === 'new';
    const filter = isNew
      ? 'o.IS_OPPORTUNITY_FIRST_WON = TRUE'
      : '(o.IS_UPGRADE_DEAL = TRUE OR o.IS_PRICE_UPDATE = TRUE)';
    const rows = await query(`
      WITH won_opps AS (
        SELECT CUSTOMER_ID, CLOSED_WON_DATE, ROUND(OPPORTUNITY_AMOUNT) AS AMT,
               LAG(ROUND(OPPORTUNITY_AMOUNT)) OVER (PARTITION BY CUSTOMER_ID ORDER BY CLOSED_WON_DATE) AS PREV_AMOUNT
        FROM ${T_DIM_OPPORTUNITY}
        WHERE IS_OPPORTUNITY_WON = TRUE
      )
      SELECT o.OPPORTUNITY_NAME AS OPP_NAME,
             o.CUSTOMER_ID,
             ROUND(o.OPPORTUNITY_AMOUNT) AS AMOUNT,
             o.CLOSED_WON_DATE,
             o.SRC_CREATE_AT AS CREATED_DATE,
             o.OPPORTUNITY_STAGE AS STAGE,
             o.OPPORTUNITY_OWNER_NAME AS OWNER,
             DATEDIFF('day', o.SRC_CREATE_AT, o.CLOSED_WON_DATE) AS DAYS_TO_CLOSE,
             o.IS_UPGRADE_DEAL,
             o.IS_PRICE_UPDATE,
             w.PREV_AMOUNT
      FROM ${T_DIM_OPPORTUNITY} o
      LEFT JOIN won_opps w ON w.CUSTOMER_ID = o.CUSTOMER_ID AND w.CLOSED_WON_DATE = o.CLOSED_WON_DATE AND w.AMT = ROUND(o.OPPORTUNITY_AMOUNT)
      WHERE o.IS_OPPORTUNITY_WON = TRUE
        AND ${filter}
        AND EXTRACT(YEAR FROM o.CLOSED_WON_DATE) = ${parseInt(year)}
      ORDER BY o.CLOSED_WON_DATE DESC
    `);
    console.log(`[Snowflake] Won opportunities detail: ${rows.length} rows for ${year} (${type})`);
    return rows.map(r => ({
      name: r.OPP_NAME || '-',
      customer: r.CUSTOMER_ID || '-',
      amount: r.AMOUNT || 0,
      prevAmount: r.PREV_AMOUNT || null,
      closedDate: r.CLOSED_WON_DATE ? r.CLOSED_WON_DATE.toISOString().substring(0, 10) : '-',
      createdDate: r.CREATED_DATE ? r.CREATED_DATE.toISOString().substring(0, 10) : '-',
      daysToClose: r.DAYS_TO_CLOSE || 0,
      owner: r.OWNER || '-',
      isUpgrade: r.IS_UPGRADE_DEAL || false,
      isPriceUpdate: r.IS_PRICE_UPDATE || false,
    }));
  }

  // ── Churn analysis — yearly churn rate, lost revenue, monthly impact ──
  // Uses DIM_CUSTOMER.CHURN_DATE as authoritative source + actual revenue before churn
  async function fetchChurnAnalysis() {
    console.log('[Snowflake] Fetching churn analysis...');
    const rows = await query(`
      WITH last_months AS (
        SELECT YEAR(CAL_MONTH_START_DATE) AS yr, MAX(CAL_MONTH_START_DATE) AS last_month
        FROM ${T_FCT_CUSTOMER_MONTHLY}
        WHERE DATE_STATUS = 'actual'
        GROUP BY YEAR(CAL_MONTH_START_DATE)
      ),
      yearly_totals AS (
        SELECT lm.yr,
               COUNT(DISTINCT CASE WHEN m.CAL_MONTH_START_DATE = lm.last_month AND m.IS_ACTIVE_CUSTOMER_CNT = 1 THEN m.CUSTOMER_ID END) AS total_customers,
               ROUND(SUM(m.REVENUE)) AS total_revenue,
               COUNT(DISTINCT m.CAL_MONTH_START_DATE) AS months_count
        FROM last_months lm
        JOIN ${T_FCT_CUSTOMER_MONTHLY} m ON YEAR(m.CAL_MONTH_START_DATE) = lm.yr AND m.DATE_STATUS = 'actual'
        GROUP BY lm.yr
      ),
      churned AS (
        SELECT CUSTOMER_ID, CHURN_DATE
        FROM ${T_DIM_CUSTOMER}
        WHERE CHURN_DATE IS NOT NULL AND IS_TEST = FALSE
      ),
      churn_rev AS (
        SELECT YEAR(c.CHURN_DATE) AS churn_year,
               COUNT(DISTINCT c.CUSTOMER_ID) AS churned_clients,
               ROUND(SUM(CASE WHEN m.CAL_MONTH_START_DATE >= DATEADD(month, -1, c.CHURN_DATE) THEN m.REVENUE ELSE 0 END)) AS lost_monthly_rev,
               ROUND(SUM(m.REVENUE)) AS lost_annual_rev
        FROM churned c
        JOIN ${T_FCT_CUSTOMER_MONTHLY} m ON m.CUSTOMER_ID = c.CUSTOMER_ID
          AND m.CAL_MONTH_START_DATE >= DATEADD(month, -12, c.CHURN_DATE)
          AND m.CAL_MONTH_START_DATE < c.CHURN_DATE
          AND m.DATE_STATUS = 'actual'
          AND m.REVENUE > 0
        GROUP BY YEAR(c.CHURN_DATE)
      )
      SELECT t.yr, t.total_customers, t.total_revenue, t.months_count,
             NVL(cr.churned_clients, 0) AS churned_clients,
             NVL(cr.lost_annual_rev, 0) AS lost_rev,
             NVL(cr.lost_monthly_rev, 0) AS lost_monthly
      FROM yearly_totals t
      LEFT JOIN churn_rev cr ON t.yr = cr.churn_year
      WHERE t.yr >= 2020
      ORDER BY t.yr
    `);
    console.log(`[Snowflake] Churn analysis: ${rows.length} years`);
    // Also compute 6-month rolling average of monthly churn impact
    let recentMonthlyAvg = 0;
    try {
      const recent = await query(`
        WITH churned AS (
          SELECT c.CUSTOMER_ID, c.CHURN_DATE
          FROM ${T_DIM_CUSTOMER} c
          WHERE c.CHURN_DATE IS NOT NULL AND c.IS_TEST = FALSE
            AND c.CHURN_DATE >= DATEADD(month, -6, CURRENT_DATE())
            AND c.CHURN_DATE < CURRENT_DATE()
        )
        SELECT COUNT(DISTINCT c.CUSTOMER_ID) AS churned_count,
               ROUND(SUM(CASE WHEN m.CAL_MONTH_START_DATE >= DATEADD(month, -1, c.CHURN_DATE) THEN m.REVENUE ELSE 0 END)) AS lost_monthly_rev
        FROM churned c
        LEFT JOIN ${T_FCT_CUSTOMER_MONTHLY} m ON m.CUSTOMER_ID = c.CUSTOMER_ID
          AND m.CAL_MONTH_START_DATE >= DATEADD(month, -12, c.CHURN_DATE)
          AND m.CAL_MONTH_START_DATE < c.CHURN_DATE
          AND m.DATE_STATUS = 'actual'
          AND m.REVENUE > 0
      `);
      if (recent.length > 0 && recent[0].LOST_MONTHLY_REV > 0) {
        recentMonthlyAvg = Math.round(recent[0].LOST_MONTHLY_REV / 6);
      }
      console.log(`[Snowflake] 6-month churn avg: €${recentMonthlyAvg}/mo (${recent[0]?.CHURNED_COUNT || 0} clients)`);
    } catch (e) { console.error('[Snowflake] 6m churn avg failed:', e.message); }
    return {
      yearly: rows.map(r => ({
        year: r.YR,
        totalCustomers: r.TOTAL_CUSTOMERS,
        totalRevenue: Math.round(r.TOTAL_REVENUE || 0),
        churnedClients: r.CHURNED_CLIENTS || 0,
        lostRevenue: Math.round(r.LOST_REV || 0),
        lostMonthly: Math.round(r.LOST_MONTHLY || 0),
        churnPct: r.TOTAL_REVENUE > 0 ? Math.round((r.LOST_REV || 0) / r.TOTAL_REVENUE * 1000) / 10 : 0,
        clientChurnPct: (r.TOTAL_CUSTOMERS + (r.CHURNED_CLIENTS || 0)) > 0 ? Math.round((r.CHURNED_CLIENTS || 0) / (r.TOTAL_CUSTOMERS + (r.CHURNED_CLIENTS || 0)) * 1000) / 10 : 0,
        monthlyImpact: Math.round(r.LOST_MONTHLY || 0),
        monthsCount: r.MONTHS_COUNT || 12,
      })),
      recentMonthlyAvg,
    };
  }

  // ── Churn drilldown — individual churned customers for a year ──
  async function fetchChurnDrilldown(year) {
    console.log(`[Snowflake] Fetching churn drilldown for ${year}...`);
    const rows = await query(`
      WITH churned AS (
        SELECT d.CUSTOMER_ID, d.CUSTOMER_NAME, d.CHURN_DATE, d.CUSTOMER_STATUS,
               d.TIER, d.CUSTOMER_REGION, d.SERVICES, d.SALES_ACCOUNT_OWNER
        FROM ${T_DIM_CUSTOMER} d
        WHERE d.CHURN_DATE IS NOT NULL AND d.IS_TEST = FALSE
          AND YEAR(d.CHURN_DATE) = ${parseInt(year)}
      )
      SELECT c.CUSTOMER_NAME, c.CHURN_DATE, c.TIER, c.CUSTOMER_REGION,
             c.SERVICES, c.SALES_ACCOUNT_OWNER,
             ROUND(SUM(CASE WHEN m.CAL_MONTH_START_DATE >= DATEADD(month, -1, c.CHURN_DATE) THEN m.REVENUE ELSE 0 END)) AS last_month_rev,
             ROUND(SUM(m.REVENUE)) AS total_12m_rev,
             COUNT(DISTINCT m.CAL_MONTH_START_DATE) AS months_active
      FROM churned c
      LEFT JOIN ${T_FCT_CUSTOMER_MONTHLY} m ON m.CUSTOMER_ID = c.CUSTOMER_ID
        AND m.CAL_MONTH_START_DATE >= DATEADD(month, -12, c.CHURN_DATE)
        AND m.CAL_MONTH_START_DATE < c.CHURN_DATE
        AND m.DATE_STATUS = 'actual'
        AND m.REVENUE > 0
      GROUP BY c.CUSTOMER_NAME, c.CHURN_DATE, c.TIER, c.CUSTOMER_REGION, c.SERVICES, c.SALES_ACCOUNT_OWNER
      ORDER BY total_12m_rev DESC
    `);
    console.log(`[Snowflake] Churn drilldown: ${rows.length} customers for ${year}`);
    return rows.map(r => ({
      name: r.CUSTOMER_NAME || '-',
      churnDate: r.CHURN_DATE ? r.CHURN_DATE.toISOString().substring(0, 10) : '-',
      tier: r.TIER || '-',
      region: r.CUSTOMER_REGION || '-',
      services: r.SERVICES || '-',
      owner: r.SALES_ACCOUNT_OWNER || '-',
      lastMonthRev: Math.round(r.LAST_MONTH_REV || 0),
      total12mRev: Math.round(r.TOTAL_12M_REV || 0),
      monthsActive: r.MONTHS_ACTIVE || 0,
      avgMonthlyRev: r.MONTHS_ACTIVE > 0 ? Math.round((r.TOTAL_12M_REV || 0) / r.MONTHS_ACTIVE) : 0,
    }));
  }

  // ── ARR/MRR: snapshot for closed months + live FCT_OPPORTUNITY__MONTHLY for current month ──
  async function fetchCurrentARR() {
    console.log('[Snowflake] Fetching current ARR/MRR (snapshot + live current month)...');

    // Live current-month MRR + client count from opportunities (refreshed daily). Computed up front
    // so it can both override a stale snapshot AND stand in when the snapshot table is empty.
    let liveMrr = 0, liveMonthYM = '', liveCustomers = 0;
    try {
      const liveRows = await query(`
        SELECT TO_VARCHAR(f.CAL_MONTH_START_DATE,'YYYY-MM') AS MONTH,
               ROUND(SUM(f.OPPORTUNITY_MRR)) AS MRR_TOTAL,
               COUNT(DISTINCT CASE WHEN f.OPPORTUNITY_MRR > 0 THEN f.OPPORTUNITY_ID END) AS CUSTOMERS
        FROM ${T_FCT_OPPORTUNITY_MONTHLY} f
        JOIN ${T_DIM_OPPORTUNITY} d ON f.OPPORTUNITY_ID = d.OPPORTUNITY_ID
        WHERE f.CAL_MONTH_START_DATE = DATE_TRUNC('MONTH', CURRENT_DATE())
          AND d.CURRENCY = 'EUR'
        GROUP BY 1
      `);
      liveMrr = Math.round(liveRows[0]?.MRR_TOTAL || 0);
      liveMonthYM = liveRows[0]?.MONTH || '';
      liveCustomers = Math.round(liveRows[0]?.CUSTOMERS || 0);
    } catch (e) {
      console.warn('[Snowflake] Live MRR query failed:', e.message);
    }
    const liveMonthLabel = liveMonthYM ? new Date(liveMonthYM + '-01T12:00:00').toLocaleString('en-US', { month: 'short', year: '2-digit' }) : '';
    const today = new Date().toISOString().substring(0, 10);

    const rows = await query(`
      SELECT NAME, ROUND(MRR) AS MRR, TOTAL_CUSTOMERS, ROUND(AVG_PER_CUSTOMER) AS AVG_PER_CUSTOMER,
             SNAPSHOT_DATE::VARCHAR AS SNAP_DATE
      FROM ${T_FCT_MRR_Q_SNAPSHOT}
      WHERE CURRENCY_ISO_CODE = 'EUR' AND SRC_IS_DELETED = FALSE
      ORDER BY SNAPSHOT_DATE DESC NULLS LAST, SRC_UPDATE_AT DESC
      LIMIT 6
    `);

    if (!rows.length) {
      // Snapshot table empty — fall back to the live opportunity MRR when available.
      if (liveMrr > 0) {
        console.log(`[Snowflake] ARR: snapshot empty, using LIVE €${(liveMrr * 12 / 1e6).toFixed(1)}M (${liveMonthLabel})`);
        return { mrr: liveMrr, arr: liveMrr * 12, customers: liveCustomers, avgPerCustomer: liveCustomers ? Math.round(liveMrr / liveCustomers) : 0, month: liveMonthLabel, snapDate: today, history: [], liveMonth: liveMonthLabel, liveDate: today };
      }
      console.log('[Snowflake] ARR: snapshot empty and no live opportunity MRR — returning zeros');
      return { mrr: 0, arr: 0, customers: 0, month: '', avgPerCustomer: 0, history: [] };
    }
    const latest = rows[0];
    const snapMrr = Math.round(latest.MRR || 0);
    const customers = Math.round(latest.TOTAL_CUSTOMERS || 0);
    const avgPerCustomer = Math.round(latest.AVG_PER_CUSTOMER || 0);
    const month = (latest.NAME || '').trim();
    const snapDate = (latest.SNAP_DATE || '').substring(0, 10);

    const history = rows.map(r => ({
      name: (r.NAME || '').trim(),
      snapDate: (r.SNAP_DATE || '').substring(0, 10),
      mrr: Math.round(r.MRR || 0),
      arr: Math.round(r.MRR || 0) * 12,
      customers: Math.round(r.TOTAL_CUSTOMERS || 0),
      avgPerCustomer: Math.round(r.AVG_PER_CUSTOMER || 0),
    })).reverse();

    // Headline current-month MRR override when the live month is newer than the snapshot.
    let mrr = snapMrr;
    let liveMonth = '';
    let liveDate = '';
    const snapMonthYM = snapDate ? snapDate.substring(0, 7) : '';
    if (liveMrr > 0 && liveMonthYM && liveMonthYM > snapMonthYM) {
      mrr = liveMrr;
      liveMonth = liveMonthLabel;
      liveDate = today;
    }

    const arr = mrr * 12;
    console.log(`[Snowflake] ARR: €${(arr / 1e6).toFixed(1)}M (MRR: €${(mrr / 1000).toFixed(0)}K, headline=${liveMonth || month}${liveMonth ? ' LIVE' : ''}, snapshot=${month})`);
    return { mrr, arr, customers, avgPerCustomer, month, snapDate, history, liveMonth, liveDate };
  }

  // ── Full expense export for data comparison (all line items) ──
  async function fetchExpenseExport(year) {
    const yr = year || 2026;
    console.log(`[Snowflake] Fetching full expense export for ${yr}...`);
    const rows = await query(`
      SELECT TO_CHAR(e.CAL_MONTH_START_DATE, 'YYYY-MM') AS MONTH,
             e.SOURCE,
             g.PARENT_GL_ACCOUNT_NAME AS COST_CENTER,
             d.DEPARTMENT_NAME AS DEPARTMENT,
             d.GROUP_NAME AS GRP,
             g.GL_ACCOUNT_NUMBER AS ACCOUNT_NUMBER,
             g.GL_ACCOUNT_NAME AS ACCOUNT_NAME,
             g.IS_PAYROLL,
             g.GL_ACCOUNT_TYPE AS ACCOUNT_TYPE,
             ROUND(e.AMOUNT_EUR, 2) AS AMOUNT_EUR,
             ROUND(e.AMOUNT_ILS, 2) AS AMOUNT_ILS,
             e.MEMO,
             e.CAL_MONTH_START_DATE AS TRANSACTION_DATE
      FROM ${T_FCT_EXPENSE} e
      JOIN ${T_DIM_GL_ACCOUNT} g ON e.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      LEFT JOIN ${T_DIM_DEPARTMENT} d ON e.DEPARTMENT_ID = d.DEPARTMENT_ID AND d.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      WHERE e.SUBSIDIARY_ID = 3
        AND YEAR(e.CAL_MONTH_START_DATE) = ${yr}
      ORDER BY e.CAL_MONTH_START_DATE, d.DEPARTMENT_NAME, g.GL_ACCOUNT_NUMBER
    `);
    console.log(`[Snowflake] Expense export: ${rows.length} rows for ${yr}`);
    return rows.map(r => ({
      month: r.MONTH,
      source: r.SOURCE || '',
      costCenter: r.COST_CENTER || '',
      department: r.DEPARTMENT || 'Unassigned',
      group: r.GRP || '',
      accountNumber: r.ACCOUNT_NUMBER || '',
      accountName: r.ACCOUNT_NAME || '',
      isPayroll: r.IS_PAYROLL || false,
      accountType: r.ACCOUNT_TYPE || '',
      amountEUR: r.AMOUNT_EUR || 0,
      amountILS: r.AMOUNT_ILS || 0,
      memo: r.MEMO || '',
      transactionDate: r.TRANSACTION_DATE ? String(r.TRANSACTION_DATE).substring(0, 10) : '',
    }));
  }

  // ── Salary actuals by department (for "Last Actual" projection mode) ──
  // Excludes one-time/irregular accounts so the projection base is stable month-to-month.
  // 760015 (Recuperation) is annual — paid once, in July 2026 (EUR 134,540). Left in, it would
  // ride the last-actual basis into every projected month (~EUR 672K over Aug-Dec). Closed months
  // are unaffected: their salary comes from the NS 76xxx GL feed, which keeps the real payment.
  async function fetchSalaryActualsByDept(year) {
    const yr = year || 2026;
    console.log(`[Snowflake] Fetching salary actuals by dept for ${yr}...`);
    const rows = await query(`
      SELECT d.DEPARTMENT_NAME AS DEPT,
             DATE_TRUNC('month', e.CAL_MONTH_START_DATE)::VARCHAR AS MONTH_STR,
             ROUND(SUM(e.AMOUNT_EUR)) AS AMOUNT_EUR,
             ROUND(SUM(e.AMOUNT_ILS)) AS AMOUNT_ILS
      FROM ${T_FCT_EXPENSE} e
      JOIN ${T_DIM_GL_ACCOUNT} g ON e.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      LEFT JOIN ${T_DIM_DEPARTMENT} d ON e.DEPARTMENT_ID = d.DEPARTMENT_ID AND d.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      WHERE e.SUBSIDIARY_ID = 3
        AND e.SOURCE = 'netsuite'
        AND g.IS_PAYROLL = TRUE
        AND g.GL_ACCOUNT_NUMBER NOT IN ('760015', '760017', '760019', '760023', '760029', '760030')
        AND e.CAL_MONTH_START_DATE >= '${yr}-01-01'
        AND e.CAL_MONTH_START_DATE <= '${yr}-12-31'
      GROUP BY d.DEPARTMENT_NAME, DATE_TRUNC('month', e.CAL_MONTH_START_DATE)::VARCHAR
      ORDER BY MONTH_STR, DEPT
    `);

    // The current calendar month is still in progress — payroll for it is only
    // partially posted, so it must NOT be picked as the "last actual" projection
    // basis (doing so collapses the whole forward projection). Only fully closed
    // past months qualify; the current month is surfaced as "CURRENT" elsewhere.
    const now = new Date();
    const currentMonth = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}`;

    const byMonth = {};
    const monthTotals = {};
    for (const r of rows) {
      const m = (r.MONTH_STR || '').substring(0, 7);
      if (!byMonth[m]) byMonth[m] = {};
      const dept = r.DEPT || 'Unassigned';
      const eur = Math.round(r.AMOUNT_EUR || 0);
      byMonth[m][dept] = { eur, ils: Math.round(r.AMOUNT_ILS || 0) };
      monthTotals[m] = (monthTotals[m] || 0) + eur;
    }

    // Pick the "last actual" basis = the latest CLOSED month (< current) whose payroll total is
    // MATERIAL. FCT_EXPENSE can lag: a just-closed month is sometimes present with only a token
    // amount posted (e.g. ~€300 vs the real ~€2.4M). Choosing that half-loaded month collapses the
    // whole forward projection to ~€0, so require a month to be at least half the largest month
    // before it can be the basis. Self-heals to the newest month as the mart fills in.
    const maxTotal = Math.max(0, ...Object.values(monthTotals));
    const material = maxTotal * 0.5;
    let lastActualMonth = '';
    for (const m of Object.keys(monthTotals)) {
      if (m < currentMonth && monthTotals[m] >= material && m > lastActualMonth) lastActualMonth = m;
    }
    // Fallback: if nothing cleared the bar (e.g. every month is partially loaded), keep the latest
    // present closed month so there's still a basis (the engine has its own zero-basis guard too).
    if (!lastActualMonth) {
      for (const m of Object.keys(byMonth)) { if (m < currentMonth && m > lastActualMonth) lastActualMonth = m; }
    }

    console.log(`[Snowflake] Salary actuals by dept: ${Object.keys(byMonth).length} months, last=${lastActualMonth} (basis total EUR ${Math.round(monthTotals[lastActualMonth] || 0).toLocaleString()}; current month ${currentMonth} excluded as partial)`);
    return { byMonth, lastActualMonth };
  }

  // ── Payroll by GL account and month (scripts/salary-projection.cjs --reconcile) ──
  // Every 76xxxx account (the P&L "Payroll" line), LSports only, booked from NetSuite, Jan fromYear through
  // Dec toYear. Plain AMOUNT_EUR / AMOUNT_ILS (the _CC columns undercount actuals). The Salary Projection
  // page reads NetSuite instead: FCT_EXPENSE misses 760017 and 760019; the reconcile shows when it catches
  // up. Returns [{ month: 'YYYY-MM', acct, name, eur, ils }].
  async function fetchPayrollByAccount(fromYear, toYear) {
    const from = parseInt(fromYear);
    const to = parseInt(toYear);
    if (!(from >= 2000 && to >= from && to <= 2100)) throw new Error('fetchPayrollByAccount: invalid years');
    console.log(`[Snowflake] Fetching payroll by account ${from}–${to}...`);
    const rows = await query(`
      SELECT TO_VARCHAR(DATE_TRUNC('month', e.CAL_MONTH_START_DATE), 'YYYY-MM') AS M,
             g.GL_ACCOUNT_NUMBER AS ACCT,
             MAX(g.GL_ACCOUNT_NAME) AS NAME,
             SUM(e.AMOUNT_EUR) AS EUR,
             SUM(e.AMOUNT_ILS) AS ILS
      FROM ${T_FCT_EXPENSE} e
      JOIN ${T_DIM_GL_ACCOUNT} g ON e.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      WHERE e.SUBSIDIARY_ID = 3
        AND e.SOURCE = 'netsuite'
        AND g.GL_ACCOUNT_NUMBER LIKE '76%'
        AND e.CAL_MONTH_START_DATE >= '${from}-01-01'
        AND e.CAL_MONTH_START_DATE < '${to + 1}-01-01'
      GROUP BY 1, 2
      ORDER BY 1, 2
    `);
    return rows.map(r => ({
      month: String(r.M || ''),
      acct: String(r.ACCT || ''),
      name: String(r.NAME || ''),
      eur: Number(r.EUR) || 0,
      ils: Number(r.ILS) || 0,
    }));
  }

  // ── Vendor expenses yearly grid: months × GL account (accrual lens via FCT_EXPENSE) ──
  // Mirrors fetchVendorBreakdown's account filter so the cross-check is apples-to-apples.
  async function fetchVendorsYearlyGrid(year, subsidiaryId) {
    const yr = parseInt(year) || new Date().getFullYear();
    const sub = parseInt(subsidiaryId) || 3;
    console.log(`[Snowflake] Fetching vendor yearly grid for ${yr}, sub=${sub}...`);
    const rows = await query(`
      SELECT DATE_TRUNC('month', e.CAL_MONTH_START_DATE)::VARCHAR AS MONTH_STR,
             g.GL_ACCOUNT_NUMBER AS ACCT_NUM,
             g.GL_ACCOUNT_NAME AS ACCT_NAME,
             ROUND(SUM(e.AMOUNT_EUR)) AS AMOUNT_EUR
      FROM ${T_FCT_EXPENSE} e
      JOIN ${T_DIM_GL_ACCOUNT} g ON e.GL_ACCOUNT_ID = g.GL_ACCOUNT_ID AND g.SUBSIDIARY_ID = e.SUBSIDIARY_ID
      WHERE e.SUBSIDIARY_ID = ${sub}
        AND e.SOURCE = 'netsuite'
        AND g.IS_PAYROLL = FALSE
        AND g.GL_ACCOUNT_NUMBER NOT LIKE '800%'
        AND g.GL_ACCOUNT_NUMBER NOT IN ('780502')
        AND g.GL_ACCOUNT_TYPE = 'Expense'
        AND e.CAL_MONTH_START_DATE >= '${yr}-01-01'
        AND e.CAL_MONTH_START_DATE <= '${yr}-12-31'
      GROUP BY DATE_TRUNC('month', e.CAL_MONTH_START_DATE)::VARCHAR, g.GL_ACCOUNT_NUMBER, g.GL_ACCOUNT_NAME
      HAVING ABS(SUM(e.AMOUNT_EUR)) > 10
      ORDER BY MONTH_STR, AMOUNT_EUR DESC
    `);

    const grid = {};
    const accountMap = {};
    const monthSet = new Set();
    for (const r of rows) {
      const acct = r.ACCT_NUM || '';
      const mkey = (r.MONTH_STR || '').substring(0, 7);
      const amt = Math.round(parseFloat(r.AMOUNT_EUR) || 0);
      if (!acct || !mkey) continue;
      monthSet.add(mkey);
      if (!grid[acct]) grid[acct] = {};
      grid[acct][mkey] = (grid[acct][mkey] || 0) + amt;
      if (!accountMap[acct]) accountMap[acct] = { number: acct, name: r.ACCT_NAME || '', total: 0 };
      accountMap[acct].total += amt;
    }
    const months = Array.from(monthSet).sort();
    const accounts = Object.values(accountMap).sort((a, b) => b.total - a.total);
    return { accounts, months, grid };
  }

  // ── Quarterly MRR churn — opportunities marked churned, grouped by churn-month quarter. ──
  // Used by the churn forecast section. 'partial' flags the in-progress quarter.
  async function fetchQuarterlyChurnMRR() {
    console.log('[Snowflake] Fetching quarterly MRR churn...');
    const rows = await query(`
      SELECT
        DATE_TRUNC('year', opportunity_churn_month_start_date)::VARCHAR AS FISCAL_YEAR,
        QUARTER(opportunity_churn_month_start_date) AS QUARTER_NUM,
        DATE_TRUNC('quarter', opportunity_churn_month_start_date)::VARCHAR AS QUARTER_START,
        SUM(opportunity_amount) AS AMOUNT,
        COUNT(*) AS OPPS
      FROM ${T_DIM_OPPORTUNITY}
      WHERE opportunity_churn_month_start_date >= '2025-01-01'
        AND opportunity_churn_month_start_date < DATEADD('quarter', 1, DATE_TRUNC('quarter', CURRENT_DATE()))
        AND is_opportunity_churned = TRUE
      GROUP BY 1, 2, 3
      ORDER BY 3
    `);
    const now = new Date();
    const currentQuarterStart = new Date(now.getFullYear(), Math.floor(now.getMonth() / 3) * 3, 1);
    const currentQuarterStartStr = `${currentQuarterStart.getFullYear()}-${String(currentQuarterStart.getMonth() + 1).padStart(2, '0')}-01`;
    return rows.map(r => {
      const qs = (r.QUARTER_START || '').substring(0, 10);
      const year = (r.FISCAL_YEAR || '').substring(0, 4);
      const qn = parseInt(r.QUARTER_NUM) || 0;
      return {
        fy: `FY${year}`,
        q: `Q${qn} ${year}`,
        qs,
        amount: Math.round(parseFloat(r.AMOUNT) || 0),
        opps: parseInt(r.OPPS) || 0,
        partial: qs === currentQuarterStartStr,
      };
    });
  }

  return {
    query,
    testConnection,
    fetchBudgetByCategory,
    fetchPnlBudgetExtras,
    fetchActualExpenses,
    fetchRevenueProjection,
    fetchMonthlyActualsSplit,
    fetchVendorBreakdown,
    fetchVendorsYearlyGrid,
    fetchSalaryBreakdown: fetchSalaryBreakdown,
    fetchBudgetCategoryDetail,
    fetchBudgetOverrides,
    fetchSalaryBudget,
    fetchRevenueBudget,
    fetchFinanceBudget,
    fetchSalaryBudgetBreakdown,
    fetchMonthlyRevenuePaid,
    fetchRevenueBreakdown,
    fetchOpenPipeline,
    fetchPipelineMethodology,
    fetchConversionAnalysis,
    fetchWonOpportunitiesDetail,
    fetchHeadcountEvents,
    fetchHeadcountByDepartment,
    fetchHeadcountLeverDetail,
    fetchChurnAnalysis,
    fetchChurnDrilldown,
    fetchQuarterlyChurnMRR,
    fetchYoYRevenue,
    fetchCurrentARR,
    fetchExpenseExport,
    fetchSalaryActualsByDept,
    fetchPayrollByAccount,
    fetchPayrollOverrides,
    fetchPayrollChanges,
    fetchHeadcountPlan,
    fetchMonthlyHCImpact,
    getConnection,
  };
}

// ── Write client — lands user-owned dashboard data into RAW.LANDING_FINANCE ──
// Kept ENTIRELY separate from createSnowflakeClient: that client is read-only by
// design (it blocks every non-SELECT). This one opens its own connection under
// the LOADER_FINANCE role and is the only place writes are allowed. It reuses the
// same JWT key/account/user; role, warehouse, db, schema and table are env-driven.
//
// Writes are OFF unless SNOWFLAKE_LANDING_WRITE is '1'/'true', so deploying this
// code is inert until the role/grants are confirmed and the flag is flipped.
function createSnowflakeWriteClient(env) {
  if (!(env.SNOWFLAKE_LANDING_WRITE === '1' || env.SNOWFLAKE_LANDING_WRITE === 'true')) {
    return null; // write-back disabled
  }
  const account = env.SNOWFLAKE_ACCOUNT;
  const username = env.SNOWFLAKE_USER;
  const warehouse = env.SNOWFLAKE_WRITE_WAREHOUSE || env.SNOWFLAKE_WAREHOUSE;
  const privateKeyPath = env.SNOWFLAKE_PRIVATE_KEY_PATH;
  const role = env.SNOWFLAKE_WRITE_ROLE || 'LOADER_FINANCE';
  const database = env.SNOWFLAKE_LANDING_DB || 'RAW';
  const schema = env.SNOWFLAKE_LANDING_SCHEMA || 'LANDING_FINANCE';
  const table = (env.SNOWFLAKE_LANDING_TABLE || 'BANK_DASHBOARD_BUDGET_TARGETS').replace(/[^A-Za-z0-9_]/g, '');
  const fqtn = `${database}.${schema}.${table}`;

  if (!account || !username || !privateKeyPath) {
    console.warn('[Snowflake][write] Missing config — SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, or SNOWFLAKE_PRIVATE_KEY_PATH');
    return null;
  }
  let privateKey;
  try {
    privateKey = fs.readFileSync(privateKeyPath, 'utf-8').trim();
  } catch (e) {
    console.error(`[Snowflake][write] Failed to read private key from ${privateKeyPath}:`, e.message);
    return null;
  }

  let connection = null;
  async function getConnection() {
    if (connection && connection.isUp()) return connection;
    return new Promise((resolve, reject) => {
      const conn = snowflake.createConnection({
        account, username, authenticator: 'SNOWFLAKE_JWT', privateKey,
        warehouse, role, database, schema, application: 'BankDashboardLoader',
      });
      conn.connect((err, c) => {
        if (err) { console.error('[Snowflake][write] Connection failed:', err.message); reject(err); }
        else { console.log(`[Snowflake][write] Connected as role ${role} → ${database}.${schema}`); connection = c; resolve(c); }
      });
    });
  }
  async function exec(sqlText, binds) {
    const conn = await getConnection();
    return new Promise((resolve, reject) => {
      conn.execute({ sqlText, binds, complete: (err, _stmt, rows) => (err ? reject(err) : resolve(rows || [])) });
    });
  }

  // Serialize writes: this client reuses ONE Snowflake connection, so two
  // overlapping syncs (double-click, or two users) would interleave statements
  // and Snowflake cancels one ("transaction was committed, SQL execution
  // canceled"). Chaining keeps each OVERWRITE start-to-finish on its own.
  let writeChain = Promise.resolve();

  async function doWriteLanding(rows) {
    await exec(`
      CREATE TABLE IF NOT EXISTS ${fqtn} (
        FISCAL_YEAR                 NUMBER,
        SUBSIDIARY_ID               NUMBER,
        DEPARTMENT                  STRING,
        LOCATION                    STRING,
        CURRENCY                    STRING,
        ACCOUNT_NUMBER              STRING,
        ACCOUNT_NAME                STRING,
        NETSUITE_INTERNAL_NUMBER    NUMBER,
        CATEGORY                    STRING,
        SOURCE_AMOUNT_ILS           FLOAT,
        USER_OVERRIDE_AMOUNT_ILS    FLOAT,
        USER_OVERRIDE_PCT           FLOAT,
        ANNUAL_BUDGET_TARGET_AMOUNT FLOAT,
        MONTHLY_SOURCE_ILS          STRING,
        USER_EDITED_BY              STRING,
        USER_EDITED_AT              STRING,
        SOURCE_SYNCED_AT            STRING,
        SRC_UPDATED_AT              TIMESTAMP_NTZ,
        SOURCE_AMOUNT_EUR           FLOAT,
        MONTHLY_SOURCE_EUR          STRING
      )
    `);
    // Idempotent: add the EUR columns to a table created before EUR support
    // (CREATE TABLE IF NOT EXISTS won't alter an existing table).
    await exec(`ALTER TABLE ${fqtn} ADD COLUMN IF NOT EXISTS SOURCE_AMOUNT_EUR FLOAT`);
    await exec(`ALTER TABLE ${fqtn} ADD COLUMN IF NOT EXISTS MONTHLY_SOURCE_EUR STRING`);

    // No rows → leave the table unchanged. We do a per-year REPLACE below, so an empty batch has
    // no year to target; a whole-table TRUNCATE here would wipe every already-landed year.
    if (!rows.length) {
      console.warn(`[Snowflake][write] no rows to land — ${fqtn} left unchanged`);
      return { table: fqtn, rowCount: 0 };
    }

    const cols = [
      'FISCAL_YEAR', 'SUBSIDIARY_ID', 'DEPARTMENT', 'LOCATION', 'CURRENCY',
      'ACCOUNT_NUMBER', 'ACCOUNT_NAME', 'NETSUITE_INTERNAL_NUMBER', 'CATEGORY',
      'SOURCE_AMOUNT_ILS', 'USER_OVERRIDE_AMOUNT_ILS', 'USER_OVERRIDE_PCT',
      'ANNUAL_BUDGET_TARGET_AMOUNT', 'MONTHLY_SOURCE_ILS', 'USER_EDITED_BY',
      'USER_EDITED_AT', 'SOURCE_SYNCED_AT', 'SRC_UPDATED_AT',
      'SOURCE_AMOUNT_EUR', 'MONTHLY_SOURCE_EUR',
    ];
    const placeholders = `(${cols.map(() => '?').join(',')})`;
    const binds = rows.map((r) => [
      r.FISCAL_YEAR, r.SUBSIDIARY_ID, r.DEPARTMENT, r.LOCATION, r.CURRENCY,
      r.ACCOUNT_NUMBER, r.ACCOUNT_NAME, r.NETSUITE_INTERNAL_NUMBER, r.CATEGORY,
      r.SOURCE_AMOUNT_ILS, r.USER_OVERRIDE_AMOUNT_ILS, r.USER_OVERRIDE_PCT,
      r.ANNUAL_BUDGET_TARGET_AMOUNT, r.MONTHLY_SOURCE_ILS, r.USER_EDITED_BY,
      r.USER_EDITED_AT, r.SOURCE_SYNCED_AT,
      // src_updated_at = when the source row last changed (edit time, else sync time)
      r.USER_EDITED_AT || r.SOURCE_SYNCED_AT || null,
      r.SOURCE_AMOUNT_EUR != null ? r.SOURCE_AMOUNT_EUR : null,
      r.MONTHLY_SOURCE_EUR != null ? r.MONTHLY_SOURCE_EUR : null,
    ]);

    // Per-(FISCAL_YEAR × SUBSIDIARY_ID) REPLACE — NOT a whole-table overwrite. Each Sync lands one
    // year's rows; the old `INSERT OVERWRITE` replaced the ENTIRE table, so syncing 2027 wiped the
    // already-landed 2026. Delete only the (year, subsidiary) scopes present in this batch, then
    // insert them, inside one transaction so readers never see a half-written table and other
    // years already in the table survive. (A full-table batch — e.g. the standalone script that
    // lands all years at once — simply deletes+reinserts every year it carries: same net result.)
    const scopeKeys = [...new Set(rows.map((r) => `${Number(r.FISCAL_YEAR)}|${Number(r.SUBSIDIARY_ID)}`))];
    await exec('BEGIN');
    try {
      for (const key of scopeKeys) {
        const [fy, sub] = key.split('|').map(Number);
        await exec(`DELETE FROM ${fqtn} WHERE FISCAL_YEAR = ? AND SUBSIDIARY_ID = ?`, [fy, sub]);
      }
      await exec(`INSERT INTO ${fqtn} (${cols.join(',')}) VALUES ${placeholders}`, binds);
      await exec('COMMIT');
    } catch (e) {
      try { await exec('ROLLBACK'); } catch (_) { /* best-effort */ }
      throw e;
    }
    return { table: fqtn, rowCount: binds.length, scopes: scopeKeys };
  }

  function writeBudgetTargetsLanding(rows) {
    const run = writeChain.then(() => doWriteLanding(rows), () => doWriteLanding(rows));
    writeChain = run.catch(() => {}); // keep the chain alive even if this write fails
    return run;
  }

  return { getConnection, exec, writeBudgetTargetsLanding, fqtn };
}

// Table names for queries written outside this file (server/cash-projection-breakdown.cjs), so they
// read exactly the tables the functions above read.
const SF_TABLES = Object.freeze({
  FCT_EXPENSE: T_FCT_EXPENSE,
  FCT_BUDGET: T_FCT_BUDGET,
  DIM_GL_ACCOUNT: T_DIM_GL_ACCOUNT,
  DIM_DEPARTMENT: T_DIM_DEPARTMENT,
  FCT_CUSTOMER_MONTHLY: T_FCT_CUSTOMER_MONTHLY,
  DIM_CUSTOMER: T_DIM_CUSTOMER,
  DIM_EMPLOYEE: T_DIM_EMPLOYEE,
  DIM_OPPORTUNITY: T_DIM_OPPORTUNITY,
  MONTHLY_REVENUE: MR_TABLE,
});

module.exports = { createSnowflakeClient, createSnowflakeWriteClient, assemblePipelineMethodology, pipelineStageWeight, PIPELINE_STAGE_WEIGHTS, PIPELINE_FALLBACK_FACTOR, SF_TABLES };
