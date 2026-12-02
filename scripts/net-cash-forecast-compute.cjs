#!/usr/bin/env node
/**
 * Server-side cashflow-forecast recompute (no browser)
 * ───────────────────────────────────────────────────────────────────────────
 * Reproduces, in Node, exactly what the dashboard's `fetchData` does: it gathers
 * every input the forecast engine needs (NetSuite + Snowflake, via the same
 * client methods the dev/prod API routes call), loads the "Exit plan June26"
 * scenario knobs, forces Revenue: Pipeline + Salary: Last-Actual (the persist
 * basis), then runs the SHARED engine (src/forecast/forecast-core.mjs — the same
 * module the browser runs) and writes the December after-savings closing to
 *   data/net-cash-forecast.json
 * so scripts/net-cash-snapshot.cjs can push it to Snowflake at 23:00.
 *
 * This replaces the headless-browser refresh: the number is recomputed from
 * fresh data with zero human access, and — because it runs the identical engine
 * with the identical inputs the browser builds — it cannot diverge from the
 * on-screen forecast (assuming the same data + scenario).
 *
 * Scope: LSports (subsidiary 3), the current calendar year. Several NetSuite
 * methods (fetchBankBalance / fetchMonthlyRevaluation / fetchCurrencyDefenseBudget /
 * fetchSalaryData …) derive their own current-year ranges, and the Snowflake SQL
 * hardcodes SUBSIDIARY_ID=3 — matching the dashboard for the live current-year run.
 *
 * Scenario source (knobs like dept salary cuts, vendor cuts, currency-defense %):
 *   1. NET_CASH_SCENARIO_FILE   — a JSON file holding one ScenarioData (or {data}/record). Test override.
 *   2. Postgres user_scenarios  — the PRODUCTION store (via psql + DATABASE_URL from .env); read live
 *                                 each run so plan edits reflect immediately. NET_CASH_SCENARIO_OWNER
 *                                 pins the owner email if two scenarios share a name.
 *   3. NET_CASH_SCENARIOS_PATH / data/scenarios.json — scenarios-array file fallbacks (dev).
 *   Name from NET_CASH_SCENARIO_NAME (default "Exit plan June26"). If none is
 *   found the job runs the BASE plan (no adjustments) and says so loudly — the
 *   number will be too high because the savings are missing.
 *
 * Flags
 * ─────
 *   --dry-run              compute + print the 12 rows and the Dec closing; do NOT write the file.
 *   --dump-inputs[=path]   write the gathered inputs to JSON (default data/net-cash-inputs.json)
 *                          so it can be diffed against the browser's ?fccapture=1 window.__fcInputs.
 *   --year=YYYY            override the year (default = current). NOTE: current-year-locked NS
 *                          methods mean a non-current year will NOT be accurate — a guard warns.
 *   --scenario=NAME        override the scenario name to match.
 *
 * Exit codes: 0 = computed (and written unless --dry-run); 1 = fatal error.
 *
 * Also a module: server/cash-projection.cjs (the New Bank Dashboard's /api/cash-projection)
 * requires this file for gatherInputs / scenarioKnobs / loadScenarioDataAsync so both run the
 * exact same input assembly. main() only runs when this file is executed directly.
 */

const fs = require('fs');
const path = require('path');
const { pathToFileURL } = require('url');

try { require('dotenv').config({ path: path.resolve(__dirname, '..', '.env') }); } catch { /* env may already be exported */ }

// The NetSuite/Snowflake client factories are required inside main(): module callers pass
// their own clients into gatherInputs(), so requiring this file stays dependency-free.

const REPO_ROOT = path.resolve(__dirname, '..');
const SUBSIDIARY = parseInt(process.env.NET_CASH_SUBSIDIARY || '3', 10) || 3; // 3 = LSports
const ILS_REVAL_RATE = 3.59; // matches App.tsx cashflowForecast (ilsRevalRate)

// ── args ─────────────────────────────────────────────────────────────────
function parseArgs(argv) {
  const a = { dryRun: false, dumpInputs: null, year: null, scenario: null };
  for (const arg of argv.slice(2)) {
    if (arg === '--dry-run') a.dryRun = true;
    else if (arg === '--dump-inputs') a.dumpInputs = path.resolve(REPO_ROOT, 'data', 'net-cash-inputs.json');
    else if (arg.startsWith('--dump-inputs=')) a.dumpInputs = path.resolve(arg.slice('--dump-inputs='.length));
    else if (arg.startsWith('--year=')) a.year = parseInt(arg.slice('--year='.length), 10) || null;
    else if (arg.startsWith('--scenario=')) a.scenario = arg.slice('--scenario='.length);
  }
  return a;
}

// ── helpers ────────────────────────────────────────────────────────────────
const pad2 = (n) => String(n).padStart(2, '0');
const mkeys = (year) => Array.from({ length: 12 }, (_, i) => `${year}-${pad2(i + 1)}`);
const sumField = (rows, field) => (rows || []).reduce((s, r) => s + (Number(r[field]) || 0), 0);
const fmtEur = (v) => `€${Math.round(Number(v) || 0).toLocaleString('en-US')}`;

// Run a fetch, log a one-line summary, and never throw — a failed feed defaults
// (the engine treats missing inputs as empty, exactly like the dashboard's safe()).
async function tryFetch(label, fn, fallback) {
  try {
    const v = await fn();
    const n = Array.isArray(v) ? v.length
      : (v && typeof v === 'object' ? Object.keys(v.byMonth || v).length : v);
    console.log(`[compute]   ✓ ${label} (${Array.isArray(v) ? n + ' rows' : (typeof v === 'object' ? n + ' keys' : n)})`);
    return v;
  } catch (e) {
    console.warn(`[compute]   ✗ ${label} FAILED: ${e && e.message ? e.message : e} — using default`);
    return typeof fallback === 'function' ? fallback() : fallback;
  }
}

// Concurrency-limited map — runs `worker` over `items` with at most `limit` in
// flight. Used to throttle NetSuite so a burst of SuiteQL calls doesn't trip its
// per-integration concurrency governor (HTTP 429).
async function mapLimit(items, limit, worker) {
  const results = new Array(items.length);
  let next = 0;
  async function run() {
    while (next < items.length) {
      const idx = next++;
      results[idx] = await worker(items[idx], idx);
    }
  }
  await Promise.all(Array.from({ length: Math.max(1, Math.min(limit, items.length)) }, run));
  return results;
}

// ── scenario loading ─────────────────────────────────────────────────────
// Load the ScenarioData straight from Postgres (user_scenarios.data) — the production
// store the dashboard persists to. Uses psql with the backend's DATABASE_URL (already in
// the shared .env), so there's no new npm dependency and the plan is read LIVE each run
// (edits reflect in the next figure). Matches by name; NET_CASH_SCENARIO_OWNER pins the
// owner email if two scenarios share a name. Returns null if psql/DATABASE_URL is missing
// or no row matches (caller falls through to the file sources).

// psql invocation shared by the sync loader (nightly) and the async one (in-process API callers).
// Returns null when no connection string is configured.
function scenarioPsqlQuery(scenarioName) {
  const conn = process.env.NET_CASH_DATABASE_URL || process.env.DATABASE_URL;
  if (!conn) return null;
  const owner = process.env.NET_CASH_SCENARIO_OWNER;
  // Embed name/owner as escaped SQL literals — psql's :'var' interpolation is NOT applied to
  // -c commands on all versions (it errors "syntax error at or near :"). Values are config /
  // defaults (not web input); single quotes are doubled to stay injection-safe.
  const lit = (s) => `'${String(s).replace(/'/g, "''")}'`;
  let sql = `SELECT data::text FROM user_scenarios WHERE name = ${lit(scenarioName)} AND COALESCE(company, 'lsports') = 'lsports'`;
  if (owner) sql += ` AND LOWER(TRIM(user_email)) = LOWER(TRIM(${lit(owner)}))`;
  sql += ' ORDER BY updated_at DESC LIMIT 1';
  return { owner, args: ['-d', conn, '-X', '-t', '-A', '-v', 'ON_ERROR_STOP=1', '-c', sql] };
}
const PSQL_OPTS = { encoding: 'utf-8', timeout: 20000, maxBuffer: 10 * 1024 * 1024 };

function scenarioFromPsqlOutput(stdout, scenarioName, owner) {
  const out = String(stdout || '').trim();
  if (!out) { console.warn(`[compute] Postgres: no scenario named "${scenarioName}" in user_scenarios.`); return null; }
  return { data: JSON.parse(out), source: `Postgres user_scenarios (name="${scenarioName}"${owner ? `, owner=${owner}` : ''})` };
}

function warnPsqlFailure(e) {
  // NEVER log the connection string (it carries the DB password) — redact any URI, keep the DB error.
  const raw = (e && e.stderr) ? String(e.stderr) : (e && e.message ? String(e.message) : String(e));
  const detail = raw.replace(/postgres(?:ql)?:\/\/[^\s'"]+/gi, 'postgresql://<redacted>').trim().split('\n')[0];
  console.warn(`[compute] Postgres scenario load failed: ${detail}`);
}

function loadScenarioFromPostgres(scenarioName) {
  const q = scenarioPsqlQuery(scenarioName);
  if (!q) return null;
  try {
    const { execFileSync } = require('child_process');
    return scenarioFromPsqlOutput(execFileSync('psql', q.args, PSQL_OPTS), scenarioName, q.owner);
  } catch (e) {
    warnPsqlFailure(e);
    return null;
  }
}

// Same as loadScenarioFromPostgres, without blocking the event loop (an in-process API server
// must not freeze for up to the 20s psql timeout).
function loadScenarioFromPostgresAsync(scenarioName) {
  const q = scenarioPsqlQuery(scenarioName);
  if (!q) return Promise.resolve(null);
  const { execFile } = require('child_process');
  return new Promise((resolve) => {
    execFile('psql', q.args, PSQL_OPTS, (err, stdout, stderr) => {
      if (err) {
        if (!err.stderr && stderr) err.stderr = stderr;
        warnPsqlFailure(err);
        resolve(null);
        return;
      }
      try { resolve(scenarioFromPsqlOutput(stdout, scenarioName, q.owner)); }
      catch (e) { warnPsqlFailure(e); resolve(null); }
    });
  });
}

// 1. explicit single-scenario file (test override).
function loadScenarioFromSingleFile() {
  const single = process.env.NET_CASH_SCENARIO_FILE;
  if (!single) return null;
  try {
    const raw = JSON.parse(fs.readFileSync(path.resolve(single), 'utf-8'));
    return { data: raw.data || raw, source: `NET_CASH_SCENARIO_FILE (${single})` }; // {data} record or bare ScenarioData
  } catch (e) {
    console.warn(`[compute] NET_CASH_SCENARIO_FILE unreadable: ${e.message}`);
    return null;
  }
}

// 3. scenarios array file: explicit NET_CASH_SCENARIOS_PATH, else the dev default. Last tier, so it
// also returns the "base plan" sentinel when nothing matched.
function loadScenarioFromScenariosFile(scenarioName) {
  const arrPathEnv = process.env.NET_CASH_SCENARIOS_PATH;
  const arrPath = arrPathEnv ? path.resolve(arrPathEnv) : path.resolve(REPO_ROOT, 'data', 'scenarios.json');
  try {
    const arr = JSON.parse(fs.readFileSync(arrPath, 'utf-8'));
    const list = Array.isArray(arr) ? arr : (Array.isArray(arr.data) ? arr.data : []);
    const rec = list.find((s) => s && s.name === scenarioName);
    if (rec && rec.data) return { data: rec.data, source: `${arrPath} (name="${scenarioName}")` };
    console.warn(`[compute] scenario "${scenarioName}" not found in ${arrPath} (${list.length} scenarios).`);
  } catch (e) {
    if (arrPathEnv) console.warn(`[compute] scenarios file unreadable (${arrPath}): ${e.message}`);
  }
  return { data: {}, source: 'NONE — base plan, no adjustments (forecast will be too high)' };
}

function loadScenarioData(scenarioName) {
  const single = loadScenarioFromSingleFile();
  if (single) return single;
  // 2. Postgres — the production store the dashboard writes to (primary prod source).
  const pg = loadScenarioFromPostgres(scenarioName);
  if (pg && pg.data && Object.keys(pg.data).length) return pg;
  return loadScenarioFromScenariosFile(scenarioName);
}

async function loadScenarioDataAsync(scenarioName) {
  const single = loadScenarioFromSingleFile();
  if (single) return single;
  const pg = await loadScenarioFromPostgresAsync(scenarioName);
  if (pg && pg.data && Object.keys(pg.data).length) return pg;
  return loadScenarioFromScenariosFile(scenarioName);
}

// Mirror applyScenarioData (App.tsx): maps reset to {} when omitted; the
// toggles + currencyDefensePct + fxRateByYear fall back to the UI defaults. We then
// FORCE pipeline + lastActual (the persist basis the dashboard writes from).
//
// The month-INDEX-keyed maps (salary %, collections %, pipeline %, currency-defense %)
// are read from the YEAR-SCOPED bucket (sd.adjustmentsByYear[year]) so knobs authored on
// a projection-year view (e.g. "December ×150%" set while planning FY2027) can never leak
// into this compute's (current-year) figures. Legacy scenarios without buckets keep the
// old behavior: flat maps apply to the compute year.
function scenarioKnobs(sd, year) {
  const aby = sd.adjustmentsByYear;
  const bucket = aby ? (aby[String(year)] || aby[year] || {}) : null;
  const idx = (k) => (bucket ? bucket[k] : sd[k]) || {};
  console.log(`[compute] adjustment source: ${bucket ? `year-scoped bucket for ${year}` : 'legacy flat maps (applied to compute year)'}`);
  return {
    salaryAdjPctByMonth: idx('salaryAdjPctByMonth'),
    collPctByMonth: idx('collPctByMonth'),
    salaryDeptAdj: sd.salaryDeptAdj || {},
    vendorCatAdj: sd.vendorCatAdj || {},
    vendorDetailAdj: sd.vendorDetailAdj || {},
    pipelineMinProb: sd.pipelineMinProb ?? 100,
    currencyDefensePct: sd.currencyDefensePct !== undefined ? sd.currencyDefensePct : 30,
    currencyDefensePctByMonth: idx('currencyDefensePctByMonth'),
    salaryManualILS: sd.salaryManualILS || {},
    pipelineAdjPctByMonth: idx('pipelineAdjPctByMonth'),
    churnOverride: sd.churnOverride || {},
    fxRateByYear: sd.fxRateByYear || {},
    // Forced basis (persist gate): the nightly figure is always Pipeline + Last-Actual.
    revenueMethodology: 'pipeline',
    salaryProjectionMode: 'lastActual',
  };
}

// ── budget overrides: the budget sheet's manual adjustments ──────────────────
// Merged exactly as the vite/prod handlers do. Salary budget: the payroll accounts' overrides
// (vite.config.ts:1016-1029). Category budget: the overrides outside the Payroll category
// (vite.config.ts:414-433). Each adjustment sits in its P&L month (`month`). Merges into the objects
// it is given; `applied` records the change each adjustment made, for toCashMonths().
function applyBudgetOverrides({ salaryBudget, categoryBudget, overrides, payrollAccounts, year }) {
  const sfSalaryBudget = salaryBudget || {};
  const sfSalaryOverrides = [];
  const applied = [];
  for (const ov of overrides || []) {
    if (!payrollAccounts.has(ov.account)) continue;
    const mKey = ov.month;
    if (!mKey || mKey < `${year}-01`) continue;
    if (!sfSalaryBudget[mKey]) sfSalaryBudget[mKey] = { eur: 0, ils: 0 };
    const oldVal = sfSalaryBudget[mKey].eur;
    if (ov.mode === 'Override') sfSalaryBudget[mKey].eur = ov.amountEUR;
    else sfSalaryBudget[mKey].eur += ov.amountEUR;
    sfSalaryOverrides.push({ ...ov, mKey, oldVal, newVal: sfSalaryBudget[mKey].eur });
    applied.push({ ov, kind: 'salary', mKey, delta: sfSalaryBudget[mKey].eur - oldVal });
  }
  const sfBudget = categoryBudget || { byMonth: {}, totalByMonth: {} };
  if (!sfBudget.byMonth) sfBudget.byMonth = {};
  if (!sfBudget.totalByMonth) sfBudget.totalByMonth = {};
  for (const ov of overrides || []) {
    const mKey = ov.month;
    const category = ov.category || `Acct ${(ov.account || '').substring(0, 3)}`;
    if (!mKey || mKey < `${year}-01`) continue;
    if (category === 'Payroll') continue;
    if (!sfBudget.byMonth[mKey]) sfBudget.byMonth[mKey] = {};
    if (!sfBudget.totalByMonth[mKey]) sfBudget.totalByMonth[mKey] = { eur: 0, ils: 0 };
    const oldVal = sfBudget.byMonth[mKey][category] || 0;
    if (ov.mode === 'Override') { sfBudget.byMonth[mKey][category] = ov.amountEUR; sfBudget.totalByMonth[mKey].eur += (ov.amountEUR - oldVal); }
    else { sfBudget.byMonth[mKey][category] = oldVal + ov.amountEUR; sfBudget.totalByMonth[mKey].eur += ov.amountEUR; }
    applied.push({ ov, kind: 'category', category, mKey, delta: sfBudget.byMonth[mKey][category] - oldVal });
  }
  return { sfSalaryBudget, sfSalaryOverrides, sfBudget, applied };
}

// The New Bank Dashboard's copy of the merged inputs: each adjustment's change moves from its P&L month to
// its cash month (`cashMonth`, FCT_EXPENSE.CASH_MONTH_START_DATE), which differs only when the budget sheet
// gives the adjustment a cash-flow offset. Only the adjustment moves, never the budget under it, so the
// total over the months is unchanged: an Override moves as the change it made (new − old), an Increment as
// its amount. An adjustment whose P&L month is before the year stays out, as in the merge. Works on copies:
// the merged objects are shared with the P&L Projection. Returns { inputs, moves }.
function toCashMonths({ sfSalaryBudget, sfSalaryOverrides, sfBudget, applied }) {
  const copy = (x) => JSON.parse(JSON.stringify(x));
  const salary = copy(sfSalaryBudget);
  const budget = copy(sfBudget);
  const moves = [];
  for (const a of applied) {
    const to = a.ov.cashMonth;
    if (!to || to === a.mKey || !a.delta) continue;
    if (a.kind === 'salary') {
      salary[a.mKey].eur -= a.delta;
      if (!salary[to]) salary[to] = { eur: 0, ils: 0 };
      salary[to].eur += a.delta;
    } else {
      budget.byMonth[a.mKey][a.category] -= a.delta;
      budget.totalByMonth[a.mKey].eur -= a.delta;
      if (!budget.byMonth[to]) budget.byMonth[to] = {};
      if (!budget.totalByMonth[to]) budget.totalByMonth[to] = { eur: 0, ils: 0 };
      budget.byMonth[to][a.category] = (budget.byMonth[to][a.category] || 0) + a.delta;
      budget.totalByMonth[to].eur += a.delta;
    }
    moves.push({ kind: a.kind, account: a.ov.account, mode: a.ov.mode, from: a.mKey, to, eur: a.delta });
  }
  // In lastActual mode the engine adds each salary override's own change in the month it carries.
  const overrides = sfSalaryOverrides.map((o) => ({ ...o, mKey: o.cashMonth && o.cashMonth !== o.mKey ? o.cashMonth : o.mKey }));
  return { inputs: { sfSalaryBudget: salary, sfSalaryOverrides: overrides, sfBudget: budget }, moves };
}

// ── gather every data input server-side (mirrors App.tsx fetchData) ──────────
async function gatherInputs(ns, sf, year) {
  console.log(`[compute] Gathering inputs for LSports (sub ${SUBSIDIARY}), year ${year}…`);

  // Salary actuals by dept — also the SOLE source of lastActualSalaryMonth.
  const salActDept = await tryFetch('sf.fetchSalaryActualsByDept', () => sf.fetchSalaryActualsByDept(year), { byMonth: {}, lastActualMonth: '' });
  const salaryActualsByDept = salActDept.byMonth || {};
  const lastActualSalaryMonth = salActDept.lastActualMonth || '';

  // Budget overrides (used by BOTH the salary-budget and category-budget merges).
  const overrides = await tryFetch('sf.fetchBudgetOverrides', () => sf.fetchBudgetOverrides(), []);
  let payrollAccounts = new Set();
  try {
    const rows = await sf.query(`SELECT DISTINCT GL_ACCOUNT_NUMBER FROM DL_PRODUCTION.CONSUMER_HUB__FINANCE.DIM_GL_ACCOUNT__FINANCE WHERE IS_PAYROLL = TRUE AND SUBSIDIARY_ID = 3`);
    payrollAccounts = new Set((rows || []).map((r) => r.GL_ACCOUNT_NUMBER));
  } catch (e) { console.warn(`[compute]   ! payroll-accounts query failed: ${e.message}`); }

  // Fire the feeds concurrently, but THROTTLE NetSuite. Firing every NS SuiteQL at
  // once trips NetSuite's per-integration concurrency governor (HTTP 429 "Concurrent
  // request limit exceeded") — a storm that wide the retry can't clear, so feeds like
  // the bank balance drop out and the run turns non-deterministic. Cap NS to a small
  // pool (NET_CASH_NS_CONCURRENCY, default 3); Snowflake takes full parallelism fine.
  const NS_CONCURRENCY = parseInt(process.env.NET_CASH_NS_CONCURRENCY || '3', 10) || 3;
  const nsTasks = [
    ['ns.fetchSalaryData', () => ns.fetchSalaryData(), []],
    ['ns.fetchVendorBills', () => ns.fetchVendorBills(), []],
    ['ns.fetchVendorActuals', () => ns.fetchVendorActuals(), []],
    ['ns.fetchVendorPaymentHistory', () => ns.fetchVendorPaymentHistory(), []],
    ['ns.fetchPaymentsByCategory', () => ns.fetchPaymentsByCategory(), { byMonth: {}, categories: [] }],
    ['ns.fetchPaidVendorsYearly', () => ns.fetchPaidVendorsYearly(year), { accounts: [], months: [], grid: {} }],
    ['ns.fetchMonthlyRevaluation', () => ns.fetchMonthlyRevaluation(), { byMonth: {}, preYear: { eur: 0, ils: 0 } }],
    ['ns.fetchCurrencyDefenseBudget', () => ns.fetchCurrencyDefenseBudget(), {}],
    ['ns.fetchBankBalance', () => ns.fetchBankBalance(), { primary: null, local: null }],
    ['ns.fetchBankAccountListAsOf(yearStart)', () => ns.fetchBankAccountListAsOf(`${year - 1}-12-31`), []],
    ['ns.fetchBankAccountListAsOf(prevMonthEnd)', () => ns.fetchBankAccountListAsOf(prevMonthEndDate()), []],
    ['ns.fetchBankClassifiedYearly', () => ns.fetchBankClassifiedYearly(year), { byMonth: {} }],
    ['collections (income-credits SQL)', () => fetchCollections(ns, year), {}],
    ['ns.fetchRevenueActuals', () => ns.fetchRevenueActuals(), []],
    ['ns.fetchCustomerCashReceipts', () => ns.fetchCustomerCashReceipts(), {}],
    ['ns.fetchDividendDistributions', () => ns.fetchDividendDistributions(year), { byMonth: {}, total: {} }],
  ];
  const sfTasks = [
    ['sf.fetchMonthlyActualsSplit', () => sf.fetchMonthlyActualsSplit(), {}],
    ['sf.fetchSalaryBudget', () => sf.fetchSalaryBudget(year), {}],
    ['sf.fetchBudgetByCategory', () => sf.fetchBudgetByCategory(year), { byMonth: {}, totalByMonth: {}, financeBudget: {} }],
    ['sf.fetchRevenueProjection', () => sf.fetchRevenueProjection(year), { budget: {}, actuals: {}, targets: {} }],
    ['sf.fetchMonthlyRevenuePaid', () => sf.fetchMonthlyRevenuePaid(year), {}],
    ['sf.fetchOpenPipeline', () => sf.fetchOpenPipeline(year), []],
    ['sf.fetchConversionAnalysis', () => sf.fetchConversionAnalysis(), { yearly: [] }],
    ['sf.fetchPipelineMethodology', () => sf.fetchPipelineMethodology(year), { byMonth: {} }],
    ['sf.fetchChurnAnalysis', () => sf.fetchChurnAnalysis(), { yearly: [], recentMonthlyAvg: 0 }],
    ['sf.fetchQuarterlyChurnMRR', () => sf.fetchQuarterlyChurnMRR(), []],
  ];
  console.log(`[compute] fetching ${nsTasks.length} NetSuite feeds (≤${NS_CONCURRENCY} concurrent) + ${sfTasks.length} Snowflake feeds…`);
  const [nsResults, sfResults] = await Promise.all([
    mapLimit(nsTasks, NS_CONCURRENCY, ([label, fn, fb]) => tryFetch(label, fn, fb)),
    Promise.all(sfTasks.map(([label, fn, fb]) => tryFetch(label, fn, fb))),
  ]);
  const [
    salaryData, vendorBills, vendorActuals, vendorHistory, expenseCategories, paidVendorsRaw,
    monthlyReval, sfFinanceBudget, bankBal, ysAccts, pmAccts, bankClassifiedRaw, collections,
    revenueActuals, customerReceipts, dividendRaw,
  ] = nsResults;
  const [
    sfActualsSplit, salBudgetBase, sfBudgetBase, sfRevenue, sfRevenuePaid, sfPipeline,
    sfConversion, pipelineMethodology, churnAnalysis, sfChurnQuarterly,
  ] = sfResults;

  // Dependent: cumulative headcount impact needs lastActualSalaryMonth.
  const monthlyHCImpact = await tryFetch('sf.fetchMonthlyHCImpact', () => sf.fetchMonthlyHCImpact(year, lastActualSalaryMonth), {});

  // ── Apply the two budget-override merges exactly as the vite/prod handlers do ──
  // On each adjustment's P&L month, as the Bank Dashboard and the nightly figure. The New Bank Dashboard
  // takes the cash-month copy instead (cashMonth below); the P&L Projection keeps these.
  const merged = applyBudgetOverrides({ salaryBudget: salBudgetBase, categoryBudget: sfBudgetBase, overrides, payrollAccounts, year });
  const { sfSalaryBudget, sfSalaryOverrides, sfBudget } = merged;
  const cashMonth = toCashMonths(merged);
  if (cashMonth.moves.length) {
    console.log(`[compute]   → ${cashMonth.moves.length} budget adjustment(s) have a different cash month (New Bank Dashboard only)`);
  }

  // nsPaidVendors: sum the grid into byMonth (App.tsx:2790-2795); seed fallback for LSports/2026.
  let nsPaidVendors = { byMonth: {}, grid: paidVendorsRaw.grid || {}, accounts: paidVendorsRaw.accounts || [] };
  for (const m of paidVendorsRaw.months || []) {
    nsPaidVendors.byMonth[m] = (paidVendorsRaw.accounts || []).reduce((s, a) => s + ((paidVendorsRaw.grid?.[a.number]?.[m]) || 0), 0);
  }
  if (Object.keys(nsPaidVendors.byMonth).length === 0) {
    try {
      const seed = require('../src/seeds/paid-vendors-lsports-2026.json');
      if (seed.byMonth) nsPaidVendors = { byMonth: seed.byMonth, grid: seed.grid || {}, accounts: seed.accounts || [] };
      else if (seed.grid && seed.accounts && seed.months) {
        const bm = {}; for (const m of seed.months) bm[m] = seed.accounts.reduce((s, a) => s + ((seed.grid?.[a.number]?.[m]) || 0), 0);
        nsPaidVendors = { byMonth: bm, grid: seed.grid, accounts: seed.accounts };
      }
      console.log('[compute]   → nsPaidVendors: live empty, used bundled 2026 seed');
    } catch { /* no seed */ }
  }

  // nsBankClassified: live yearly, else the committed LSports 2026 seed (App.tsx:2777-2783).
  let nsBankClassified = { byMonth: {} };
  if (bankClassifiedRaw && bankClassifiedRaw.byMonth && Object.keys(bankClassifiedRaw.byMonth).length) {
    nsBankClassified = { byMonth: bankClassifiedRaw.byMonth };
  } else {
    try { const seed = require('../src/seeds/bank-classified-lsports-2026.json'); nsBankClassified = { byMonth: seed.byMonth || {} }; console.log('[compute]   → nsBankClassified: live empty, used bundled 2026 seed'); }
    catch { /* no seed */ }
  }

  // dividendExclusions: strip the shareholder dividend distribution out of Vendors/Other
  // so the operating closing rises by that amount (screen == server — the engine applies
  // the same exclusion the dashboard does). Amounts only; no payee names.
  const dividendExclusions = { byMonth: (dividendRaw && dividendRaw.byMonth) || {} };
  const divTot = Object.values(dividendExclusions.byMonth).reduce((s, d) => s + Math.abs((d.distributionEUR || 0) + (d.whtEUR || 0)), 0);
  if (divTot) console.log(`[compute]   → dividendExclusions: €${Math.round(divTot).toLocaleString()} excluded from operating (closing +€${Math.round(divTot).toLocaleString()})`);

  // salaryDeptBudgets: only needed as the non-lastActual fallback; fetch the breakdown
  // for months carrying a dept adjustment (mirrors App.tsx's lazy per-month fetch).
  const salaryDeptBudgets = {};

  // book / bookLocal (App.tsx:3095-3108 — no asOfDate ⇒ raw primary/local).
  const book = bankBal.primary || null;
  const bookLocal = bankBal.local || null;
  const yearStartBalance = ysAccts.length ? { eur: sumField(ysAccts, 'primaryBalance'), ils: sumField(ysAccts, 'localBalance') } : null;
  const prevMonthEndBalance = pmAccts.length ? { eur: sumField(pmAccts, 'primaryBalance'), ils: sumField(pmAccts, 'localBalance') } : null;

  // liveFxRate (App.tsx:3115-3120): ILS/EUR from adjusted balances, clamped; else 3.68.
  const adjEur = (book && (book.adjustedCurrentBalance || book.currentBalance)) || 0;
  const adjIls = (bookLocal && (bookLocal.adjustedCurrentBalance || bookLocal.currentBalance)) || 0;
  let liveFxRate = 3.68;
  if (adjEur > 0 && adjIls > 0) { const r = adjIls / adjEur; if (r > 0.5 && r < 10) liveFxRate = r; }

  return {
    inputs: {
      // data feeds
      salaryData, salaryActualsByDept, salaryDeptBudgets, sfSalaryBudget, sfSalaryOverrides,
      monthlyHCImpact, sfActualsSplit,
      vendorBills, vendorActuals, nsPaidVendors, vendorHistory, sfBudget,
      nsBudget: { byMonth: {} }, // LSports uses SF budget; NS budget stays empty (hasSF branch)
      expenseCategories,
      sfRevenuePaid, actualCollections: collections, sfRevenue, revenueActuals, customerReceipts,
      sfPipeline, sfConversion, pipelineMethodology,
      sfChurnQuarterly, churnData: churnAnalysis.yearly || [], churnMonthlyAvg: churnAnalysis.recentMonthlyAvg || 0,
      monthlyReval, nsBankClassified, sfFinanceBudget, dividendExclusions,
      book, bookLocal, yearStartBalance, prevMonthEndBalance, liveFxRate,
    },
    meta: { lastActualSalaryMonth, overridesApplied: sfSalaryOverrides.length, adjEur, adjIls, cashMonthMoves: cashMonth.moves.length },
    // The New Bank Dashboard's copy of the three override-merged inputs, on the cash month (toCashMonths).
    cashMonth,
  };
}

// Last calendar day of the month BEFORE today, 'YYYY-MM-DD'.
function prevMonthEndDate() {
  const now = new Date();
  const d = new Date(now.getFullYear(), now.getMonth(), 0); // day 0 of current month = last day of prev
  return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())}`;
}

// Collections actuals (income credits, cash-basis) — replicates vite.config.ts:226-267.
async function fetchCollections(ns, year) {
  const byMonth = {};
  try {
    const rows = await ns.suiteqlAll(`
      SELECT TO_CHAR(
               CASE WHEN t.type = 'CustInvc' AND t.status IN ('B','X') THEN t.closedate
                    ELSE t.trandate END,
               'YYYY-MM'
             ) AS mkey,
             SUM(COALESCE(tal.credit, 0)) - SUM(COALESCE(tal.debit, 0)) AS net_revenue
      FROM transactionaccountingline tal
      JOIN transaction t ON tal.transaction = t.id
      JOIN account a ON tal.account = a.id
      WHERE t.subsidiary = ${SUBSIDIARY}
        AND a.accttype = 'Income'
        AND tal.posting = 'T'
        AND tal.accountingbook = 1
        AND (t.type <> 'CustInvc' OR t.status IN ('B','X'))
        AND CASE WHEN t.type = 'CustInvc' AND t.status IN ('B','X') THEN t.closedate
                 ELSE t.trandate END >= TO_DATE('${year}-01-01', 'YYYY-MM-DD')
      GROUP BY TO_CHAR(
               CASE WHEN t.type = 'CustInvc' AND t.status IN ('B','X') THEN t.closedate
                    ELSE t.trandate END,
               'YYYY-MM')
      ORDER BY mkey
    `);
    for (const r of rows) {
      if (r.mkey && parseFloat(r.net_revenue) > 0) byMonth[r.mkey] = Math.round(parseFloat(r.net_revenue));
    }
    return byMonth;
  } catch (e) {
    // Fallback: CustInvc-by-closedate (vite.config.ts:257-266).
    const data = await ns.fetchCollectionData();
    for (const r of data || []) {
      if (r.dateClosed) {
        const p = r.dateClosed.split('/');
        if (p.length === 3) { const m = `${p[2]}-${p[1].padStart(2, '0')}`; byMonth[m] = (byMonth[m] || 0) + (r.amountEUR || 0); }
      }
    }
    return byMonth;
  }
}

// ── main ─────────────────────────────────────────────────────────────────
async function main() {
  const args = parseArgs(process.argv);
  const currentYear = new Date().getFullYear();
  const year = args.year || currentYear;
  const scenarioName = args.scenario || process.env.NET_CASH_SCENARIO_NAME || 'Exit plan June26';

  if (year !== currentYear) {
    console.warn(`[compute] ⚠ year ${year} != current ${currentYear}. Several NetSuite methods are current-year-locked; the number will NOT be accurate for a non-current year.`);
  }

  const { data: scenarioData, source: scenarioSource } = loadScenarioData(scenarioName);
  console.log(`[compute] Scenario: ${scenarioSource}`);

  const { createNetSuiteClient } = require('../netsuite-api.cjs');
  const { createSnowflakeClient } = require('../snowflake-api.cjs');
  const ns = createNetSuiteClient(process.env, SUBSIDIARY);
  const sf = createSnowflakeClient(process.env);

  const t0 = Date.now();
  const { inputs, meta } = await gatherInputs(ns, sf, year);
  console.log(`[compute] Gathered inputs in ${((Date.now() - t0) / 1000).toFixed(1)}s (lastActualSalaryMonth=${meta.lastActualSalaryMonth || 'none'}, salary overrides=${meta.overridesApplied}).`);

  // Merge scenario knobs + fixed run params. Forces Pipeline + Last-Actual.
  Object.assign(inputs, scenarioKnobs(scenarioData, year), {
    activeYear: year,
    currentYear,
    now: new Date(),
    asOfDate: null,
    lastActualSalaryMonth: meta.lastActualSalaryMonth,
    ilsRevalRate: ILS_REVAL_RATE,
  });

  if (!inputs.book) console.warn('[compute] ⚠ no bank balance (book) — opening balance will fall back to year-start/0.');
  if (!inputs.prevMonthEndBalance) console.warn('[compute] ⚠ no prev-month-end balance — current month opening not anchored to NS.');

  // Optional: dump the exact inputs for a golden diff against the browser (?fccapture=1).
  if (args.dumpInputs) {
    const dump = { ...inputs, now: undefined, nowISO: inputs.now.toISOString() };
    fs.mkdirSync(path.dirname(args.dumpInputs), { recursive: true });
    fs.writeFileSync(args.dumpInputs, JSON.stringify(dump, null, 2));
    console.log(`[compute] Wrote gathered inputs → ${args.dumpInputs}`);
  }

  // Run the SHARED engine (same module the browser runs).
  const { computeCashflowForecast } = await import(pathToFileURL(path.join(REPO_ROOT, 'src', 'forecast', 'forecast-core.mjs')).href);
  const rows = computeCashflowForecast(inputs);
  if (!Array.isArray(rows) || rows.length !== 12) {
    console.error(`[compute] engine returned ${rows && rows.length} rows (expected 12) — aborting.`);
    process.exit(1);
  }
  const dec = rows[11];
  const forecastEur = Math.round(dec.closingBalance);
  const forecastIls = Math.round(dec.closingBalanceILS);

  // Flow-forward closing of the last COMPLETED month (the dashboard's "ACTUAL" closing row,
  // e.g. June's €6.9M when running in July) — the model-side twin of the posted-GL month-end
  // balance the 23:00 snapshot reports as TOTAL_BANK_EUR. Pushed to Snowflake alongside it
  // (MODEL_CLOSING_EUR) so both the ledger view and the model view are tracked.
  const nowD = inputs.now;
  const lastDoneIdx = year < nowD.getFullYear() ? 11
    : year === nowD.getFullYear() ? nowD.getMonth() - 1
    : -1;
  const lastDone = lastDoneIdx >= 0 ? rows[lastDoneIdx] : null;
  const modelClosingEur = lastDone ? Math.round(lastDone.closingBalance) : null;
  const modelClosingMonth = lastDone ? lastDone.mKey : null;

  // Report the 12 rows.
  console.log('\n[compute] month      opening        salary      vendors  collections     net       reval       closing');
  for (const r of rows) {
    const p = (n, w) => String(Math.round(Number(n) || 0).toLocaleString()).padStart(w);
    console.log(`[compute] ${r.mKey}  ${p(r.openingBalance, 12)} ${p(r.salary, 11)} ${p(r.vendors, 11)} ${p(r.collections, 12)} ${p(r.net, 10)} ${p(r.revalImpact, 10)} ${p(r.closingBalance, 13)}`);
  }
  console.log(`\n[compute] → December closing (FORECAST_EUR): ${fmtEur(forecastEur)}  (ILS ${forecastIls.toLocaleString()})`);
  if (lastDone) console.log(`[compute] → ${modelClosingMonth} model closing (MODEL_CLOSING_EUR): ${fmtEur(modelClosingEur)}`);
  if (scenarioSource.startsWith('NONE')) {
    console.warn('[compute] ⚠ scenario NOT loaded — this is the BASE plan (no savings). The real Exit-plan number is lower.');
  }

  const record = {
    date: new Date().toISOString().slice(0, 10),
    company: 'lsports',
    scenario: scenarioName,
    totalBankEur: Math.round(meta.adjEur) || 0,
    totalBankIls: Math.round(meta.adjIls) || 0,
    forecastEur,
    forecastIls,
    modelClosingEur,
    modelClosingMonth,
    source: 'server-compute',
    revenueMethodology: 'pipeline',
    salaryProjectionMode: 'lastActual',
    updatedAt: new Date().toISOString(),
  };

  if (args.dryRun) {
    console.log('[compute] --dry-run: not writing data/net-cash-forecast.json. Would write:');
    console.log('[compute]   ' + JSON.stringify(record));
    process.exit(0);
  }

  const outPath = process.env.NET_CASH_SNAPSHOT_PATH
    ? path.resolve(process.env.NET_CASH_SNAPSHOT_PATH)
    : path.resolve(REPO_ROOT, 'data', 'net-cash-forecast.json');
  fs.mkdirSync(path.dirname(outPath), { recursive: true });
  fs.writeFileSync(outPath, JSON.stringify(record, null, 2));
  console.log(`[compute] ✓ Wrote ${outPath} (forecastEur=${forecastEur}). The 23:00 snapshot will push it to Snowflake.`);
  process.exit(0);
}

if (require.main === module) {
  main().catch((e) => { console.error(`[compute] FATAL: ${e && e.stack ? e.stack : e}`); process.exit(1); });
}

module.exports = { gatherInputs, applyBudgetOverrides, toCashMonths, loadScenarioData, loadScenarioDataAsync, scenarioKnobs, ILS_REVAL_RATE, SUBSIDIARY };
