#!/usr/bin/env node
// The finance hub's views hold several companies (December 2026): every fact and dimension carries
// SUBSIDIARY_ID, and DIM_GL_ACCOUNT__FINANCE has one row per account per company (1, 3, 5, 6, 7). A join
// to it on GL_ACCOUNT_ID alone counted each LSports row once per company: 2026's budget read 265.7M EUR
// against 53.9M. These checks read the source and fail on any read that would do that again:
//   - every join to DIM_GL_ACCOUNT__FINANCE or DIM_DEPARTMENT__FINANCE also matches SUBSIDIARY_ID;
//   - every read of FCT_HEADCOUNT_EVENT__FINANCE or DIM_EMPLOYEE__FINANCE is scoped to a company;
//   - the direct reads of DIM_GL_ACCOUNT__FINANCE (payroll accounts) are scoped to a company.
// Exit 0 = all checks passed.
const fs = require('fs');
const path = require('path');

const ROOT = path.resolve(__dirname, '..');
const FILES = [
  'snowflake-api.cjs',
  'server/api-routes.cjs',
  'server/cash-projection-breakdown.cjs',
  'server/metrics.cjs',
  'server/salary-projection.cjs',
  'scripts/net-cash-forecast-compute.cjs',
  'scripts/populate-budget-targets.cjs',
  'docs/parent-backend-budget-targets.ts',
];

let failures = 0;
const fail = (msg) => { failures++; console.error('  ✗ ' + msg); };
const ok = (msg) => console.log('  ✓ ' + msg);

const GL = String.raw`(?:\$\{T_DIM_GL_ACCOUNT\}|\$\{T\.DIM_GL_ACCOUNT\}|[A-Z_.]*DIM_GL_ACCOUNT__FINANCE)`;
const DEP = String.raw`(?:\$\{T_DIM_DEPARTMENT\}|\$\{T\.DIM_DEPARTMENT\}|[A-Z_.]*DIM_DEPARTMENT__FINANCE)`;
const HC = String.raw`(?:\$\{T_FCT_HEADCOUNT_EVENT\}|\$\{T\.FCT_HEADCOUNT_EVENT\}|[A-Z_.]*FCT_HEADCOUNT_EVENT__FINANCE)`;
const EMP = String.raw`(?:\$\{T_DIM_EMPLOYEE\}|\$\{T\.DIM_EMPLOYEE\}|[A-Z_.]*DIM_EMPLOYEE__FINANCE)`;

const lineOf = (src, index) => src.slice(0, index).split('\n').length;

/** The SQL around a match: from it to the end of its template literal, or 1,500 characters. */
function statementAfter(src, index) {
  const end = src.indexOf('`', index);
  return src.slice(index, end === -1 ? index + 1500 : Math.min(end, index + 1500));
}

let joins = 0, scopedReads = 0, directReads = 0;
const bad = { joins: 0, reads: 0, direct: 0 };
for (const rel of FILES) {
  const file = path.join(ROOT, rel);
  if (!fs.existsSync(file)) { fail(`${rel} is missing`); continue; }
  const src = fs.readFileSync(file, 'utf8');

  // Joins: the ON clause, up to the next JOIN/WHERE/GROUP, must name SUBSIDIARY_ID.
  for (const re of [new RegExp(String.raw`JOIN\s+${GL}\s+\w+\s+ON\b`, 'g'), new RegExp(String.raw`JOIN\s+${DEP}\s+\w+\s+ON\b`, 'g')]) {
    for (const m of src.matchAll(re)) {
      joins++;
      const rest = src.slice(m.index + m[0].length, m.index + m[0].length + 400);
      const on = rest.split(/\b(?:LEFT\s+JOIN|JOIN|WHERE|GROUP\s+BY|ORDER\s+BY)\b/i)[0];
      if (!/SUBSIDIARY_ID/.test(on)) bad.joins++, fail(`${rel}:${lineOf(src, m.index)} joins ${m[0].trim()} without SUBSIDIARY_ID`);
    }
  }

  // Headcount events and employees: each read must be scoped to a company.
  for (const re of [new RegExp(String.raw`FROM\s+${HC}`, 'g'), new RegExp(String.raw`(?:FROM|JOIN)\s+${EMP}`, 'g')]) {
    for (const m of src.matchAll(re)) {
      scopedReads++;
      const stmt = statementAfter(src, m.index);
      const joinedOnly = /^JOIN/i.test(m[0]) || /^LEFT/i.test(src.slice(m.index - 5, m.index).trim());
      if (joinedOnly) continue; // a join to employees from a scoped fact
      if (!/SUBSIDIARY_ID\s*=|COMPANY_NAME\s*=/.test(stmt)) bad.reads++, fail(`${rel}:${lineOf(src, m.index)} reads ${m[0].trim()} with no company scope`);
    }
  }

  // Direct reads of the account dimension (the payroll-account lookups).
  for (const m of src.matchAll(new RegExp(String.raw`FROM\s+${GL}(?!\s+\w+\s+(?:LEFT\s+)?JOIN)`, 'g'))) {
    if (/^\s*\/\//.test(src.slice(src.lastIndexOf('\n', m.index) + 1, m.index + 1))) continue; // a comment
    directReads++;
    const stmt = statementAfter(src, m.index);
    if (!/SUBSIDIARY_ID\s*=/.test(stmt)) bad.direct++, fail(`${rel}:${lineOf(src, m.index)} reads ${m[0].trim()} with no company scope`);
  }
}

if (joins < 30) fail(`only ${joins} account/department joins found; the patterns no longer match the code`);
else if (!bad.joins) ok(`${joins} account/department joins match SUBSIDIARY_ID as well as the id`);
if (scopedReads < 10) fail(`only ${scopedReads} headcount/employee reads found; the patterns no longer match the code`);
else if (!bad.reads) ok(`${scopedReads} headcount/employee reads are scoped to a company`);
if (directReads < 4) fail(`only ${directReads} direct account reads found; the patterns no longer match the code`);
else if (!bad.direct) ok(`${directReads} direct reads of the account dimension are scoped to a company`);

// The company map the planned-headcount read uses.
const sfSrc = fs.readFileSync(path.join(ROOT, 'snowflake-api.cjs'), 'utf8');
if (/SUBSIDIARY_OF_COMPANY\s*=\s*\{\s*lsports:\s*3,\s*bringits:\s*7\s*\}/.test(sfSrc)) ok('LSports is company 3 and BringIts 7');
else fail('SUBSIDIARY_OF_COMPANY no longer maps LSports to 3 and BringIts to 7');

if (failures) { console.error(`\n${failures} finance-hub scope check(s) failed`); process.exit(1); }
console.log('\nAll finance-hub scope checks passed.');
