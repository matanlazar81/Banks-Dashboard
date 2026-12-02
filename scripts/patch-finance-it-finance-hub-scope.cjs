#!/usr/bin/env node
// Applies the finance hub's company rule (December 2026) to the finance-it backend's own Snowflake reads,
// the ones this repo cannot change: bankDashboardApi.ts holds the pasted budget-targets block
// (docs/parent-backend-budget-targets.ts) and four payroll-account lookups outside it.
//
// DIM_GL_ACCOUNT__FINANCE has one row per account per company and DIM_DEPARTMENT__FINANCE one row per
// department per company, so a join on the id alone counts each row once per company (2026's LSports
// budget read 265.7M EUR against 53.9M). This adds the company to each such join, and scopes the direct
// account lookups to LSports (3).
//
//   node scripts/patch-finance-it-finance-hub-scope.cjs            # dry run: says what would change
//   node scripts/patch-finance-it-finance-hub-scope.cjs --apply    # writes it, each file backed up to .bak
//
// Then: cd /home/ubuntu/finance-it/backend && npm run build && pm2 restart finance-it-backend
const fs = require('fs');
const path = require('path');

const SRC = process.env.FINANCE_IT_BACKEND_SRC || '/home/ubuntu/finance-it/backend/src';
const APPLY = process.argv.includes('--apply');

const GL = String.raw`(?:\$\{[\w.]*DIM_GL_ACCOUNT\w*\}|[A-Z_.]*DIM_GL_ACCOUNT__FINANCE)`;
const DEP = String.raw`(?:\$\{[\w.]*DIM_DEPARTMENT\w*\}|[A-Z_.]*DIM_DEPARTMENT__FINANCE)`;

/** Adds `AND <dim>.SUBSIDIARY_ID = <fact>.SUBSIDIARY_ID` to a join matched on the id alone. */
function joinFix(table, idCol) {
  const re = new RegExp(String.raw`(JOIN\s+${table}\s+(\w+)\s+ON\s+(\w+)\.${idCol}\s*=\s*(\w+)\.${idCol})(?![ \t]+AND\b)`, 'g');
  return (text) => {
    let n = 0;
    const out = text.replace(re, (all, head, dim, left, right) => {
      const fact = left === dim ? right : left;
      if (fact === dim) return all;
      n++;
      return `${head} AND ${dim}.SUBSIDIARY_ID = ${fact}.SUBSIDIARY_ID`;
    });
    return { text: out, n };
  };
}

const fixes = [
  ['account joins', joinFix(GL, 'GL_ACCOUNT_ID')],
  ['department joins', joinFix(DEP, 'DEPARTMENT_ID')],
  ['payroll-account lookups', (text) => {
    let n = 0;
    const re = new RegExp(String.raw`(FROM\s+${GL}\s+WHERE\s+IS_PAYROLL\s*=\s*TRUE)(?!\s+AND\s+SUBSIDIARY_ID)`, 'g');
    const out = text.replace(re, (all, head) => { n++; return `${head} AND SUBSIDIARY_ID = 3`; });
    return { text: out, n };
  }],
  ['account metadata lookup', (text) => {
    let n = 0;
    const re = new RegExp(String.raw`(FROM\s+${GL}\s+WHERE\s+GL_ACCOUNT_ID\s+IN\s+\(\$\{accountIds\.join\(','\)\}\))(?!\s+AND\s+SUBSIDIARY_ID)`, 'g');
    const out = text.replace(re, (all, head) => { n++; return `${head}\n            AND SUBSIDIARY_ID = \${Number(subsidiary) || 3}`; });
    return { text: out, n };
  }],
];

function tsFiles(dir) {
  const out = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const p = path.join(dir, entry.name);
    if (entry.isDirectory()) { if (entry.name !== 'node_modules') out.push(...tsFiles(p)); }
    else if (/\.(ts|js|cjs)$/.test(entry.name)) out.push(p);
  }
  return out;
}

if (!fs.existsSync(SRC)) { console.error(`No finance-it backend at ${SRC} (set FINANCE_IT_BACKEND_SRC).`); process.exit(1); }
let changed = 0;
for (const file of tsFiles(SRC)) {
  const before = fs.readFileSync(file, 'utf8');
  if (!/DIM_GL_ACCOUNT|DIM_DEPARTMENT/.test(before)) continue;
  let text = before;
  const counts = [];
  for (const [name, fix] of fixes) {
    const r = fix(text);
    text = r.text;
    if (r.n) counts.push(`${r.n} ${name}`);
  }
  // What is still joined on the id alone, for the person to look at.
  const left = [...text.matchAll(new RegExp(String.raw`JOIN\s+(?:${GL}|${DEP})\s+\w+\s+ON\b[^\n]*`, 'g'))]
    .map((m) => m[0]).filter((line) => !/SUBSIDIARY_ID/.test(line));
  const rel = path.relative(SRC, file);
  if (text === before) {
    console.log(`${rel}: nothing to change${left.length ? `; ${left.length} join(s) to check by hand` : ''}`);
  } else {
    changed++;
    console.log(`${rel}: ${counts.join(', ')}${APPLY ? '' : ' (dry run)'}`);
    if (APPLY) {
      fs.writeFileSync(file + '.bak', before);
      fs.writeFileSync(file, text);
    }
  }
  for (const line of left) console.log(`    still on the id alone: ${line.trim()}`);
}
console.log(changed
  ? (APPLY ? `\nPatched ${changed} file(s). Now: cd ${path.dirname(SRC)} && npm run build && pm2 restart finance-it-backend`
           : `\n${changed} file(s) would change. Run again with --apply to write them.`)
  : '\nNothing to change.');
