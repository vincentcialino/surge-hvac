import dotenv from 'dotenv';
dotenv.config();
import express from 'express';
import { createServer } from 'http';
import { WebSocketServer } from 'ws';
import pg from 'pg';
import path from 'path';
import crypto from 'crypto';
import { promisify } from 'util';
import { fileURLToPath } from 'url';

const scrypt = promisify(crypto.scrypt);
const { Pool } = pg;
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PORT = process.env.PORT || 3000;

if (!process.env.DATABASE_URL) {
  console.error('\n❌  DATABASE_URL not set.');
  console.error('   Copy .env.example → .env and add your Postgres URL.\n');
  process.exit(1);
}

// ── DATABASE ──────────────────────────────────────────────────────
const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: process.env.DATABASE_URL.includes('localhost')
    ? false
    : { rejectUnauthorized: false },
});

async function q(sql, params = []) {
  const { rows } = await pool.query(sql, params);
  return rows;
}
async function q1(sql, params = []) {
  const { rows } = await pool.query(sql, params);
  return rows[0] || null;
}

// Runs fn inside a transaction; rolls back on any error.
async function tx(fn) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const out = await fn(client);
    await client.query('COMMIT');
    return out;
  } catch (e) {
    await client.query('ROLLBACK');
    throw e;
  } finally {
    client.release();
  }
}

await pool.query(`
  CREATE TABLE IF NOT EXISTS settings (
    key   TEXT PRIMARY KEY,
    value TEXT DEFAULT ''
  );
  CREATE TABLE IF NOT EXISTS companies (
    id         SERIAL PRIMARY KEY,
    name       TEXT NOT NULL,
    slug       TEXT UNIQUE NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
  );
  CREATE TABLE IF NOT EXISTS company_settings (
    company_id INTEGER NOT NULL REFERENCES companies(id) ON DELETE CASCADE,
    key        TEXT NOT NULL,
    value      TEXT DEFAULT '',
    PRIMARY KEY (company_id, key)
  );
  CREATE TABLE IF NOT EXISTS leads (
    id         SERIAL PRIMARY KEY,
    name       TEXT NOT NULL,
    phone      TEXT DEFAULT '',
    email      TEXT DEFAULT '',
    service    TEXT DEFAULT 'General HVAC',
    area       TEXT DEFAULT '',
    zip        TEXT DEFAULT '',
    source     TEXT DEFAULT 'Web Form',
    intent     INTEGER DEFAULT 75,
    status     TEXT DEFAULT 'new',
    notes      TEXT DEFAULT '',
    value      INTEGER DEFAULT 0,
    created_at TIMESTAMPTZ DEFAULT NOW()
  );
  CREATE TABLE IF NOT EXISTS campaigns (
    id       SERIAL PRIMARY KEY,
    name     TEXT,
    platform TEXT,
    status   TEXT DEFAULT 'active',
    budget   REAL DEFAULT 0,
    spend    REAL DEFAULT 0,
    leads    INTEGER DEFAULT 0,
    cpl      REAL DEFAULT 0,
    ctr      REAL DEFAULT 0
  );
  CREATE TABLE IF NOT EXISTS users (
    id            SERIAL PRIMARY KEY,
    email         TEXT UNIQUE NOT NULL,
    password_hash TEXT NOT NULL,
    created_at    TIMESTAMPTZ DEFAULT NOW()
  );
  CREATE TABLE IF NOT EXISTS sessions (
    token_hash TEXT PRIMARY KEY,
    user_id    INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    expires_at TIMESTAMPTZ NOT NULL
  );
`);

// ── COMPANIES ─────────────────────────────────────────────────────

function slugify(name) {
  return String(name).toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 40) || 'company';
}

async function uniqueSlug(db, name) {
  const base = slugify(name);
  for (let n = 1; ; n++) {
    const slug = n === 1 ? base : `${base}-${n}`;
    const { rows } = await db.query('SELECT 1 FROM companies WHERE slug = $1', [slug]);
    if (!rows.length) return slug;
  }
}

async function seedCampaigns(db, companyId) {
  await db.query(`
    INSERT INTO campaigns (company_id, name, platform, status, budget) VALUES
    ($1, '', 'Google LSA',    'paused', 0),
    ($1, '', 'Google Search', 'paused', 0),
    ($1, '', 'Meta Ads',      'paused', 0),
    ($1, '', 'Retargeting',   'paused', 0)
  `, [companyId]);
}

async function createCompany(db, name) {
  const slug = await uniqueSlug(db, name);
  const { rows: [company] } = await db.query(
    'INSERT INTO companies (name, slug) VALUES ($1, $2) RETURNING id, name, slug', [name, slug]);
  await db.query("INSERT INTO company_settings (company_id, key, value) VALUES ($1, 'company_name', $2)", [company.id, name]);
  await seedCampaigns(db, company.id);
  return company;
}

// One-time move from the single-business layout: everything that existed
// before companies belongs to the first ("home") company, which is yours.
// Safe to run on every start.
const HOME_COMPANY_ID = await tx(async db => {
  await db.query(`
    ALTER TABLE users     ADD COLUMN IF NOT EXISTS company_id INTEGER REFERENCES companies(id);
    ALTER TABLE users     ADD COLUMN IF NOT EXISTS is_admin   BOOLEAN NOT NULL DEFAULT FALSE;
    ALTER TABLE leads     ADD COLUMN IF NOT EXISTS company_id INTEGER REFERENCES companies(id);
    ALTER TABLE campaigns ADD COLUMN IF NOT EXISTS company_id INTEGER REFERENCES companies(id);
  `);

  let { rows: [home] } = await db.query('SELECT id FROM companies ORDER BY id LIMIT 1');
  if (!home) {
    const { rows } = await db.query('SELECT key, value FROM settings');
    const old = Object.fromEntries(rows.map(r => [r.key, r.value]));
    const name = old.company_name || 'SURGE';
    ({ rows: [home] } = await db.query(
      'INSERT INTO companies (name, slug) VALUES ($1, $2) RETURNING id', [name, slugify(name)]));
    for (const [key, value] of Object.entries(old)) {
      await db.query('INSERT INTO company_settings (company_id, key, value) VALUES ($1, $2, $3)', [home.id, key, value]);
    }
    console.log(`📦  Moved existing data into company "${name}"`);
  }

  await db.query('UPDATE leads     SET company_id = $1 WHERE company_id IS NULL', [home.id]);
  await db.query('UPDATE campaigns SET company_id = $1 WHERE company_id IS NULL', [home.id]);
  await db.query('UPDATE users     SET company_id = $1 WHERE company_id IS NULL', [home.id]);
  const { rows: admins } = await db.query('SELECT 1 FROM users WHERE is_admin LIMIT 1');
  if (!admins.length) await db.query('UPDATE users SET is_admin = TRUE WHERE id = (SELECT MIN(id) FROM users)');

  const { rows: camps } = await db.query('SELECT 1 FROM campaigns WHERE company_id = $1 LIMIT 1', [home.id]);
  if (!camps.length) await seedCampaigns(db, home.id);

  await db.query(`
    ALTER TABLE leads     ALTER COLUMN company_id SET NOT NULL;
    ALTER TABLE campaigns ALTER COLUMN company_id SET NOT NULL;
    ALTER TABLE users     ALTER COLUMN company_id SET NOT NULL;
    CREATE INDEX IF NOT EXISTS leads_company_created ON leads (company_id, created_at DESC);
    CREATE INDEX IF NOT EXISTS campaigns_company     ON campaigns (company_id);
  `);
  return home.id;
});

await pool.query('DELETE FROM sessions WHERE expires_at < NOW()');

// ── AUTH HELPERS ──────────────────────────────────────────────────
const SESSION_COOKIE = 'surge_session';
const SESSION_DAYS   = 30;
const MIN_PASSWORD   = 12;
const EMAIL_RE       = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;

async function hashPassword(password) {
  const salt = crypto.randomBytes(16);
  const key  = await scrypt(password, salt, 64);
  return `scrypt$${salt.toString('hex')}$${key.toString('hex')}`;
}

async function verifyPassword(password, stored) {
  const [alg, saltHex, keyHex] = String(stored).split('$');
  if (alg !== 'scrypt' || !saltHex || !keyHex) return false;
  const key      = await scrypt(password, Buffer.from(saltHex, 'hex'), 64);
  const expected = Buffer.from(keyHex, 'hex');
  return key.length === expected.length && crypto.timingSafeEqual(key, expected);
}

// Only a hash of each session token is stored, so a database leak
// doesn't hand out working logins.
const sha256 = s => crypto.createHash('sha256').update(s).digest('hex');

function readSessionToken(cookieHeader = '') {
  for (const part of cookieHeader.split(';')) {
    const [k, ...v] = part.trim().split('=');
    if (k === SESSION_COOKIE) return v.join('=') || null;
  }
  return null;
}

async function getSessionUser(cookieHeader) {
  const token = readSessionToken(cookieHeader);
  if (!token) return null;
  const tokenHash = sha256(token);
  const u = await q1(`
    SELECT u.id, u.email, u.is_admin, u.company_id
    FROM sessions s JOIN users u ON u.id = s.user_id
    WHERE s.token_hash = $1 AND s.expires_at > NOW()
  `, [tokenHash]);
  return u ? { id: u.id, email: u.email, isAdmin: u.is_admin, companyId: u.company_id, tokenHash } : null;
}

// Create the first account from env vars, so nobody can claim it by
// reaching the site first.
const { count: userCount } = await q1('SELECT COUNT(*)::int AS count FROM users');
if (userCount === 0) {
  const email    = (process.env.ADMIN_EMAIL || '').trim().toLowerCase();
  const password = process.env.ADMIN_PASSWORD || '';
  if (!email || !password) {
    console.warn('\n⚠️  No login accounts exist yet. Set ADMIN_EMAIL and ADMIN_PASSWORD, then restart.\n');
  } else if (password.length < MIN_PASSWORD) {
    console.warn(`\n⚠️  ADMIN_PASSWORD must be at least ${MIN_PASSWORD} characters. No account was created.\n`);
  } else {
    await pool.query(
      'INSERT INTO users (email, password_hash, company_id, is_admin) VALUES ($1, $2, $3, TRUE)',
      [email, await hashPassword(password), HOME_COMPANY_ID]);
    console.log(`\n✅  Created login for ${email}\n`);
  }
}

// Failed-login throttle: 10 misses per IP per 15 minutes.
const loginFailures = new Map();
const FAIL_LIMIT = 10, FAIL_WINDOW = 15 * 60 * 1000;
function isThrottled(ip) {
  const f = loginFailures.get(ip);
  if (f && Date.now() > f.resetAt) { loginFailures.delete(ip); return false; }
  return !!f && f.count >= FAIL_LIMIT;
}
function recordFailure(ip) {
  const f = loginFailures.get(ip);
  if (f && Date.now() <= f.resetAt) f.count++;
  else loginFailures.set(ip, { count: 1, resetAt: Date.now() + FAIL_WINDOW });
}

// Intake form limits: a real homeowner sends one or two requests, not dozens.
const MIN_FILL_MS = 3000;
const LEAD_LIMIT = 8, LEAD_WINDOW = 60 * 60 * 1000;
const leadPosts = new Map();
function tooManyLeads(ip) {
  const now = Date.now();
  const p = leadPosts.get(ip);
  if (!p || now > p.resetAt) { leadPosts.set(ip, { count: 1, resetAt: now + LEAD_WINDOW }); return false; }
  return ++p.count > LEAD_LIMIT;
}
setInterval(() => {
  const now = Date.now();
  for (const [ip, p] of leadPosts) if (now > p.resetAt) leadPosts.delete(ip);
  for (const [ip, f] of loginFailures) if (now > f.resetAt) loginFailures.delete(ip);
}, 10 * 60 * 1000).unref();

// ── WEBSOCKET ─────────────────────────────────────────────────────
const app = express();
const server = createServer(app);
const wss = new WebSocketServer({ server });

// Live updates only reach logged-in dashboards of the company the data belongs to.
function broadcast(companyId, type, data) {
  const msg = JSON.stringify({ type, data });
  wss.clients.forEach(c => {
    if (c.readyState === 1 && c.user && c.user.companyId === companyId) c.send(msg);
  });
}

wss.on('connection', async (ws, req) => {
  const user = await getSessionUser(req.headers.cookie).catch(() => null);
  if (!user) return ws.close(4401, 'login required');
  ws.user = user;
  ws.send(JSON.stringify({ type: 'connected', data: {} }));
});

// ── MIDDLEWARE ────────────────────────────────────────────────────
app.set('trust proxy', 1); // Railway sits behind one proxy; needed for HTTPS detection and client IPs
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

function requireAuth(kind) {
  return async (req, res, next) => {
    const user = await getSessionUser(req.headers.cookie);
    if (user) { req.user = user; return next(); }
    if (kind === 'api') return res.status(401).json({ error: 'login required' });
    res.redirect('/login');
  };
}

function requireAdmin(req, res, next) {
  if (!req.user?.isAdmin) return res.status(403).json({ error: 'admin only' });
  next();
}

async function startSession(req, res, userId) {
  const token = crypto.randomBytes(32).toString('base64url');
  await pool.query(
    'INSERT INTO sessions (token_hash, user_id, expires_at) VALUES ($1, $2, NOW() + make_interval(days => $3))',
    [sha256(token), userId, SESSION_DAYS]
  );
  res.cookie(SESSION_COOKIE, token, {
    httpOnly: true, sameSite: 'lax', secure: req.secure, path: '/',
    maxAge: SESSION_DAYS * 24 * 60 * 60 * 1000,
  });
}

// ── AUTH ──────────────────────────────────────────────────────────

app.post('/auth/login', async (req, res) => {
  if (isThrottled(req.ip)) {
    return res.status(429).json({ error: 'Too many failed attempts. Try again in 15 minutes.' });
  }
  const email    = String(req.body.email || '').trim().toLowerCase();
  const password = String(req.body.password || '');
  const user = email ? await q1('SELECT id, password_hash FROM users WHERE email = $1', [email]) : null;
  // Hash even when the email is unknown, so response time doesn't reveal which emails exist.
  const ok = user ? await verifyPassword(password, user.password_hash) : (await hashPassword(password), false);
  if (!ok) {
    recordFailure(req.ip);
    return res.status(401).json({ error: 'Wrong email or password.' });
  }
  loginFailures.delete(req.ip);
  await startSession(req, res, user.id);
  res.json({ ok: true });
});

app.post('/auth/logout', async (req, res) => {
  const token = readSessionToken(req.headers.cookie);
  if (token) {
    const hash = sha256(token);
    await pool.query('DELETE FROM sessions WHERE token_hash = $1', [hash]);
    wss.clients.forEach(c => { if (c.user?.tokenHash === hash) c.close(4401, 'logged out'); });
  }
  res.clearCookie(SESSION_COOKIE, { path: '/' });
  res.json({ ok: true });
});

// Everything under /api needs a login, except the public intake form's submit.
app.use('/api', (req, res, next) => {
  if (req.method === 'POST' && req.path === '/leads') return next();
  return requireAuth('api')(req, res, next);
});

app.get('/api/me', async (req, res) => {
  const company = await q1('SELECT id, name, slug FROM companies WHERE id = $1', [req.user.companyId]);
  res.json({ email: req.user.email, isAdmin: req.user.isAdmin, company });
});

app.post('/api/account/password', async (req, res) => {
  const current = String(req.body.current || '');
  const next    = String(req.body.next || '');
  if (next.length < MIN_PASSWORD) {
    return res.status(400).json({ error: `New password must be at least ${MIN_PASSWORD} characters.` });
  }
  const row = await q1('SELECT password_hash FROM users WHERE id = $1', [req.user.id]);
  if (!row || !(await verifyPassword(current, row.password_hash))) {
    return res.status(400).json({ error: 'Current password is wrong.' });
  }
  await pool.query('UPDATE users SET password_hash = $1 WHERE id = $2', [await hashPassword(next), req.user.id]);
  // Sign out every other device that was using the old password.
  await pool.query('DELETE FROM sessions WHERE user_id = $1 AND token_hash <> $2', [req.user.id, req.user.tokenHash]);
  wss.clients.forEach(c => {
    if (c.user?.id === req.user.id && c.user.tokenHash !== req.user.tokenHash) c.close(4401, 'password changed');
  });
  res.json({ ok: true });
});

// ── LEADS API ─────────────────────────────────────────────────────
// Every query below is filtered by the logged-in user's company_id.

const LEAD_STATUSES = ['new', 'contacted', 'booked', 'closed', 'dead'];

app.get('/api/leads', async (req, res) => {
  const { status, source, search, limit = 200 } = req.query;
  const params = [req.user.companyId];
  let sql = 'SELECT * FROM leads WHERE company_id = $1';

  if (status && status !== 'all') {
    params.push(status);
    sql += ` AND status = $${params.length}`;
  }
  if (source) {
    params.push(source);
    sql += ` AND source = $${params.length}`;
  }
  if (search) {
    params.push(`%${search}%`);
    sql += ` AND (name ILIKE $${params.length} OR area ILIKE $${params.length} OR service ILIKE $${params.length})`;
  }
  params.push(Math.min(parseInt(limit) || 200, 1000));
  sql += ` ORDER BY created_at DESC LIMIT $${params.length}`;

  res.json(await q(sql, params));
});

app.get('/api/leads/stats', async (req, res) => {
  const cid = req.user.companyId;
  const now = new Date();
  const todayStart = new Date(now.getFullYear(), now.getMonth(), now.getDate()).toISOString();
  const monthStart = new Date(now.getFullYear(), now.getMonth(), 1).toISOString();

  const [total, today, newCount, intent, pipeline, monthly] = await Promise.all([
    q1('SELECT COUNT(*)::int as n FROM leads WHERE company_id = $1', [cid]),
    q1('SELECT COUNT(*)::int as n FROM leads WHERE company_id = $1 AND created_at >= $2', [cid, todayStart]),
    q1("SELECT COUNT(*)::int as n FROM leads WHERE company_id = $1 AND status = 'new'", [cid]),
    q1('SELECT COALESCE(AVG(intent),0)::int as n FROM leads WHERE company_id = $1', [cid]),
    q1("SELECT COALESCE(SUM(value),0)::int as n FROM leads WHERE company_id = $1 AND status IN ('new','contacted','booked')", [cid]),
    q1('SELECT COUNT(*)::int as n FROM leads WHERE company_id = $1 AND created_at >= $2', [cid, monthStart]),
  ]);

  res.json({
    total: total.n, today: today.n, newCount: newCount.n,
    avgIntent: intent.n, pipeline: pipeline.n, monthly: monthly.n,
  });
});

async function dailyCounts(companyId, days) {
  const cutoff = new Date(Date.now() - days * 24 * 60 * 60 * 1000).toISOString();
  return q(`
    SELECT created_at::date::text AS day, COUNT(*)::int AS count
    FROM leads WHERE company_id = $1 AND created_at >= $2
    GROUP BY day ORDER BY day ASC
  `, [companyId, cutoff]);
}

// Download all of this company's leads as a spreadsheet (CSV, opens in Excel / Google Sheets).
app.get('/api/leads/export', async (req, res) => {
  const cid = req.user.companyId;
  const [leads, company, tzRow] = await Promise.all([
    q('SELECT * FROM leads WHERE company_id = $1 ORDER BY created_at DESC', [cid]),
    q1('SELECT slug FROM companies WHERE id = $1', [cid]),
    q1("SELECT value FROM company_settings WHERE company_id = $1 AND key = 'timezone'", [cid]),
  ]);

  // Settings store e.g. "America/Chicago (CST)"; use the IANA part for dates.
  let timeZone = String(tzRow?.value || 'America/Chicago').split(' ')[0];
  try { new Intl.DateTimeFormat('en-US', { timeZone }); } catch { timeZone = 'America/Chicago'; }
  const fmtDate = d => d ? new Intl.DateTimeFormat('en-CA', {
    timeZone, year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false,
  }).format(new Date(d)).replace(',', '') : '';

  // Quote every cell. Text starting with = + - @ is prefixed with ' so a
  // spreadsheet never runs it as a formula (lead fields come from a public form).
  const cell = v => {
    let s = String(v ?? '');
    if (/^[=+\-@\t\r]/.test(s)) s = "'" + s;
    return '"' + s.replace(/"/g, '""') + '"';
  };
  const header = ['Lead #', 'Received', 'Name', 'Phone', 'Email', 'Service', 'City / Area', 'Zip',
                  'Urgency (0-100)', 'Status', 'Source', 'Est. Value ($)', 'Notes'];
  const rows = leads.map(l => [l.id, fmtDate(l.created_at), l.name, l.phone, l.email, l.service, l.area, l.zip,
                               l.intent, l.status, l.source, l.value, l.notes]);
  const csv = '﻿' + [header, ...rows].map(r => r.map(cell).join(',')).join('\r\n') + '\r\n';

  const today = new Date().toLocaleDateString('en-CA', { timeZone });
  const slug = String(company?.slug || 'leads').replace(/[^a-z0-9-]/gi, '');
  res.setHeader('Content-Type', 'text/csv; charset=utf-8');
  res.setHeader('Content-Disposition', `attachment; filename="surge-leads-${slug}-${today}.csv"`);
  res.setHeader('Cache-Control', 'no-store');
  res.send(csv);
});

app.get('/api/leads/daily', async (req, res) => {
  res.json(await dailyCounts(req.user.companyId, 7));
});

app.get('/api/leads/trend', async (req, res) => {
  const days = Math.min(parseInt(req.query.days) || 30, 365);
  res.json(await dailyCounts(req.user.companyId, days));
});

// Public: the intake form posts here. The company comes from the form's
// link (/intake/<slug>); otherwise a logged-in user's own company; otherwise
// the home company, so the original /intake link keeps working.
app.post('/api/leads', async (req, res) => {
  // Spam checks, only for public (not logged-in) submissions.
  const loggedIn = await getSessionUser(req.headers.cookie).catch(() => null);
  if (!loggedIn) {
    // Hidden "website" field: people never see it, bots fill it in.
    // Elapsed time: the page records when it loaded; bots submit instantly.
    // Both get a fake success so the bot doesn't learn to adapt.
    const elapsed = Number(req.body.elapsed_ms);
    if (req.body.website || !(elapsed >= MIN_FILL_MS)) {
      return res.status(201).json({ ok: true });
    }
    if (tooManyLeads(req.ip)) {
      return res.status(429).json({ error: 'Too many requests from this connection. Please call instead or try again later.' });
    }
  }

  const clip = (v, n) => String(v ?? '').trim().slice(0, n);
  const name  = clip(req.body.name, 100);
  const phone = clip(req.body.phone, 30);
  const email = clip(req.body.email, 120);
  const service = clip(req.body.service, 60);
  const area  = clip(req.body.area, 80);
  const zip   = clip(req.body.zip, 10);
  const source = clip(req.body.source, 40);
  const notes = clip(req.body.notes, 2000);
  const { intent, value, company } = req.body;
  if (!name) return res.status(400).json({ error: 'name is required' });
  if (!loggedIn && (phone.match(/\d/g) || []).length < 7) {
    return res.status(400).json({ error: 'Please enter a valid phone number.' });
  }
  if (/https?:\/\/|www\./i.test(name)) return res.status(201).json({ ok: true }); // links in a name = spam

  let companyId;
  if (company) {
    const c = await q1('SELECT id FROM companies WHERE slug = $1', [String(company)]);
    if (!c) return res.status(400).json({ error: 'unknown company' });
    companyId = c.id;
  } else {
    companyId = loggedIn ? loggedIn.companyId : HOME_COMPANY_ID;
  }

  const intentScore = parseInt(intent) || calcIntent(service, source);
  const estValue    = parseInt(value)  || estimateValue(service);

  const lead = await q1(`
    INSERT INTO leads (company_id, name, phone, email, service, area, zip, source, intent, notes, value)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
    RETURNING *
  `, [companyId, name, phone||'', email||'', service||'General HVAC', area||'', zip||'', source||'Web Form', intentScore, notes||'', estValue]);

  // Bump this company's matching campaign lead count
  const camp = await q1("SELECT id FROM campaigns WHERE company_id = $1 AND platform = $2 AND status = 'active' LIMIT 1", [companyId, source]);
  if (camp) await pool.query('UPDATE campaigns SET leads = leads + 1 WHERE id = $1', [camp.id]);

  broadcast(companyId, 'new_lead', lead);
  res.status(201).json(lead);
});

app.patch('/api/leads/:id', async (req, res) => {
  const { status, notes } = req.body;
  const id = parseInt(req.params.id);
  const cid = req.user.companyId;
  if (status !== undefined && !LEAD_STATUSES.includes(status)) {
    return res.status(400).json({ error: 'invalid status' });
  }
  if (status) await pool.query('UPDATE leads SET status = $1 WHERE id = $2 AND company_id = $3', [status, id, cid]);
  if (notes !== undefined) await pool.query('UPDATE leads SET notes = $1 WHERE id = $2 AND company_id = $3', [notes, id, cid]);
  const updated = await q1('SELECT * FROM leads WHERE id = $1 AND company_id = $2', [id, cid]);
  if (!updated) return res.status(404).json({ error: 'not found' });
  broadcast(cid, 'lead_updated', updated);
  res.json(updated);
});

app.delete('/api/leads/:id', async (req, res) => {
  const id = parseInt(req.params.id);
  const cid = req.user.companyId;
  const gone = await q1('DELETE FROM leads WHERE id = $1 AND company_id = $2 RETURNING id', [id, cid]);
  if (!gone) return res.status(404).json({ error: 'not found' });
  broadcast(cid, 'lead_deleted', { id });
  res.json({ ok: true });
});

// ── CAMPAIGNS API ─────────────────────────────────────────────────

app.get('/api/campaigns', async (req, res) => {
  res.json(await q('SELECT * FROM campaigns WHERE company_id = $1 ORDER BY id', [req.user.companyId]));
});

app.patch('/api/campaigns/:id', async (req, res) => {
  const { status, budget, spend, name } = req.body;
  const id = parseInt(req.params.id);
  const cid = req.user.companyId;
  const exists = await q1('SELECT 1 FROM campaigns WHERE id = $1 AND company_id = $2', [id, cid]);
  if (!exists) return res.status(404).json({ error: 'not found' });
  if (name   !== undefined) await pool.query('UPDATE campaigns SET name   = $1 WHERE id = $2 AND company_id = $3', [name,   id, cid]);
  if (status !== undefined) await pool.query('UPDATE campaigns SET status = $1 WHERE id = $2 AND company_id = $3', [status, id, cid]);
  if (budget !== undefined) await pool.query('UPDATE campaigns SET budget = $1 WHERE id = $2 AND company_id = $3', [budget, id, cid]);
  if (spend  !== undefined) await pool.query('UPDATE campaigns SET spend  = $1 WHERE id = $2 AND company_id = $3', [spend,  id, cid]);
  res.json(await q1('SELECT * FROM campaigns WHERE id = $1 AND company_id = $2', [id, cid]));
});

// A lead counts toward a campaign when its intake link has ?src=<platform>.
app.post('/api/campaigns', async (req, res) => {
  const name     = String(req.body.name || '').trim().slice(0, 80);
  const platform = String(req.body.platform || '').trim().slice(0, 40);
  const budget   = Math.max(0, Number(req.body.budget) || 0);
  if (!name)     return res.status(400).json({ error: 'Give the campaign a name.' });
  if (!platform) return res.status(400).json({ error: 'Say where the campaign runs.' });
  const camp = await q1(`
    INSERT INTO campaigns (company_id, name, platform, status, budget)
    VALUES ($1, $2, $3, 'active', $4) RETURNING *
  `, [req.user.companyId, name, platform, budget]);
  res.status(201).json(camp);
});

app.delete('/api/campaigns/:id', async (req, res) => {
  const gone = await q1('DELETE FROM campaigns WHERE id = $1 AND company_id = $2 RETURNING id',
    [parseInt(req.params.id), req.user.companyId]);
  if (!gone) return res.status(404).json({ error: 'not found' });
  res.json({ ok: true });
});

// ── SETTINGS API ─────────────────────────────────────────────────

const SETTING_FIELDS = ['company_name', 'owner_name', 'phone', 'email', 'timezone', 'plan'];

app.get('/api/settings', async (req, res) => {
  const rows = await q('SELECT key, value FROM company_settings WHERE company_id = $1', [req.user.companyId]);
  const s = Object.fromEntries(rows.map(r => [r.key, r.value]));
  res.json({
    company_name: s.company_name || '',
    owner_name:   s.owner_name   || '',
    phone:        s.phone        || '',
    email:        s.email        || '',
    timezone:     s.timezone     || 'America/Chicago (CST)',
    plan:         s.plan         || 'Pro',
    service_areas: (s.service_areas || '').split(',').filter(Boolean),
  });
});

// Service areas: the zip codes this company serves, stored as "75034,75023".
app.put('/api/settings/service-areas', async (req, res) => {
  const list = Array.isArray(req.body.zips) ? req.body.zips : [];
  const zips = [...new Set(list.map(z => String(z).trim()).filter(z => /^\d{5}$/.test(z)))].slice(0, 200);
  await pool.query(`
    INSERT INTO company_settings (company_id, key, value) VALUES ($1, 'service_areas', $2)
    ON CONFLICT (company_id, key) DO UPDATE SET value = $2
  `, [req.user.companyId, zips.join(',')]);
  res.json({ zips });
});

app.post('/api/settings', async (req, res) => {
  const cid = req.user.companyId;
  for (const key of SETTING_FIELDS) {
    if (req.body[key] !== undefined) {
      await pool.query(`
        INSERT INTO company_settings (company_id, key, value) VALUES ($1, $2, $3)
        ON CONFLICT (company_id, key) DO UPDATE SET value = $3
      `, [cid, key, String(req.body[key])]);
    }
  }
  // Keep the company's display name in step. Its intake link (slug) stays the same.
  const newName = String(req.body.company_name || '').trim();
  if (newName) await pool.query('UPDATE companies SET name = $1 WHERE id = $2', [newName, cid]);
  res.json({ ok: true });
});

// ── ADMIN: CLIENT COMPANIES ───────────────────────────────────────

app.get('/api/admin/companies', requireAdmin, async (req, res) => {
  res.json(await q(`
    SELECT c.id, c.name, c.slug, c.created_at,
      (SELECT COUNT(*)::int FROM leads l WHERE l.company_id = c.id) AS leads,
      COALESCE((SELECT json_agg(u.email ORDER BY u.id) FROM users u WHERE u.company_id = c.id), '[]'::json) AS users
    FROM companies c ORDER BY c.id
  `));
});

// Creates a client company plus its owner login. The temporary password is
// returned once, for you to hand to the client; they change it in Settings.
app.post('/api/admin/companies', requireAdmin, async (req, res) => {
  const name  = String(req.body.name || '').trim();
  const email = String(req.body.ownerEmail || '').trim().toLowerCase();
  if (!name)                 return res.status(400).json({ error: 'Company name is required.' });
  if (!EMAIL_RE.test(email)) return res.status(400).json({ error: 'Enter a valid owner email.' });
  if (await q1('SELECT 1 FROM users WHERE email = $1', [email])) {
    return res.status(409).json({ error: 'That email already has a login.' });
  }

  const tempPassword = crypto.randomBytes(12).toString('base64url'); // 16 characters
  const hash = await hashPassword(tempPassword);
  const company = await tx(async db => {
    const c = await createCompany(db, name);
    await db.query('INSERT INTO users (email, password_hash, company_id) VALUES ($1, $2, $3)', [email, hash, c.id]);
    return c;
  });
  res.status(201).json({ company, ownerEmail: email, tempPassword });
});

// ── HELPERS ───────────────────────────────────────────────────────

function calcIntent(service, source) {
  let s = 70;
  if (service && /emergency|repair/i.test(service)) s += 20;
  if (service && /install|replace/i.test(service)) s += 10;
  if (source === 'Google LSA')    s += 8;
  if (source === 'Google Search') s += 5;
  return Math.min(s + Math.floor(Math.random() * 8), 99);
}

function estimateValue(service) {
  const map = {
    'Emergency AC': 500, 'AC Repair': 380, 'AC Install': 4200,
    'Heater Repair': 300, 'Heater Install': 3100, 'Full System Replace': 9000,
    'Mini-Split Install': 2100, 'Duct Cleaning': 380, 'Maintenance': 150,
  };
  return map[service] || 400;
}

// ── PAGES ─────────────────────────────────────────────────────────
// Only these pages are served. The project folder itself (server code,
// config, database files) is never exposed.
const page = file => (_, res) => res.sendFile(path.join(__dirname, file));
app.get('/',       page('index.html'));
app.get('/intake', page('intake.html'));
app.get('/privacy', page('privacy.html'));
app.get('/terms',   page('terms.html'));
app.get('/intake/:slug', async (req, res) => {
  const c = await q1('SELECT 1 FROM companies WHERE slug = $1', [req.params.slug]);
  if (!c) return res.status(404).send('This request form link is not valid.');
  page('intake.html')(req, res);
});
app.get('/dashboard', requireAuth('page'), page('dashboard.html'));
app.get('/login', async (req, res) => {
  if (await getSessionUser(req.headers.cookie)) return res.redirect('/dashboard');
  page('login.html')(req, res);
});

// Old .html links keep working (query string kept, e.g. intake.html?src=...)
for (const name of ['index', 'intake', 'dashboard', 'login', 'privacy', 'terms']) {
  app.get(`/${name}.html`, (req, res) => {
    const qs = req.originalUrl.includes('?') ? req.originalUrl.slice(req.originalUrl.indexOf('?')) : '';
    res.redirect(301, (name === 'index' ? '/' : `/${name}`) + qs);
  });
}

// ── START ─────────────────────────────────────────────────────────
server.listen(PORT, () => {
  console.log(`\n🔥 SURGE running at http://localhost:${PORT}`);
  console.log(`   Dashboard → http://localhost:${PORT}/dashboard`);
  console.log(`   Intake    → http://localhost:${PORT}/intake`);
  console.log(`   API       → http://localhost:${PORT}/api/leads\n`);
});
