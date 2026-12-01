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

// Create tables
await pool.query(`
  CREATE TABLE IF NOT EXISTS settings (
    key   TEXT PRIMARY KEY,
    value TEXT DEFAULT ''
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
await pool.query('DELETE FROM sessions WHERE expires_at < NOW()');

// ── AUTH HELPERS ──────────────────────────────────────────────────
const SESSION_COOKIE = 'surge_session';
const SESSION_DAYS   = 30;
const MIN_PASSWORD   = 12;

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
  const user = await q1(`
    SELECT u.id, u.email FROM sessions s JOIN users u ON u.id = s.user_id
    WHERE s.token_hash = $1 AND s.expires_at > NOW()
  `, [sha256(token)]);
  return user ? { ...user, tokenHash: sha256(token) } : null;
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
    await pool.query('INSERT INTO users (email, password_hash) VALUES ($1, $2)', [email, await hashPassword(password)]);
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

// Seed campaigns if empty
const { count } = await q1('SELECT COUNT(*)::int as count FROM campaigns');
if (count === 0) {
  await pool.query(`
    INSERT INTO campaigns (name, platform, status, budget) VALUES
    ('', 'Google LSA',    'paused', 0),
    ('', 'Google Search', 'paused', 0),
    ('', 'Meta Ads',      'paused', 0),
    ('', 'Retargeting',   'paused', 0)
  `);
}

// ── WEBSOCKET ─────────────────────────────────────────────────────
const app = express();
const server = createServer(app);
const wss = new WebSocketServer({ server });

function broadcast(type, data) {
  const msg = JSON.stringify({ type, data });
  wss.clients.forEach(c => { if (c.readyState === 1 && c.user) c.send(msg); });
}

// Live updates carry lead details, so only logged-in dashboards get them.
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

  const token = crypto.randomBytes(32).toString('base64url');
  await pool.query(
    "INSERT INTO sessions (token_hash, user_id, expires_at) VALUES ($1, $2, NOW() + make_interval(days => $3))",
    [sha256(token), user.id, SESSION_DAYS]
  );
  res.cookie(SESSION_COOKIE, token, {
    httpOnly: true, sameSite: 'lax', secure: req.secure, path: '/',
    maxAge: SESSION_DAYS * 24 * 60 * 60 * 1000,
  });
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

app.get('/api/me', (req, res) => res.json({ email: req.user.email }));

// ── LEADS API ─────────────────────────────────────────────────────

app.get('/api/leads', async (req, res) => {
  const { status, source, search, limit = 200 } = req.query;
  let sql = 'SELECT * FROM leads WHERE 1=1';
  const params = [];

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
  params.push(parseInt(limit));
  sql += ` ORDER BY created_at DESC LIMIT $${params.length}`;

  res.json(await q(sql, params));
});

app.get('/api/leads/stats', async (req, res) => {
  const now = new Date();
  const todayStart = new Date(now.getFullYear(), now.getMonth(), now.getDate()).toISOString();
  const monthStart = new Date(now.getFullYear(), now.getMonth(), 1).toISOString();

  const [total, today, newCount, intent, pipeline, monthly] = await Promise.all([
    q1('SELECT COUNT(*)::int as n FROM leads'),
    q1('SELECT COUNT(*)::int as n FROM leads WHERE created_at >= $1', [todayStart]),
    q1("SELECT COUNT(*)::int as n FROM leads WHERE status = 'new'"),
    q1('SELECT COALESCE(AVG(intent),0)::int as n FROM leads'),
    q1("SELECT COALESCE(SUM(value),0)::int as n FROM leads WHERE status IN ('new','contacted','booked')"),
    q1('SELECT COUNT(*)::int as n FROM leads WHERE created_at >= $1', [monthStart]),
  ]);

  res.json({
    total: total.n, today: today.n, newCount: newCount.n,
    avgIntent: intent.n, pipeline: pipeline.n, monthly: monthly.n,
  });
});

app.get('/api/leads/daily', async (req, res) => {
  const cutoff = new Date(Date.now() - 7 * 24 * 60 * 60 * 1000).toISOString();
  const rows = await q(`
    SELECT created_at::date::text AS day, COUNT(*)::int AS count
    FROM leads WHERE created_at >= $1
    GROUP BY day ORDER BY day ASC
  `, [cutoff]);
  res.json(rows);
});

app.get('/api/leads/trend', async (req, res) => {
  const days = parseInt(req.query.days) || 30;
  const cutoff = new Date(Date.now() - days * 24 * 60 * 60 * 1000).toISOString();
  const rows = await q(`
    SELECT created_at::date::text AS day, COUNT(*)::int AS count
    FROM leads WHERE created_at >= $1
    GROUP BY day ORDER BY day ASC
  `, [cutoff]);
  res.json(rows);
});

app.post('/api/leads', async (req, res) => {
  const { name, phone, email, service, area, zip, source, intent, notes, value } = req.body;
  if (!name) return res.status(400).json({ error: 'name is required' });

  const intentScore = parseInt(intent) || calcIntent(service, source);
  const estValue    = parseInt(value)  || estimateValue(service);

  const lead = await q1(`
    INSERT INTO leads (name, phone, email, service, area, zip, source, intent, notes, value)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
    RETURNING *
  `, [name, phone||'', email||'', service||'General HVAC', area||'', zip||'', source||'Web Form', intentScore, notes||'', estValue]);

  // Bump campaign lead count
  const camp = await q1("SELECT id FROM campaigns WHERE platform = $1 AND status = 'active' LIMIT 1", [source]);
  if (camp) await pool.query('UPDATE campaigns SET leads = leads + 1 WHERE id = $1', [camp.id]);

  broadcast('new_lead', lead);
  res.status(201).json(lead);
});

app.patch('/api/leads/:id', async (req, res) => {
  const { status, notes } = req.body;
  const id = parseInt(req.params.id);
  if (status) await pool.query('UPDATE leads SET status = $1 WHERE id = $2', [status, id]);
  if (notes !== undefined) await pool.query('UPDATE leads SET notes = $1 WHERE id = $2', [notes, id]);
  const updated = await q1('SELECT * FROM leads WHERE id = $1', [id]);
  if (!updated) return res.status(404).json({ error: 'not found' });
  broadcast('lead_updated', updated);
  res.json(updated);
});

app.delete('/api/leads/:id', async (req, res) => {
  const id = parseInt(req.params.id);
  await pool.query('DELETE FROM leads WHERE id = $1', [id]);
  broadcast('lead_deleted', { id });
  res.json({ ok: true });
});

// ── CAMPAIGNS API ─────────────────────────────────────────────────

app.get('/api/campaigns', async (req, res) => {
  res.json(await q('SELECT * FROM campaigns ORDER BY id'));
});

app.patch('/api/campaigns/:id', async (req, res) => {
  const { status, budget, spend, name } = req.body;
  const id = parseInt(req.params.id);
  if (name  !== undefined) await pool.query('UPDATE campaigns SET name   = $1 WHERE id = $2', [name,   id]);
  if (status !== undefined) await pool.query('UPDATE campaigns SET status = $1 WHERE id = $2', [status, id]);
  if (budget !== undefined) await pool.query('UPDATE campaigns SET budget = $1 WHERE id = $2', [budget, id]);
  if (spend  !== undefined) await pool.query('UPDATE campaigns SET spend  = $1 WHERE id = $2', [spend,  id]);
  res.json(await q1('SELECT * FROM campaigns WHERE id = $1', [id]));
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

// ── ROUTES ────────────────────────────────────────────────────────
// ── SETTINGS API ─────────────────────────────────────────────────

app.get('/api/settings', async (req, res) => {
  const rows = await q('SELECT key, value FROM settings');
  const settings = Object.fromEntries(rows.map(r => [r.key, r.value]));
  // Return defaults if not set yet
  res.json({
    company_name: settings.company_name || '',
    owner_name:   settings.owner_name   || '',
    phone:        settings.phone        || '',
    email:        settings.email        || '',
    timezone:     settings.timezone     || 'America/Chicago (CST)',
    plan:         settings.plan         || 'Pro',
  });
});

app.post('/api/settings', async (req, res) => {
  const fields = ['company_name','owner_name','phone','email','timezone','plan'];
  for (const key of fields) {
    if (req.body[key] !== undefined) {
      await pool.query(`
        INSERT INTO settings (key, value) VALUES ($1, $2)
        ON CONFLICT (key) DO UPDATE SET value = $2
      `, [key, req.body[key]]);
    }
  }
  res.json({ ok: true });
});

// Only these pages are served. The project folder itself (server code,
// config, database files) is never exposed.
const page = file => (_, res) => res.sendFile(path.join(__dirname, file));
app.get('/',          page('index.html'));
app.get('/intake',    page('intake.html'));
app.get('/dashboard', requireAuth('page'), page('dashboard.html'));
app.get('/login', async (req, res) => {
  if (await getSessionUser(req.headers.cookie)) return res.redirect('/dashboard');
  page('login.html')(req, res);
});

// Old .html links keep working (query string kept, e.g. intake.html?src=...)
for (const name of ['index', 'intake', 'dashboard', 'login']) {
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
