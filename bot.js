const { Bot, InlineKeyboard, InputFile } = require('grammy');
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { execFile } = require('child_process');
const { pipeline } = require('stream/promises');
const { Readable } = require('stream');

process.on('uncaughtException', (err) => console.error('[UNCAUGHT]', err?.stack || err));
process.on('unhandledRejection', (err) => console.error('[UNHANDLED]', err?.stack || err));

// ============================================================
// 👑 قائمة الأونرات الإضافيين (التعديل من هذا الملف فقط)
// مثال: const EXTRA_OWNERS = ['123456789', '987654321'];
// ============================================================
const EXTRA_OWNERS = [
  // أضف آيديات الأونرات الإضافيين هنا بين علامتي تنصيص ومفصولة بفاصلة
];

const BOT_TOKEN = (process.env.BOT_TOKEN || '').trim();
const ENV_OWNERS = (process.env.OWNER_ID || '')
  .split(/[,;\s]+/)
  .map((id) => id.trim())
  .filter(Boolean);

const OWNER_IDS = Array.from(
  new Set([
    ...ENV_OWNERS,
    ...EXTRA_OWNERS.map((id) => String(id).trim()).filter(Boolean)
  ])
);

if (!BOT_TOKEN) {
  console.error('Missing BOT_TOKEN secret!');
  process.exit(1);
}

const USE_LOCAL_API = Boolean((process.env.TG_API_ID || '').trim() && (process.env.TG_API_HASH || '').trim());

const PORT = process.env.PORT || 7860;
const healthServer = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Telegram Iraqi Media & AI Bot is Running 24/7!');
});
healthServer.listen(PORT, () => console.log('Health server listening on port', PORT));

const DATA_DIR = path.join(__dirname, 'data');
const CACHE_FILE = path.join(DATA_DIR, 'search_cache.json');
const SUBS_FILE = path.join(DATA_DIR, 'subscriptions.json');
const INTERESTS_FILE = path.join(DATA_DIR, 'interests.json');
const JOBS_FILE = path.join(DATA_DIR, 'jobs.json');
const STATE_FILE = path.join(DATA_DIR, 'user_state.json');

function readJson(filePath, fallback) {
  try {
    if (fs.existsSync(filePath)) {
      return JSON.parse(fs.readFileSync(filePath, 'utf8'));
    }
  } catch (_) {}
  return fallback;
}

function writeJson(filePath, data) {
  try {
    fs.mkdirSync(path.dirname(filePath), { recursive: true });
    fs.writeFileSync(filePath, JSON.stringify(data, null, 2));
  } catch (_) {}
}

// تخزين معزول لكل محادثة (chatId) لتجنب تضارب البيانات بين الأونرات
let searchCacheByChat = readJson(CACHE_FILE, {});
let subscriptions = readJson(SUBS_FILE, []);
let userInterests = readJson(INTERESTS_FILE, { channels: [], history: [] });
let jobsStore = readJson(JOBS_FILE, {});
let userStateByChat = readJson(STATE_FILE, {});

let reelsQueue = { yt: [], tt: [] };
const activeLocks = new Set();

function getChatCache(chatId) {
  const key = String(chatId);
  if (!searchCacheByChat[key] || !Array.isArray(searchCacheByChat[key].results)) {
    searchCacheByChat[key] = { results: [], page: 0, query: '', mode: 'search', fetchCount: 15 };
  }
  return searchCacheByChat[key];
}

function setChatCache(chatId, data) {
  searchCacheByChat[String(chatId)] = data;
  writeJson(CACHE_FILE, searchCacheByChat);
}

function getChatState(chatId) {
  const key = String(chatId);
  if (!userStateByChat[key] || typeof userStateByChat[key] !== 'object') {
    userStateByChat[key] = { chatMode: false, reelsPlatform: 'yt', seenReels: [] };
  }
  if (!Array.isArray(userStateByChat[key].seenReels)) {
    userStateByChat[key].seenReels = [];
  }
  return userStateByChat[key];
}

function saveChatState(chatId) {
  writeJson(STATE_FILE, userStateByChat);
}

function saveJob(jobObj) {
  const id = crypto.randomBytes(4).toString('hex');
  jobsStore[id] = { ...jobObj, createdAt: Date.now() };
  const keys = Object.keys(jobsStore);
  if (keys.length > 100) {
    for (const oldKey of keys.slice(0, keys.length - 100)) {
      delete jobsStore[oldKey];
    }
  }
  writeJson(JOBS_FILE, jobsStore);
  return id;
}

function recordInterest(title, channel = '') {
  if (title) {
    userInterests.history = [title, ...userInterests.history.filter((t) => t !== title)].slice(0, 25);
  }
  if (channel) {
    userInterests.channels = [channel, ...userInterests.channels.filter((c) => c !== channel)].slice(0, 20);
  }
  writeJson(INTERESTS_FILE, userInterests);
}

// تعقيم النصوص لوضع Markdown في تليكرام لمنع خطأ can't parse entities
function escapeMd(text) {
  return String(text || '').replace(/([_*`\[])/g, '\\$1');
}

// تقصير أسماء الملفات المؤقتة بأمان لمنع خطأ ENAMETOOLONG في لينكس
function safeTempFilename(rawName, maxBytes = 100) {
  const cleaned = String(rawName || 'file').replace(/[\\/:*?"<>|\x00-\x1f]/g, '_').trim() || 'file';
  const parsed = path.parse(cleaned);
  const ext = parsed.ext.slice(0, 15);
  let base = parsed.name || 'file';
  while (Buffer.byteLength(base + ext, 'utf8') > maxBytes && base.length > 1) {
    base = base.slice(0, -1);
  }
  return `${base}${ext}`;
}

// تقسيم الرسائل الطويلة تلقائياً لتجنب حد 4096 حرف في تليكرام
async function sendLongMessage(chatId, text, extra = {}) {
  const content = String(text || '').trim();
  if (!content) return;
  const MAX_LEN = 3950;
  if (content.length <= MAX_LEN) {
    return bot.api.sendMessage(chatId, content, extra);
  }

  const chunks = [];
  let remaining = content;
  while (remaining.length > MAX_LEN) {
    let splitIdx = remaining.lastIndexOf('\n', MAX_LEN);
    if (splitIdx < MAX_LEN * 0.5) splitIdx = remaining.lastIndexOf(' ', MAX_LEN);
    if (splitIdx < MAX_LEN * 0.5) splitIdx = MAX_LEN;
    chunks.push(remaining.slice(0, splitIdx).trim());
    remaining = remaining.slice(splitIdx).trim();
  }
  if (remaining) chunks.push(remaining);

  for (let i = 0; i < chunks.length; i++) {
    const isLast = i === chunks.length - 1;
    await bot.api.sendMessage(chatId, chunks[i], isLast ? extra : {});
  }
}

// Fetch بمهلة اتصال فقط (تُلغى بمجرد وصول الترويسات حتى لا ينقطع تحميل الملفات الكبيرة)
async function fetchWithConnectTimeout(url, options = {}, connectTimeoutMs = 30000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), connectTimeoutMs);
  try {
    const res = await fetch(url, { ...options, signal: controller.signal });
    clearTimeout(timer);
    return res;
  } catch (err) {
    clearTimeout(timer);
    throw err;
  }
}

const HAS_YT_COOKIES = () => fs.existsSync('/tmp/cookies.txt');
const HAS_TT_COOKIES = () => fs.existsSync('/tmp/tt_cookies.txt');

const CHROME_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36';

function parseNetscapeCookiesForBrowser(filePath) {
  if (!fs.existsSync(filePath)) return [];
  const lines = fs.readFileSync(filePath, 'utf8').split('\n');
  const cookies = [];
  for (const line of lines) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith('#')) continue;
    const parts = trimmed.split('\t');
    if (parts.length < 7) continue;
    const domain = parts[0].trim();
    const cookiePath = parts[2].trim() || '/';
    const secure = parts[3].trim().toUpperCase() === 'TRUE';
    const expNum = Number(parts[4].trim());
    const name = parts[5].trim();
    const value = parts[6].trim();
    if (!domain || !name) continue;
    cookies.push({
      name,
      value,
      domain,
      path: cookiePath,
      secure,
      httpOnly: false,
      ...(expNum > 0 ? { expires: expNum } : {})
    });
  }
  return cookies;
}

function buildCookieHeader(filePath, domainFilter) {
  if (!fs.existsSync(filePath)) return '';
  const lines = fs.readFileSync(filePath, 'utf8').split('\n');
  const pairs = [];
  for (const line of lines) {
    if (!line || line.startsWith('#')) continue;
    const parts = line.split('\t');
    if (parts.length >= 7 && parts[0].includes(domainFilter)) {
      pairs.push(`${parts[5].trim()}=${parts[6].trim()}`);
    }
  }
  return pairs.join('; ');
}

let sharedBrowser = null;
async function getPlaywrightBrowser() {
  if (sharedBrowser && sharedBrowser.isConnected()) return sharedBrowser;
  const { chromium } = require('playwright');
  sharedBrowser = await chromium.launch({
    headless: true,
    args: [
      '--no-sandbox',
      '--disable-setuid-sandbox',
      '--disable-dev-shm-usage',
      '--disable-blink-features=AutomationControlled'
    ]
  });
  sharedBrowser.on('disconnected', () => {
    sharedBrowser = null;
  });
  return sharedBrowser;
}

const BASE_YTDLP_ARGS = [
  '--no-warnings',
  '--no-playlist',
  '--force-ipv4',
  '--socket-timeout', '15',
  '--retries', '3',
  '--fragment-retries', '3',
  '--concurrent-fragments', '4',
  '--js-runtimes', 'node'
];

function execCmd(bin, args, timeoutMs = 1000 * 60 * 12) {
  return new Promise((resolve, reject) => {
    execFile(bin, args, { maxBuffer: 1024 * 1024 * 35, timeout: timeoutMs }, (err, stdout, stderr) => {
      if (err) {
        const cleanErr = (stderr || err.message || '')
          .split('\n')
          .filter((l) => !l.startsWith('WARNING:'))
          .join('\n')
          .trim();
        return reject(new Error(cleanErr || err.message));
      }
      resolve(stdout);
    });
  });
}

async function runYtDlp(args, { cookieType = 'yt', extraArgs = [], timeoutMs = 1000 * 60 * 12 } = {}) {
  let cookieArgs = [];
  if (cookieType === 'yt' && HAS_YT_COOKIES()) cookieArgs = ['--cookies', '/tmp/cookies.txt'];
  if (cookieType === 'tt' && HAS_TT_COOKIES()) cookieArgs = ['--cookies', '/tmp/tt_cookies.txt'];

  try {
    return await execCmd('yt-dlp', [...BASE_YTDLP_ARGS, ...cookieArgs, ...extraArgs, ...args], timeoutMs);
  } catch (err) {
    // في حال عدم توفر curl_cffi في السيرفر وفشل خيار --impersonate، أعد المحاولة بدونه تلقائياً
    if (extraArgs.includes('--impersonate') && /impersonate/i.test(err.message)) {
      const filteredExtra = [];
      for (let i = 0; i < extraArgs.length; i++) {
        if (extraArgs[i] === '--impersonate') {
          i++;
          continue;
        }
        filteredExtra.push(extraArgs[i]);
      }
      return execCmd('yt-dlp', [...BASE_YTDLP_ARGS, ...cookieArgs, ...filteredExtra, ...args], timeoutMs);
    }
    throw err;
  }
}

// =========================================================================
// نظام Gemini المحدث بنماذج 2026 النشطة مع التراجع التلقائي
// =========================================================================
async function askGemini(prompt, { model = 'gemini-3.5-flash-lite', jsonMode = false, timeoutMs = 25000, inlineFile = null } = {}) {
  const apiKey = (process.env.GEMINI_API_KEY || '').trim();
  if (!apiKey) return null;

  const parts = [];
  if (inlineFile && inlineFile.base64 && inlineFile.mimeType) {
    parts.push({
      inlineData: {
        mimeType: inlineFile.mimeType,
        data: inlineFile.base64
      }
    });
  }
  parts.push({ text: prompt });

  const callModel = async (targetModel) => {
    const url = `https://generativelanguage.googleapis.com/v1beta/models/${targetModel}:generateContent?key=${encodeURIComponent(apiKey)}`;
    const body = {
      contents: [{ parts }],
      generationConfig: {
        temperature: 0.25,
        ...(jsonMode ? { responseMimeType: 'application/json' } : {})
      }
    };

    const res = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs)
    });

    if (!res.ok) {
      const errBody = await res.text().catch(() => '');
      console.warn(`[GEMINI_WARN] ${targetModel} HTTP ${res.status}: ${errBody.slice(0, 180)}`);
      return null;
    }
    const data = await res.json();
    return (data?.candidates?.[0]?.content?.parts?.[0]?.text || '').trim() || null;
  };

  // ترتيب النماذج النشطة حالياً لضمان العمل على الحسابات المجانية والمدفوعة
  const fallbackChain = Array.from(new Set([
    model,
    'gemini-4-hydrogen',
    'gemini-3.8-flash',
    'gemini-3.5-flash-lite'
  ]));

  for (const candidateModel of fallbackChain) {
    try {
      const result = await callModel(candidateModel);
      if (result) return result;
    } catch (err) {
      console.warn(`[GEMINI_ERR] ${candidateModel}:`, err.message);
    }
  }
  return null;
}

async function getYouTubeSuggestions(query) {
  try {
    const url = `https://suggestqueries.google.com/complete/search?client=firefox&ds=yt&q=${encodeURIComponent(query)}`;
    const res = await fetch(url, { signal: AbortSignal.timeout(5000) });
    if (!res.ok) return [];
    const data = await res.json();
    return Array.isArray(data?.[1]) ? data[1].filter((s) => typeof s === 'string' && s.trim()) : [];
  } catch (_) {
    return [];
  }
}

function cleanup(targets) {
  const list = Array.isArray(targets) ? targets : [targets];
  for (const f of list) {
    if (f && fs.existsSync(f)) {
      try { fs.unlinkSync(f); } catch (_) {}
    }
  }
}

// تنظيف دوري للملفات المؤقتة القديمة في /tmp كل 30 دقيقة
setInterval(() => {
  try {
    const now = Date.now();
    const maxAgeMs = 45 * 60 * 1000;
    for (const file of fs.readdirSync('/tmp')) {
      if (/^(?:dl_|br_|translated_|part_|reel_|audio_|video_|src_)/.test(file)) {
        const full = path.join('/tmp', file);
        const stat = fs.statSync(full);
        if (now - stat.mtimeMs > maxAgeMs) {
          fs.unlinkSync(full);
        }
      }
    }
  } catch (_) {}
}, 30 * 60 * 1000);

function formatDuration(sec) {
  if (!sec || isNaN(sec)) return 'غير محدد';
  const total = Math.floor(sec);
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  if (h > 0) return `${h}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
  return `${m}:${String(s).padStart(2, '0')}`;
}

function secToHms(totalSec) {
  const t = Math.max(0, Math.floor(totalSec));
  const h = Math.floor(t / 3600);
  const m = Math.floor((t % 3600) / 60);
  const s = t % 60;
  return `${String(h).padStart(2, '0')}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}

function normalizeTimestamp(ts) {
  const parts = ts.trim().split(':').map((p) => p.padStart(2, '0'));
  if (parts.length === 2) return `00:${parts[0]}:${parts[1]}`;
  if (parts.length === 3) return `${parts[0]}:${parts[1]}:${parts[2]}`;
  return ts;
}

function formatViews(num) {
  if (!num || isNaN(num)) return '';
  const n = Number(num);
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`;
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}K`;
  return String(n);
}

function formatUploadDateExact(v) {
  let uploadMs = 0;
  if (v.timestamp && !isNaN(v.timestamp)) {
    uploadMs = Number(v.timestamp) * 1000;
  } else if (v.release_timestamp && !isNaN(v.release_timestamp)) {
    uploadMs = Number(v.release_timestamp) * 1000;
  } else if (v.upload_date && /^\d{8}$/.test(String(v.upload_date))) {
    const s = String(v.upload_date);
    uploadMs = Date.UTC(Number(s.slice(0, 4)), Number(s.slice(4, 6)) - 1, Number(s.slice(6, 8)));
  } else if (v.published) {
    const parsed = Date.parse(v.published);
    if (!isNaN(parsed)) uploadMs = parsed;
  }

  if (!uploadMs) {
    return v.is_live ? '🔴 بث مباشر الآن' : 'حديثاً';
  }

  const d = new Date(uploadMs);
  const monthsAr = ['يناير', 'فبراير', 'مارس', 'أبريل', 'مايو', 'يونيو', 'يوليو', 'أغسطس', 'سبتمبر', 'أكتوبر', 'نوفمبر', 'ديسمبر'];
  const exactStr = `${d.getUTCDate()} ${monthsAr[d.getUTCMonth()]} ${d.getUTCFullYear()}`;

  const diffSec = Math.max(0, Math.floor((Date.now() - uploadMs) / 1000));
  const mins = Math.floor(diffSec / 60);
  const hours = Math.floor(diffSec / 3600);
  const days = Math.floor(diffSec / 86400);
  const months = Math.floor(days / 30);
  const years = Math.floor(days / 365);

  let rel = '';
  if (mins < 60) rel = `قبل ${Math.max(1, mins)} دقيقة`;
  else if (hours < 24) rel = hours === 1 ? 'قبل ساعة' : hours === 2 ? 'قبل ساعتين' : `قبل ${hours} ساعات`;
  else if (days < 30) rel = days === 1 ? 'قبل يوم' : days === 2 ? 'قبل يومين' : `قبل ${days} أيام`;
  else if (months < 12) rel = months === 1 ? 'قبل شهر' : months === 2 ? 'قبل شهرين' : `قبل ${months} أشهر`;
  else rel = years === 1 ? 'قبل سنة' : years === 2 ? 'قبل سنتين' : `قبل ${years} سنوات`;

  return `${rel} (${exactStr})`;
}

// =========================================================================
// 1. محلل وساحب أي ملف مباشر أو رابط تحميل من أي موقع بالعالم (لحد 2GB)
// =========================================================================
function extractFilenameFromHeaders(res, fallbackUrl) {
  const disp = res.headers.get('content-disposition') || '';
  let fileName = '';

  const utfMatch = disp.match(/filename\*=UTF-8''([^;]+)/i);
  if (utfMatch) {
    try {
      fileName = decodeURIComponent(utfMatch[1].trim().replace(/^["']|["']$/g, ''));
    } catch (_) {}
  }
  if (!fileName) {
    const stdMatch = disp.match(/filename="?([^";]+)"?/i);
    if (stdMatch) {
      try {
        fileName = decodeURIComponent(stdMatch[1].trim());
      } catch (_) {
        fileName = stdMatch[1].trim();
      }
    }
  }
  if (!fileName) {
    try {
      const parsedUrl = new URL(res.url || fallbackUrl);
      const base = decodeURIComponent(path.basename(parsedUrl.pathname) || '');
      if (base && base !== 'download' && base !== 'file') fileName = base;
    } catch (_) {}
  }

  fileName = (fileName || 'downloaded_file').replace(/[\\/:*?"<>|\x00-\x1f]/g, '_');

  const ct = (res.headers.get('content-type') || '').toLowerCase();
  if (!path.extname(fileName)) {
    if (ct.includes('android.package-archive') || ct.includes('vnd.android')) fileName += '.apk';
    else if (ct.includes('zip')) fileName += '.zip';
    else if (ct.includes('pdf')) fileName += '.pdf';
    else if (ct.includes('rar')) fileName += '.rar';
    else if (ct.includes('7z')) fileName += '.7z';
    else if (ct.includes('msword') || ct.includes('wordprocessingml')) fileName += '.docx';
    else if (ct.includes('presentationml')) fileName += '.pptx';
    else if (ct.includes('spreadsheetml')) fileName += '.xlsx';
    else if (ct.includes('octet-stream')) fileName += '.bin';
    else if (ct.includes('mp4')) fileName += '.mp4';
    else if (ct.includes('mpeg') || ct.includes('mp3')) fileName += '.mp3';
  }

  return fileName;
}

async function sendLocalFileToTelegram(chatId, tempFile, fileName, waitMsgId = null) {
  const sizeMB = fs.statSync(tempFile).size / (1024 * 1024);
  const maxAllowedMB = USE_LOCAL_API ? 1950 : 48;

  if (sizeMB <= maxAllowedMB) {
    await bot.api.sendDocument(chatId, new InputFile(tempFile, fileName), {
      caption: `📦 *${escapeMd(fileName)}*\n💾 الحجم: ${sizeMB.toFixed(2)} MB`,
      parse_mode: 'Markdown'
    });
    if (waitMsgId) await bot.api.deleteMessage(chatId, waitMsgId).catch(() => {});
    return;
  }

  if (waitMsgId) await bot.api.deleteMessage(chatId, waitMsgId).catch(() => {});
  await bot.api.sendMessage(
    chatId,
    `⚠️ حجم الملف (${sizeMB.toFixed(1)} MB) يتجاوز الحد الأقصى المسموح حالياً (${maxAllowedMB} MB).`
  );
}

async function tryAnalyzeAndDownloadAnyFile(chatId, rawUrl, depth = 0) {
  if (depth > 2) return false;
  let targetUrl = rawUrl.trim();

  // تطبيع روابط Pixeldrain
  const pdUserMatch = targetUrl.match(/^https?:\/\/(?:www\.)?pixeldrain\.(?:com|net)\/u\/([a-zA-Z0-9_-]+)/i);
  if (pdUserMatch) {
    targetUrl = `https://pixeldrain.com/api/file/${pdUserMatch[1]}?download`;
  }

  // تطبيع روابط Google Drive المباشرة
  const gdriveMatch = targetUrl.match(/drive\.google\.com\/file\/d\/([a-zA-Z0-9_-]+)/i);
  if (gdriveMatch) {
    targetUrl = `https://drive.usercontent.google.com/download?id=${gdriveMatch[1]}&export=download&confirm=t`;
  }

  const isKnownStreamingPlatform = /(?:youtube\.com|youtu\.be|kick\.com|tiktok\.com|instagram\.com|facebook\.com|fb\.watch|twitter\.com|x\.com|vimeo\.com|dailymotion\.com|twitch\.tv|soundcloud\.com)/i.test(targetUrl);
  const hasExplicitFileExt = /\.(zip|rar|7z|apk|xapk|ipa|pdf|doc|docx|ppt|pptx|xls|xlsx|txt|csv|json|exe|msi|dmg|iso|deb|rpm|tar|gz|bin|img|mp3|m4a|wav|aac|ogg|flac|mp4|mkv|avi|mov|webm|ts)(\?.*)?$/i.test(targetUrl);

  if (isKnownStreamingPlatform && !hasExplicitFileExt) return false;

  // المحاولة 1: السحب المباشر عبر HTTP Fetch بدون قطع أثناء تدفق الملف
  try {
    const res = await fetchWithConnectTimeout(targetUrl, {
      redirect: 'follow',
      headers: {
        'User-Agent': CHROME_UA,
        'Accept': '*/*'
      }
    }, 30000);

    if (res.ok && res.body) {
      const cType = (res.headers.get('content-type') || '').toLowerCase();
      const cDisp = (res.headers.get('content-disposition') || '').toLowerCase();
      const isHtmlPage = cType.includes('text/html') && !cDisp.includes('attachment') && !cDisp.includes('filename=');

      if (!isHtmlPage) {
        const fileName = extractFilenameFromHeaders(res, targetUrl);
        const tempFile = `/tmp/dl_${Date.now()}_${safeTempFilename(fileName)}`;
        const waitMsg = await bot.api.sendMessage(
          chatId,
          `📥 جاي أحلّل وأسحب الملف:\n*${escapeMd(fileName)}* ...`,
          { parse_mode: 'Markdown' }
        );

        try {
          await pipeline(Readable.fromWeb(res.body), fs.createWriteStream(tempFile));
          await sendLocalFileToTelegram(chatId, tempFile, fileName, waitMsg.message_id);
          cleanup(tempFile);
          return true;
        } catch (dlErr) {
          cleanup(tempFile);
          await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
          throw dlErr;
        }
      } else {
        const htmlText = await res.text().catch(() => '');
        const directLinkMatch =
          htmlText.match(/href="(https?:\/\/download\d*\.mediafire\.com\/[^"]+)"/i) ||
          htmlText.match(/id="downloadButton"[^>]*href="([^"]+)"/i) ||
          htmlText.match(/href="(https?:\/\/[^"]+\.(?:apk|zip|rar|7z|pdf|ipa|exe|mp4|mp3)[^"]*)"/i);

        if (directLinkMatch && directLinkMatch[1]) {
          const resolvedUrl = new URL(directLinkMatch[1], targetUrl).href;
          return tryAnalyzeAndDownloadAnyFile(chatId, resolvedUrl, depth + 1);
        }
      }
    } else if (res.body) {
      await res.body.cancel().catch(() => {});
    }
  } catch (err) {
    console.error('[FETCH_FILE_ERR]', err.message);
  }

  // المحاولة 2: فتح الرابط بمتصفح Chromium إذا كان يتطلب نقرة تحميل أو جافاسكربت
  if (hasExplicitFileExt || /pixeldrain\.(?:com|net)|mediafire\.com|mega\.nz|dropbox\.com|sourceforge\.net|github\.com\/.*\/releases/i.test(targetUrl)) {
    let context = null;
    const waitMsg = await bot.api.sendMessage(chatId, '🌐 جاي أفتح الرابط بالمتصفح لسحب الملف...');
    try {
      const browser = await getPlaywrightBrowser();
      context = await browser.newContext({ userAgent: CHROME_UA, acceptDownloads: true });
      const page = await context.newPage();

      const downloadPromise = page.waitForEvent('download', { timeout: 25000 }).catch(() => null);
      await page.goto(targetUrl, { waitUntil: 'domcontentloaded', timeout: 25000 }).catch(() => {});

      let download = await downloadPromise;
      if (!download) {
        const btn = page.locator('a[download], a[href*="download"], button:has-text("Download"), a:has-text("Download")').first();
        if (await btn.count().catch(() => 0)) {
          const dl2 = page.waitForEvent('download', { timeout: 20000 }).catch(() => null);
          await btn.click().catch(() => {});
          download = await dl2;
        }
      }

      if (download) {
        const suggestedName = (download.suggestedFilename() || 'downloaded_file').replace(/[\\/:*?"<>|\x00-\x1f]/g, '_');
        const tempFile = `/tmp/br_${Date.now()}_${safeTempFilename(suggestedName)}`;
        await download.saveAs(tempFile);
        await sendLocalFileToTelegram(chatId, tempFile, suggestedName, waitMsg.message_id);
        cleanup(tempFile);
        return true;
      }
    } catch (brErr) {
      console.error('[BROWSER_FILE_ERR]', brErr.message);
    } finally {
      await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
      if (context) await context.close().catch(() => {});
    }
  }

  return false;
}

// =========================================================================
// 2. نظام ترجمة الملازم والملفات الذكي (مباشر + مختلط + ملخص) وإخراج PDF
// =========================================================================
function escapeHtml(str) {
  return String(str || '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function detectIsArabic(text) {
  const arChars = (text.match(/[\u0600-\u06FF]/g) || []).length;
  const enChars = (text.match(/[a-zA-Z]/g) || []).length;
  return arChars >= enChars;
}

async function generateFormattedPdfFromSections(sections, { mode, targetLang, docTitle, outPdfPath }) {
  const blocksHtml = sections.map((sec) => {
    const heading = sec.heading ? `<div class="sec-title">${escapeHtml(sec.heading)}</div>` : '';
    const origDir = detectIsArabic(sec.original) ? 'rtl' : 'ltr';
    const transDir = detectIsArabic(sec.translated) ? 'rtl' : 'ltr';

    if (mode === 'bilingual') {
      return `
        <div class="card">
          ${heading}
          <div class="orig-box" dir="${origDir}">${escapeHtml(sec.original).replace(/\n/g, '<br>')}</div>
          <div class="trans-box" dir="${transDir}">${escapeHtml(sec.translated).replace(/\n/g, '<br>')}</div>
        </div>
      `;
    }

    return `
      <div class="card">
        ${heading}
        <div class="single-box" dir="${transDir}">${escapeHtml(sec.translated).replace(/\n/g, '<br>')}</div>
      </div>
    `;
  }).join('\n');

  const subtitleLabel =
    mode === 'bilingual'
      ? 'الترجمة المختلطة (النص الأصلي مع الترجمة أسفله)'
      : mode === 'summary'
        ? `الملخص المترجم (${targetLang === 'ar' ? 'العربية' : 'English'})`
        : `الترجمة الكاملة (${targetLang === 'ar' ? 'العربية' : 'English'})`;

  const htmlContent = `<!DOCTYPE html>
<html lang="ar">
<head>
<meta charset="UTF-8">
<style>
  @import url('https://fonts.googleapis.com/css2?family=Tajawal:wght@400;500;700&display=swap');
  * { box-sizing: border-box; }
  body {
    font-family: 'Tajawal', 'Noto Sans Arabic', 'DejaVu Sans', Tahoma, Arial, sans-serif;
    margin: 0;
    padding: 24px 28px;
    color: #111827;
    background: #ffffff;
    line-height: 1.75;
    font-size: 14.5px;
  }
  .header {
    border-bottom: 3px solid #1e3a8a;
    padding-bottom: 12px;
    margin-bottom: 20px;
    text-align: center;
  }
  .header h1 {
    margin: 0 0 6px 0;
    font-size: 20px;
    color: #1e3a8a;
  }
  .header p {
    margin: 0;
    font-size: 13px;
    color: #4b5563;
  }
  .card {
    margin-bottom: 16px;
    padding: 12px 14px;
    border: 1px solid #e5e7eb;
    border-radius: 8px;
    page-break-inside: avoid;
    background: #fafafa;
  }
  .sec-title {
    font-weight: 700;
    font-size: 15.5px;
    color: #0f172a;
    margin-bottom: 8px;
    border-bottom: 1px dashed #cbd5e1;
    padding-bottom: 4px;
  }
  .orig-box {
    color: #1f2937;
    font-weight: 500;
    padding-bottom: 8px;
    margin-bottom: 8px;
    border-bottom: 1px solid #dbeafe;
  }
  .trans-box {
    color: #1e40af;
    background: #eff6ff;
    padding: 8px 10px;
    border-radius: 6px;
    border-right: 3px solid #2563eb;
  }
  .single-box {
    color: #111827;
  }
</style>
</head>
<body>
  <div class="header">
    <h1>${escapeHtml(docTitle)}</h1>
    <p>${escapeHtml(subtitleLabel)}</p>
  </div>
  ${blocksHtml}
</body>
</html>`;

  const browser = await getPlaywrightBrowser();
  const page = await browser.newPage();
  try {
    await page.setContent(htmlContent, { waitUntil: 'load', timeout: 12000 }).catch(() => {});
    await page.pdf({
      path: outPdfPath,
      format: 'A4',
      printBackground: true,
      margin: { top: '16mm', bottom: '16mm', left: '14mm', right: '14mm' }
    });
  } finally {
    await page.close().catch(() => {});
  }
}

async function processDocumentTranslationJob(chatId, docJob, { mode, targetLang }) {
  const waitMsg = await bot.api.sendMessage(
    chatId,
    '⏳ جاي أقرأ الملزمة وأترجمها بدقة عالية وأولّد ملف PDF منسق، انتظر لحظات...'
  );

  const outPdfPath = `/tmp/translated_${Date.now()}.pdf`;
  try {
    const fileBuf = fs.readFileSync(docJob.localPath);
    const base64Data = fileBuf.toString('base64');

    const langInstruction =
      targetLang === 'en'
        ? 'Translate into clear, accurate academic English.'
        : 'ترجم إلى اللغة العربية الأكاديمية الفصيحة والواضحة مع الحفاظ على المصطلحات العلمية الدقيقة.';

    const modeInstruction =
      mode === 'summary'
        ? `لخّص أهم الأفكار والتعاريف والقوانين والنقاط الجوهرية في هذا المستند بشكل منظم ومرتب، ثم قدّم الترجمة (${langInstruction}).`
        : mode === 'bilingual'
          ? `قسّم محتوى المستند إلى فقرات أو مقاطع متسلسلة منطقياً. لكل مقطع ضع النص الأصلي باللغة الأم كما هو تماماً في حقل "original"، وضع ترجمته الدقيقة والمطابقة له في حقل "translated" (${langInstruction}). لا تحذف أي فقرة.`
          : `استخرج كل محتوى المستند بالكامل فقرة بفقرة وترجمه ترجمة دقيقة وشاملة (${langInstruction}).`;

    const prompt =
      `أنت مترجم أكاديمي محترف متخصص في ترجمة الملازم الجامعية والكتب العلمية.\n` +
      `${modeInstruction}\n\n` +
      `أرجع النتيجة بصيغة JSON فقط بهذا الهيكل الصارم بدون أي نص إضافي:\n` +
      `{"title":"عنوان مناسب للملف","sections":[{"heading":"عنوان فرعي إن وجد أو فارغ","original":"النص الأصلي باللغة الأم","translated":"النص المترجم"}]}`;

    const aiJsonRaw = await askGemini(prompt, {
      model: 'gemini-4-hydrogen',
      jsonMode: true,
      timeoutMs: 110000,
      inlineFile: {
        base64: base64Data,
        mimeType: docJob.mimeType
      }
    });

    if (!aiJsonRaw) {
      throw new Error('لم يصل رد من نموذج الترجمة، تأكد أن حجم الملزمة أقل من 20MB ومفتاح Gemini فعال.');
    }

    let parsed;
    try {
      parsed = JSON.parse(aiJsonRaw);
    } catch (_) {
      const cleaned = aiJsonRaw.replace(/^```json\s*/i, '').replace(/```$/i, '').trim();
      parsed = JSON.parse(cleaned);
    }

    const sections = Array.isArray(parsed?.sections) ? parsed.sections : [];
    if (!sections.length) {
      throw new Error('تعذر استخراج النصوص من هذه الملزمة.');
    }

    const docTitle = parsed.title || docJob.fileName || 'الملف المترجم';
    await generateFormattedPdfFromSections(sections, {
      mode,
      targetLang,
      docTitle,
      outPdfPath
    });

    const suffix =
      mode === 'bilingual'
        ? 'مختلط_اصلي_ومترجم'
        : mode === 'summary'
          ? `ملخص_${targetLang === 'ar' ? 'عربي' : 'انكليزي'}`
          : `مترجم_${targetLang === 'ar' ? 'عربي' : 'انكليزي'}`;

    const cleanBase = path.parse(docJob.fileName || 'document').name.replace(/[\\/:*?"<>|\x00-\x1f]/g, '_');
    const finalPdfName = `${cleanBase}_${suffix}.pdf`;

    await bot.api.sendDocument(chatId, new InputFile(outPdfPath, finalPdfName), {
      caption:
        `✅ *تمت ترجمة الملزمة وتجهيز ملف PDF بنجاح!*\n` +
        `📄 الملف: *${escapeMd(finalPdfName)}*\n` +
        `📑 عدد المقاطع: ${sections.length}`,
      parse_mode: 'Markdown'
    });
  } catch (err) {
    console.error('[DOC_TRANS_ERR]', err.message);
    await bot.api.sendMessage(
      chatId,
      `❌ صار خلل أثناء ترجمة الملف:\n${err.message.slice(0, 220)}\n\n💡 تأكد أن الملف بصيغة PDF أو صورة واضحة وحجمه أقل من 20 ميجابايت.`
    );
  } finally {
    await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
    cleanup(outPdfPath);
  }
}

async function getVideoDurationSec(filePath) {
  try {
    const out = await execCmd('ffprobe', [
      '-v', 'error',
      '-show_entries', 'format=duration',
      '-of', 'default=noprint_wrappers=1:nokey=1',
      filePath
    ], 15000);
    return parseFloat(out.trim()) || 0;
  } catch (_) {
    return 0;
  }
}

async function splitVideoFile(inputPath, segmentSec, idPrefix) {
  const pattern = `/tmp/part_${idPrefix}_%03d.mp4`;
  await execCmd('ffmpeg', [
    '-y',
    '-i', inputPath,
    '-c', 'copy',
    '-map', '0',
    '-f', 'segment',
    '-segment_time', String(segmentSec),
    '-reset_timestamps', '1',
    '-movflags', '+faststart',
    pattern
  ], 1000 * 60 * 6);

  return fs.readdirSync('/tmp')
    .filter((f) => f.startsWith(`part_${idPrefix}_`) && f.endsWith('.mp4'))
    .sort()
    .map((f) => `/tmp/${f}`);
}

function parseModifiers(rawMod) {
  const text = (rawMod || '').trim();
  let quality = '480';
  let splitMode = 'auto';
  let section = '';
  let sectionLabel = '';
  let hasExplicitQuality = false;

  const explicitRange = text.match(/(\d{1,2}:\d{2}(?::\d{2})?)\s*[-–—]\s*(\d{1,2}:\d{2}(?::\d{2})?)/);
  if (explicitRange) {
    const start = normalizeTimestamp(explicitRange[1]);
    const end = normalizeTimestamp(explicitRange[2]);
    section = `*${start}-${end}`;
    sectionLabel = `من ${start} إلى ${end}`;
  }

  if (!section) {
    if (/(?:اول|أول)\s+(?:نص|نصف)\s+(?:ساعة|ساعه)/i.test(text)) {
      section = '*00:00:00-00:30:00';
      sectionLabel = 'أول 30 دقيقة';
    } else if (/(?:اول|أول)\s+(?:ساعتين)/i.test(text)) {
      section = '*00:00:00-02:00:00';
      sectionLabel = 'أول ساعتين';
    } else if (/(?:اول|أول)\s+(?:ساعة|ساعه)(?!\s*\d)/i.test(text)) {
      section = '*00:00:00-01:00:00';
      sectionLabel = 'أول ساعة';
    } else {
      const firstHours = text.match(/(?:اول|أول)\s+(\d+(?:\.\d+)?)\s*(?:ساعات|ساعه|ساعة|س)/i);
      if (firstHours) {
        const hrs = parseFloat(firstHours[1]);
        const end = secToHms(hrs * 3600);
        section = `*00:00:00-${end}`;
        sectionLabel = `أول ${hrs} ساعات`;
      }
    }
  }

  if (!section) {
    const firstMins = text.match(/(?:اول|أول)\s+(\d+)\s*(?:دقيقة|دقيقه|دقائق|دقايق|د)/i);
    if (firstMins) {
      const mins = parseInt(firstMins[1], 10);
      const end = secToHms(mins * 60);
      section = `*00:00:00-${end}`;
      sectionLabel = `أول ${mins} دقيقة`;
    }
  }

  if (!section) {
    const fromToHours = text.match(/من\s*(?:الساعة|الساعه|ساعة|ساعه)?\s*(\d+(?:\.\d+)?)\s*(?:الى|إلى|ل)\s*(?:الساعة|الساعه|ساعة|ساعه)?\s*(\d+(?:\.\d+)?)\s*(?:ساعات|ساعة|ساعه)?/i);
    if (fromToHours) {
      const h1 = parseFloat(fromToHours[1]);
      const h2 = parseFloat(fromToHours[2]);
      if (h2 > h1) {
        const start = secToHms(h1 * 3600);
        const end = secToHms(h2 * 3600);
        section = `*${start}-${end}`;
        sectionLabel = `من الساعة ${h1} إلى ${h2}`;
      }
    }
  }

  const tokens = text
    .toLowerCase()
    .replace(/([عفقصك])/g, ' $1 ')
    .trim()
    .split(/\s+/)
    .filter(Boolean);

  for (const t of tokens) {
    if (t === 'صوت' || t === 'mp3' || t === 'ص') { quality = 'audio'; hasExplicitQuality = true; }
    else if (t === '360' || t === 'ضعيف') { quality = '360'; hasExplicitQuality = true; }
    else if (t === '480') { quality = '480'; hasExplicitQuality = true; }
    else if (t === '720' || t === 'عالي' || t === 'عالية' || t === 'ع') { quality = '720'; hasExplicitQuality = true; }
    else if (t === '1080' || t === 'فول' || t === 'ف') { quality = '1080'; hasExplicitQuality = true; }
    else if (t === 'مقسم' || t === 'اجزاء' || t === 'أجزاء' || t === 'ق' || t === 'نص') splitMode = 'split';
    else if (t === 'كامل' || t === 'كلها' || t === 'ك') splitMode = 'full';
  }

  return { quality, splitMode, section, sectionLabel, hasExplicitQuality };
}

function mapVideoItem(v) {
  return {
    id: v.id,
    url: v.webpage_url || v.url || (v.id?.length === 11 ? `https://www.youtube.com/watch?v=${v.id}` : ''),
    title: v.title || 'بدون عنوان',
    duration: v.duration || 0,
    uploader: v.uploader || v.channel || v.creator || 'YouTube',
    channelId: v.channel_id || '',
    timestamp: v.timestamp || v.release_timestamp || 0,
    upload_date: v.upload_date || '',
    published: v.published || '',
    viewCount: v.view_count || 0,
    is_live: Boolean(v.is_live)
  };
}

async function fetchYouTubeEntries(ytTarget, limit = 15, extraPlaylistArgs = []) {
  const parseLines = (raw) => {
    const seen = new Set();
    return raw
      .trim()
      .split('\n')
      .map((line) => { try { return JSON.parse(line); } catch (_) { return null; } })
      .filter((v) => {
        if (!v || !v.id || v.id.length !== 11 || !v.title) return false;
        if (seen.has(v.id)) return false;
        seen.add(v.id);
        return true;
      })
      .slice(0, limit)
      .map(mapVideoItem);
  };

  if (extraPlaylistArgs.length === 0) {
    try {
      const raw = await runYtDlp([
        ytTarget,
        '--dump-json',
        '--skip-download',
        '--ignore-errors',
        '--extractor-args', 'youtube:player_skip=webpage,configs,js;skip=hls,dash'
      ], { cookieType: 'yt', timeoutMs: 25000 });
      const items = parseLines(raw);
      if (items.length > 0) return items;
    } catch (_) {}
  }

  const rawFlat = await runYtDlp([
    ytTarget,
    '--dump-json',
    '--flat-playlist',
    '--ignore-errors',
    ...extraPlaylistArgs
  ], { cookieType: 'yt', timeoutMs: 25000 });
  return parseLines(rawFlat);
}

async function smartYouTubeSearch(rawQuery, fetchCount = 15) {
  let usedQuery = rawQuery.trim();
  let correctionNote = '';

  if (usedQuery.length <= 2) {
    const suggestions = await getYouTubeSuggestions(usedQuery);
    if (suggestions.length > 0) {
      usedQuery = suggestions[0];
      correctionNote = `💡 وسّعت البحث تلقائياً إلى: *${escapeMd(usedQuery)}*`;
    }
  }

  try {
    const items = await fetchYouTubeEntries(`ytsearch${fetchCount}:${usedQuery}`, fetchCount);
    if (items.length > 0) return { items, usedQuery, correctionNote };
  } catch (_) {}

  const suggestions = await getYouTubeSuggestions(rawQuery);
  for (const sug of suggestions.slice(0, 2)) {
    if (sug.toLowerCase() === usedQuery.toLowerCase()) continue;
    try {
      const items = await fetchYouTubeEntries(`ytsearch${fetchCount}:${sug}`, fetchCount);
      if (items.length > 0) {
        return {
          items,
          usedQuery: sug,
          correctionNote: `💡 بحثت بأقرب اقتراح من يوتيوب: *${escapeMd(sug)}*`
        };
      }
    } catch (_) {}
  }

  const fixedQuery = await askGemini(
    `المستخدم بحث في يوتيوب عن العبارة التالية ولم تظهر نتائج: "${rawQuery}".\n` +
    `اكتب فقط عبارة البحث الصحيحة والأكثر شهرة في يوتيوب بدون أي شرح أو علامات اقتباس.`
  );

  if (fixedQuery && fixedQuery.toLowerCase() !== usedQuery.toLowerCase()) {
    try {
      const items = await fetchYouTubeEntries(`ytsearch${fetchCount}:${fixedQuery}`, fetchCount);
      if (items.length > 0) {
        return {
          items,
          usedQuery: fixedQuery,
          correctionNote: `🤖 صححت عبارة البحث تلقائياً إلى: *${escapeMd(fixedQuery)}*`
        };
      }
    } catch (_) {}
  }

  return { items: [], usedQuery, correctionNote: '' };
}

async function subscribeRealYouTubeAccount(channelId) {
  if (!HAS_YT_COOKIES() || !channelId) return false;
  try {
    const cookieLines = fs.readFileSync('/tmp/cookies.txt', 'utf8').split('\n');
    const cookiePairs = [];
    let sapisid = '';

    for (const line of cookieLines) {
      if (!line || line.startsWith('#')) continue;
      const parts = line.split('\t');
      if (parts.length >= 7 && parts[0].includes('youtube.com')) {
        const name = parts[5].trim();
        const val = parts[6].trim();
        cookiePairs.push(`${name}=${val}`);
        if (name === 'SAPISID' || name === '__Secure-3PAPISID') sapisid = val;
      }
    }

    if (!sapisid || cookiePairs.length === 0) return false;

    const ts = Math.floor(Date.now() / 1000);
    const origin = 'https://www.youtube.com';
    const hash = crypto.createHash('sha1').update(`${ts} ${sapisid} ${origin}`).digest('hex');

    const res = await fetch('https://www.youtube.com/youtubei/v1/subscription/subscribe?prettyPrint=false', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Cookie': cookiePairs.join('; '),
        'Authorization': `SAPISIDHASH ${ts}_${hash}`,
        'Origin': origin,
        'X-Origin': origin,
        'User-Agent': CHROME_UA
      },
      body: JSON.stringify({
        context: {
          client: { clientName: 'WEB', clientVersion: '2.20261201.00.00' }
        },
        channelIds: [channelId]
      }),
      signal: AbortSignal.timeout(10000)
    });

    return res.ok;
  } catch (_) {
    return false;
  }
}

async function fetchChannelRssVideos(channelId) {
  try {
    const rssUrl = `https://www.youtube.com/feeds/videos.xml?channel_id=${encodeURIComponent(channelId)}`;
    const res = await fetch(rssUrl, { signal: AbortSignal.timeout(10000) });
    if (!res.ok) return [];
    const xml = await res.text();

    const entries = [];
    const entryMatches = xml.match(/<entry>[\s\S]*?<\/entry>/g) || [];
    for (const block of entryMatches) {
      const idMatch = block.match(/<yt:videoId>([^<]+)<\/yt:videoId>/);
      const titleMatch = block.match(/<title>([^<]+)<\/title>/);
      const pubMatch = block.match(/<published>([^<]+)<\/published>/);
      const authorMatch = block.match(/<name>([^<]+)<\/name>/);
      if (idMatch) {
        entries.push({
          id: idMatch[1].trim(),
          title: (titleMatch?.[1] || 'فيديو جديد').replace(/&amp;/g, '&').replace(/&quot;/g, '"').replace(/&#39;/g, "'"),
          published: pubMatch?.[1] || '',
          uploader: authorMatch?.[1] || ''
        });
      }
    }
    return entries;
  } catch (_) {
    return [];
  }
}

async function buildYouTubeRecommendations() {
  const collected = [];
  const seen = new Set();

  const addUnique = (list) => {
    for (const item of list) {
      if (item?.id && !seen.has(item.id)) {
        seen.add(item.id);
        collected.push(item);
      }
    }
  };

  if (HAS_YT_COOKIES()) {
    try {
      const homeItems = await fetchYouTubeEntries('https://www.youtube.com', 10);
      addUnique(homeItems);
    } catch (_) {}
  }

  for (const sub of subscriptions.slice(0, 4)) {
    const rssVids = await fetchChannelRssVideos(sub.channelId);
    addUnique(rssVids.slice(0, 2).map((v) => mapVideoItem({ ...v, uploader: sub.channelName, channel_id: sub.channelId })));
  }

  const seedTopics = [...userInterests.history.slice(0, 6), ...userInterests.channels.slice(0, 4)];
  if (seedTopics.length > 0) {
    const aiQueriesRaw = await askGemini(
      `بناءً على اهتمامات المستخدم التالية في يوتيوب: ${seedTopics.join(' | ')}\n` +
      `اقترح 2 عبارات بحث قصيرة لاكتشاف فيديوهات أو حلقات جديدة وممتعة تناسب ذوقه.\n` +
      `أرجع JSON مصفوفة نصوص فقط مثل: ["عبارة 1", "عبارة 2"]`,
      { jsonMode: true, timeoutMs: 10000 }
    );
    if (aiQueriesRaw) {
      try {
        const queries = JSON.parse(aiQueriesRaw);
        for (const q of queries.slice(0, 2)) {
          const items = await fetchYouTubeEntries(`ytsearch5:${q}`, 5);
          addUnique(items);
        }
      } catch (_) {}
    }
  }

  if (collected.length < 5) {
    const fallbackItems = await fetchYouTubeEntries('ytsearch12:أحدث فيديوهات يوتيوب العراق والعرب', 12);
    addUnique(fallbackItems);
  }

  return collected.slice(0, 15);
}

async function fetchYouTubeRealShortsSequence(seenSet) {
  const results = [];
  const added = new Set();

  const pushShort = (id, title = 'YouTube Short', uploader = 'YouTube Shorts', channelId = '') => {
    if (!id || id.length !== 11 || seenSet.has(id) || added.has(id)) return;
    added.add(id);
    results.push({
      id,
      url: `https://www.youtube.com/shorts/${id}`,
      title,
      uploader,
      channelId,
      duration: 0
    });
  };

  try {
    const cookieHeader = HAS_YT_COOKIES() ? buildCookieHeader('/tmp/cookies.txt', 'youtube.com') : '';
    const res = await fetch('https://www.youtube.com/shorts', {
      headers: {
        'User-Agent': CHROME_UA,
        'Referer': 'https://www.youtube.com/',
        'Accept-Language': 'ar,en-US;q=0.9,en;q=0.8',
        ...(cookieHeader ? { 'Cookie': cookieHeader } : {})
      },
      redirect: 'follow',
      signal: AbortSignal.timeout(15000)
    });

    const finalUrl = res.url || '';
    const firstMatch = finalUrl.match(/\/shorts\/([a-zA-Z0-9_-]{11})/);
    if (firstMatch) pushShort(firstMatch[1]);

    const html = await res.text();
    const apiKeyMatch = html.match(/"INNERTUBE_API_KEY":"([^"]+)"/);
    const seqMatches = [...html.matchAll(/"reelWatchEndpoint":\{"videoId":"([a-zA-Z0-9_-]{11})"[^}]*?"params":"([^"]+)"/g)];
    for (const m of seqMatches) {
      pushShort(m[1]);
    }

    const firstParams = seqMatches[0]?.[2];
    if (apiKeyMatch && firstParams) {
      const seqRes = await fetch(`https://www.youtube.com/youtubei/v1/reel/reel_watch_sequence?key=${apiKeyMatch[1]}&prettyPrint=false`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'User-Agent': CHROME_UA,
          'Referer': finalUrl || 'https://www.youtube.com/shorts',
          'Origin': 'https://www.youtube.com',
          ...(cookieHeader ? { 'Cookie': cookieHeader } : {})
        },
        body: JSON.stringify({
          context: {
            client: {
              clientName: 'WEB',
              clientVersion: '2.20261201.00.00',
              hl: 'ar',
              gl: 'IQ'
            }
          },
          sequenceParams: firstParams
        }),
        signal: AbortSignal.timeout(12000)
      });

      if (seqRes.ok) {
        const seqJson = await seqRes.json();
        const entries = seqJson?.entries || [];
        for (const ent of entries) {
          const ep = ent?.command?.reelWatchEndpoint;
          if (ep?.videoId) {
            const titleText = ep?.overlay?.reelPlayerOverlayRenderer?.reelPlayerHeaderSupportedRenderers?.reelPlayerHeaderRenderer?.reelTitleText?.runs?.[0]?.text || 'YouTube Short';
            const channelText = ep?.overlay?.reelPlayerOverlayRenderer?.reelPlayerHeaderSupportedRenderers?.reelPlayerHeaderRenderer?.channelTitleText?.runs?.[0]?.text || 'YouTube Shorts';
            pushShort(ep.videoId, titleText, channelText);
          }
        }
      }
    }
  } catch (err) {
    console.error('[YT_SHORTS_SEQ_ERR]', err.message);
  }

  if (results.length < 5) {
    let context = null;
    try {
      const browser = await getPlaywrightBrowser();
      context = await browser.newContext({
        userAgent: CHROME_UA,
        locale: 'ar-IQ',
        extraHTTPHeaders: { 'Referer': 'https://www.youtube.com/' }
      });
      if (HAS_YT_COOKIES()) {
        const ytCookies = parseNetscapeCookiesForBrowser('/tmp/cookies.txt');
        if (ytCookies.length) await context.addCookies(ytCookies);
      }

      const page = await context.newPage();
      await page.goto('https://www.youtube.com/shorts', { waitUntil: 'domcontentloaded', timeout: 25000 });
      await page.waitForTimeout(2000);

      for (let step = 0; step < 6; step++) {
        const curUrl = page.url();
        const m = curUrl.match(/\/shorts\/([a-zA-Z0-9_-]{11})/);
        if (m) {
          const pageTitle = await page.title().catch(() => 'YouTube Short');
          pushShort(m[1], pageTitle.replace(/\s*-\s*YouTube\s*$/i, '') || 'YouTube Short');
        }
        await page.keyboard.press('ArrowDown');
        await page.waitForTimeout(1100);
      }
    } catch (err) {
      console.error('[YT_SHORTS_BROWSER_ERR]', err.message);
    } finally {
      if (context) await context.close().catch(() => {});
    }
  }

  if (results.length < 4 && subscriptions.length > 0) {
    for (const sub of subscriptions.slice(0, 3)) {
      try {
        const chShorts = await fetchYouTubeEntries(
          `https://www.youtube.com/channel/${sub.channelId}/shorts`,
          6,
          ['--playlist-end', '6']
        );
        for (const s of chShorts) {
          pushShort(s.id, s.title, sub.channelName, sub.channelId);
        }
      } catch (_) {}
    }
  }

  return results;
}

async function fetchTikTokForYouFeed(seenSet) {
  const results = [];
  const added = new Set();

  const pushTikTok = (id, author, desc, directVideoUrl = '') => {
    const cleanId = String(id || '').trim();
    if (!cleanId || seenSet.has(cleanId) || added.has(cleanId)) return;
    added.add(cleanId);
    const cleanAuthor = (author || 'tiktok').replace(/^@/, '');
    results.push({
      id: cleanId,
      url: `https://www.tiktok.com/@${cleanAuthor}/video/${cleanId}`,
      title: (desc || 'مقطع تيك توك').slice(0, 140),
      uploader: `@${cleanAuthor}`,
      directVideoUrl,
      duration: 0
    });
  };

  let context = null;
  try {
    const browser = await getPlaywrightBrowser();
    context = await browser.newContext({
      userAgent: CHROME_UA,
      viewport: { width: 1280, height: 800 },
      locale: 'ar-IQ',
      extraHTTPHeaders: {
        'Referer': 'https://www.tiktok.com/',
        'Accept-Language': 'ar,en-US;q=0.9,en;q=0.8'
      }
    });

    if (HAS_TT_COOKIES()) {
      const ttCookies = parseNetscapeCookiesForBrowser('/tmp/tt_cookies.txt');
      if (ttCookies.length > 0) {
        await context.addCookies(ttCookies);
      }
    }

    const page = await context.newPage();

    page.on('response', async (response) => {
      try {
        const rUrl = response.url();
        if (rUrl.includes('/api/recommend/item_list') || rUrl.includes('/api/explore/item_list') || rUrl.includes('/api/post/item_list')) {
          const json = await response.json();
          const list = json?.itemList || [];
          for (const item of list) {
            const vidId = item?.id;
            const author = item?.author?.uniqueId || item?.author?.nickname || 'tiktok';
            const desc = item?.desc || 'مقطع تيك توك';
            const playAddr = item?.video?.playAddr || item?.video?.downloadAddr || '';
            pushTikTok(vidId, author, desc, playAddr);
          }
        }
      } catch (_) {}
    });

    const targetFeed = HAS_TT_COOKIES() ? 'https://www.tiktok.com/foryou' : 'https://www.tiktok.com/explore';
    await page.goto(targetFeed, { waitUntil: 'domcontentloaded', timeout: 30000 });
    await page.waitForTimeout(3500);

    for (let i = 0; i < 4; i++) {
      await page.mouse.wheel(0, 1400);
      await page.keyboard.press('ArrowDown').catch(() => {});
      await page.waitForTimeout(1800);

      const domLinks = await page.evaluate(() => {
        const anchors = Array.from(document.querySelectorAll('a[href*="/video/"]'));
        return anchors.map((a) => ({
          href: a.href,
          text: (a.innerText || a.getAttribute('title') || '').trim()
        }));
      }).catch(() => []);

      for (const link of domLinks) {
        const m = link.href.match(/tiktok\.com\/@([^/]+)\/video\/(\d+)/);
        if (m) {
          pushTikTok(m[2], m[1], link.text || 'مقطع تيك توك');
        }
      }

      if (results.length >= 6) break;
    }
  } catch (err) {
    console.error('[TT_PLAYWRIGHT_ERR]', err.message);
  } finally {
    if (context) await context.close().catch(() => {});
  }

  return results;
}

async function refillReelsQueue(platform, seenList = []) {
  const seenSet = new Set(seenList);
  if (platform === 'yt') {
    const items = await fetchYouTubeRealShortsSequence(seenSet);
    for (const it of items) {
      reelsQueue.yt.push(it);
      seenSet.add(it.id);
    }
  } else {
    const items = await fetchTikTokForYouFeed(seenSet);
    for (const it of items) {
      reelsQueue.tt.push(it);
      seenSet.add(it.id);
    }
  }
}

async function downloadTikTokReelFile(item, outFile) {
  try {
    await runYtDlp([
      '-f', 'bv*[ext=mp4]+ba[ext=m4a]/b[ext=mp4]/b',
      '--merge-output-format', 'mp4',
      '--add-header', 'Referer:https://www.tiktok.com/',
      '--postprocessor-args', 'ffmpeg:-movflags +faststart',
      '-o', outFile,
      item.url
    ], {
      cookieType: 'tt',
      extraArgs: ['--impersonate', 'chrome'],
      timeoutMs: 90000
    });
    if (fs.existsSync(outFile) && fs.statSync(outFile).size > 15000) return true;
  } catch (_) {}

  let context = null;
  try {
    const browser = await getPlaywrightBrowser();
    context = await browser.newContext({
      userAgent: CHROME_UA,
      extraHTTPHeaders: { 'Referer': 'https://www.tiktok.com/' }
    });
    if (HAS_TT_COOKIES()) {
      const ttCookies = parseNetscapeCookiesForBrowser('/tmp/tt_cookies.txt');
      if (ttCookies.length) await context.addCookies(ttCookies);
    }

    if (item.directVideoUrl) {
      const apiRes = await context.request.get(item.directVideoUrl, {
        headers: { 'Referer': 'https://www.tiktok.com/' },
        timeout: 45000
      });
      if (apiRes.ok()) {
        const buf = await apiRes.body();
        if (buf.length > 15000) {
          fs.writeFileSync(outFile, buf);
          return true;
        }
      }
    }

    const page = await context.newPage();
    let capturedBuffer = null;
    page.on('response', async (resp) => {
      try {
        const ct = resp.headers()['content-type'] || '';
        if (!capturedBuffer && (ct.includes('video/mp4') || resp.url().includes('mime_type=video_mp4'))) {
          const b = await resp.body();
          if (b.length > 30000) capturedBuffer = b;
        }
      } catch (_) {}
    });

    await page.goto(item.url, { waitUntil: 'domcontentloaded', timeout: 25000 });
    await page.waitForTimeout(4000);
    if (capturedBuffer) {
      fs.writeFileSync(outFile, capturedBuffer);
      return true;
    }
  } catch (err) {
    console.error('[TT_BROWSER_DL_ERR]', err.message);
  } finally {
    if (context) await context.close().catch(() => {});
  }

  return false;
}

const bot = USE_LOCAL_API
  ? new Bot(BOT_TOKEN, { client: { apiRoot: 'http://127.0.0.1:8081' } })
  : new Bot(BOT_TOKEN);

bot.catch((err) => {
  console.error('[GRAMMY_ERR]', err.message);
});

bot.use(async (ctx, next) => {
  const fromId = String(ctx.from?.id || '');
  if (OWNER_IDS.length > 0 && !OWNER_IDS.includes(fromId)) return;
  await next();
});

function getMainMenuKeyboard() {
  return new InlineKeyboard()
    .text('🎬 ريلز وشورتس', 'menu:reels')
    .text('📺 مقترحات يوتيوب', 'menu:feed')
    .row()
    .text('🔔 اشتراكاتي', 'menu:subs')
    .text('💬 دردشة جمناي', 'menu:chat')
    .row()
    .text('📄 ترجمة الملازم PDF', 'menu:translate_help')
    .text('📜 الأوامر', 'menu:help')
    .row()
    .text('🟢 فحص البوت', 'menu:ping');
}

async function sendNextReel(chatId, platform) {
  const state = getChatState(chatId);
  const waitMsg = await bot.api.sendMessage(chatId, '⏳ ثواني، جاي أجهزلك المقطع...');
  if (reelsQueue[platform].length === 0) {
    await refillReelsQueue(platform, state.seenReels);
  }

  const item = reelsQueue[platform].shift();
  if (!item) {
    await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
    const ttMsg =
      `⚠️ تيك توك حظر جلب فيديوهات جديدة حالياً.\n` +
      `تأكد إنو ملف كوكيز تيك توك (*TT_COOKIES*) مستخرج حديثاً من متصفحك (بعد تسجيل الدخول)، أو دز أي رابط فيديو تيك توك مباشرة وأسحبه إلك فوراً.`;
    return bot.api.sendMessage(
      chatId,
      platform === 'tt' ? ttMsg : '❌ ما لكيت مقاطع Shorts جديدة حالياً، جرّب مرة ثانية.',
      { parse_mode: 'Markdown', reply_markup: getMainMenuKeyboard() }
    );
  }

  state.seenReels = [item.id, ...state.seenReels].slice(0, 250);
  saveChatState(chatId);

  const id = Date.now();
  const outFile = `/tmp/reel_${id}.mp4`;
  try {
    const targetUrl = item.url || `https://www.youtube.com/shorts/${item.id}`;
    if (platform === 'yt') {
      await runYtDlp([
        '-f', 'bv*[height<=1280][ext=mp4]+ba[ext=m4a]/b[height<=1280][ext=mp4]/b',
        '--merge-output-format', 'mp4',
        '--add-header', 'Referer:https://www.youtube.com/shorts',
        '--postprocessor-args', 'ffmpeg:-movflags +faststart',
        '-o', outFile,
        targetUrl
      ], {
        cookieType: 'yt',
        timeoutMs: 120000
      });
    } else {
      const ok = await downloadTikTokReelFile(item, outFile);
      if (!ok) throw new Error('TikTok download failed');
    }

    const jobId = saveJob({ url: targetUrl, title: item.title, uploader: item.uploader, channelId: item.channelId });
    const kb = new InlineKeyboard()
      .text('⏭️ المقطع التالي', `reel_next:${platform}`)
      .text('👍 عجبني', `jlike:${jobId}`)
      .row()
      .text('📥 دقات أخرى', `jopt:${jobId}`)
      .text('🏠 الرئيسية', 'menu:home');

    await bot.api.sendVideo(chatId, new InputFile(outFile, 'reel.mp4'), {
      caption: `🎬 ${item.title}\n📺 ${item.uploader}`,
      supports_streaming: true,
      reply_markup: kb
    });
  } catch (_) {
    await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
    cleanup(outFile);
    if (reelsQueue[platform].length > 0) {
      return sendNextReel(chatId, platform);
    }
    return bot.api.sendMessage(chatId, '⚠️ تعذر تحميل هذا المقطع، اضغط التالي أو جرّب مرة ثانية.', {
      reply_markup: new InlineKeyboard().text('⏭️ المقطع التالي', `reel_next:${platform}`).text('🏠 الرئيسية', 'menu:home')
    });
  } finally {
    await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
    cleanup(outFile);
  }
}

async function checkSubscriptionsForNewVideos(manualCheck = false) {
  if (OWNER_IDS.length === 0 || subscriptions.length === 0) return 0;

  let newCount = 0;
  for (const sub of subscriptions) {
    const videos = await fetchChannelRssVideos(sub.channelId);
    if (!videos.length) continue;

    const latest = videos[0];
    if (!sub.lastVideoId) {
      sub.lastVideoId = latest.id;
      writeJson(SUBS_FILE, subscriptions);
      continue;
    }

    if (latest.id !== sub.lastVideoId) {
      sub.lastVideoId = latest.id;
      writeJson(SUBS_FILE, subscriptions);
      newCount++;

      let typeBadge = '🎬 فيديو جديد';
      let durationStr = '';
      try {
        const rawInfo = await runYtDlp([
          `https://www.youtube.com/watch?v=${latest.id}`,
          '--dump-json',
          '--skip-download'
        ], { cookieType: 'yt', timeoutMs: 15000 });
        const info = JSON.parse(rawInfo.trim().split('\n')[0]);
        if (info.is_live) typeBadge = '🔴 بث مباشر الآن';
        if (info.duration) durationStr = `\n⏱ المدة: ${formatDuration(info.duration)}`;
      } catch (_) {}

      const jobId = saveJob({
        url: `https://www.youtube.com/watch?v=${latest.id}`,
        title: latest.title,
        uploader: sub.channelName || latest.uploader
      });

      const kb = new InlineKeyboard()
        .text('📥 خيارات المشاهدة والتحميل', `jopt:${jobId}`);

      const caption =
        `🔔 *إشعار من اشتراكاتك (${typeBadge})*\n` +
        `📺 القناة: *${escapeMd(sub.channelName || latest.uploader)}*\n` +
        `📌 العنوان: *${escapeMd(latest.title)}*${durationStr}\n` +
        `📅 النشر: ${formatUploadDateExact(latest)}`;

      for (const ownerChatId of OWNER_IDS) {
        try {
          await bot.api.sendPhoto(ownerChatId, `https://i.ytimg.com/vi/${latest.id}/hqdefault.jpg`, {
            caption,
            parse_mode: 'Markdown',
            reply_markup: kb
          });
        } catch (_) {
          await bot.api.sendMessage(ownerChatId, caption.replace(/[*\\]/g, ''), { reply_markup: kb }).catch(() => {});
        }
      }
    }
  }

  if (manualCheck && newCount === 0 && OWNER_IDS.length > 0) {
    await bot.api.sendMessage(OWNER_IDS[0], `✅ فحصت كل قنواتك (${subscriptions.length} قناة)، ماكو شي جديد نازل هسه.`).catch(() => {});
  }

  return newCount;
}

async function processMediaDownload(chatId, { url, title = '', uploader = '', quality = '480', splitMode = 'auto', section = '', sectionLabel = '', partNumber = 0, jobId = '' }) {
  const id = Date.now();
  let outFile = '';
  let splitFiles = [];

  if (title) recordInterest(title, uploader);

  const isYouTube = /(?:youtube\.com|youtu\.be)/i.test(url);
  const isKick = /kick\.com/i.test(url);
  const isTikTok = /tiktok\.com/i.test(url);

  const runSmartDownload = async (dlArgs) => {
    if (isKick || isTikTok) {
      try {
        return await runYtDlp(dlArgs, {
          cookieType: isTikTok ? 'tt' : 'none',
          extraArgs: [
            '--impersonate', 'chrome',
            ...(isTikTok ? ['--add-header', 'Referer:https://www.tiktok.com/'] : [])
          ]
        });
      } catch (_) {}
    }

    try {
      return await runYtDlp(dlArgs, { cookieType: isYouTube ? 'yt' : 'none' });
    } catch (firstErr) {
      try {
        return await runYtDlp(dlArgs, {
          cookieType: 'none',
          extraArgs: ['--no-check-certificates', '--impersonate', 'chrome']
        });
      } catch (_) {
        throw firstErr;
      }
    }
  };

  let statusMsg = null;
  try {
    const label = quality === 'audio' ? 'صوت MP3' : `دقة ${quality}p`;
    const rangeNote = sectionLabel ? ` | ⏱ ${sectionLabel}` : '';
    statusMsg = await bot.api.sendMessage(chatId, `⏳ جاي أحمّل (${label}${rangeNote})، انتظر شوية...`);

    if (splitMode === 'split' && !section && !partNumber && quality !== 'audio') {
      let totalDur = 0;
      try {
        const infoRaw = await runSmartDownload([url, '--dump-json', '--skip-download']);
        const info = JSON.parse(infoRaw.trim().split('\n')[0]);
        totalDur = info.duration || 0;
        if (!title && info.title) title = info.title;
      } catch (_) {}

      if (totalDur > 1800) {
        const totalParts = Math.ceil(totalDur / 1800);
        const activeJobId = jobId || saveJob({ url, title, uploader, quality, totalParts, totalDur });
        await bot.api.deleteMessage(chatId, statusMsg.message_id).catch(() => {});

        return processMediaDownload(chatId, {
          url,
          title,
          uploader,
          quality,
          splitMode: 'single_part',
          section: '*00:00:00-00:30:00',
          sectionLabel: `الجزء 1 من ${totalParts} (0:00 - 0:30)`,
          partNumber: 1,
          jobId: activeJobId
        });
      }
    }

    const sectionArgs = section ? ['--download-sections', section] : [];
    const MAX_TG_MB = USE_LOCAL_API ? 1900 : 47;

    if (quality === 'audio') {
      outFile = `/tmp/audio_${id}.mp3`;
      await runSmartDownload([
        ...sectionArgs,
        '-f', 'ba[ext=m4a]/ba/b',
        '-x',
        '--audio-format', 'mp3',
        '--audio-quality', '128K',
        '-o', outFile,
        url
      ]);

      const sizeMB = fs.statSync(outFile).size / (1024 * 1024);
      if (sizeMB > MAX_TG_MB) {
        throw new Error(`حجم الملف الصوتي (${sizeMB.toFixed(1)} MB) أكبر من حد تليكرام (${MAX_TG_MB} MB)`);
      }
      const safeName = `${safeTempFilename(title || 'audio', 90)}.mp3`;
      await bot.api.sendAudio(chatId, new InputFile(outFile, safeName), {
        caption: `🎵 ${title || 'تم تحميل الصوت'}${rangeNote} (${sizeMB.toFixed(1)} MB)`
      });
      if (statusMsg) await bot.api.deleteMessage(chatId, statusMsg.message_id).catch(() => {});
      return;
    }

    outFile = `/tmp/video_${id}.mp4`;
    const maxH = quality;
    const formatSelector =
      `bv*[height<=${maxH}][vcodec^=avc1]+ba[acodec^=mp4a]/` +
      `bv*[height<=${maxH}][ext=mp4]+ba[ext=m4a]/` +
      `bv*[height<=${maxH}]+ba/` +
      `b[height<=${maxH}]/` +
      `bv*+ba/b`;

    await runSmartDownload([
      ...sectionArgs,
      '-f', formatSelector,
      '--merge-output-format', 'mp4',
      '--remux-video', 'mp4',
      '--postprocessor-args', 'ffmpeg:-movflags +faststart',
      '-o', outFile,
      url
    ]);

    const sizeMB = fs.statSync(outFile).size / (1024 * 1024);
    const durationSec = await getVideoDurationSec(outFile);
    const safeTitle = safeTempFilename(title || 'video', 85);

    if (sizeMB > MAX_TG_MB && durationSec > 30) {
      const segSec = Math.max(45, Math.floor(((MAX_TG_MB - 5) / sizeMB) * durationSec));
      splitFiles = await splitVideoFile(outFile, segSec, id);

      if (splitFiles.length > 1) {
        if (splitMode === 'full') {
          for (let i = 0; i < splitFiles.length; i++) {
            const partPath = splitFiles[i];
            const partMB = fs.statSync(partPath).size / (1024 * 1024);
            await bot.api.sendVideo(chatId, new InputFile(partPath, `${safeTitle}_${i + 1}.mp4`), {
              caption: `🎬 ${title || 'فيديو'}${rangeNote}\n📌 المقطع ${i + 1} من ${splitFiles.length} [${maxH}p] (${partMB.toFixed(1)} MB)`,
              supports_streaming: true
            });
          }
          cleanup(outFile);
          cleanup(splitFiles);
          if (statusMsg) await bot.api.deleteMessage(chatId, statusMsg.message_id).catch(() => {});
          return;
        }

        const subJobId = saveJob({
          url,
          title,
          uploader,
          quality,
          subParts: splitFiles
        });

        const firstPart = splitFiles[0];
        const firstMB = fs.statSync(firstPart).size / (1024 * 1024);

        const partsKb = new InlineKeyboard();
        for (let p = 2; p <= splitFiles.length; p++) {
          partsKb.text(`▶️ مقطع ${p}`, `subpart:${subJobId}:${p}`);
          if ((p - 1) % 3 === 0) partsKb.row();
        }
        partsKb.row().text('📥 دزلي البقية بالتتابع', `suball:${subJobId}`);

        const jobMeta = jobId ? jobsStore[jobId] : null;
        if (jobMeta && jobMeta.totalParts > 1) {
          partsKb.row();
          for (let tp = 1; tp <= jobMeta.totalParts; tp++) {
            if (tp === partNumber) continue;
            partsKb.text(`⏱ جزء ${tp}`, `getpart:${jobId}:${tp}`);
            if (tp % 4 === 0) partsKb.row();
          }
        }

        await bot.api.sendVideo(chatId, new InputFile(firstPart, `${safeTitle}_1.mp4`), {
          caption:
            `🎬 ${title || 'فيديو'}${rangeNote}\n` +
            `📌 المقطع 1 من ${splitFiles.length} [${maxH}p] (${firstMB.toFixed(1)} MB)\n` +
            `👇 اختار رقم المقطع التالي من تخلص مشاهدة:`,
          supports_streaming: true,
          reply_markup: partsKb
        });

        cleanup(outFile);
        if (statusMsg) await bot.api.deleteMessage(chatId, statusMsg.message_id).catch(() => {});
        return;
      }
    }

    const replyKb = new InlineKeyboard();
    const jobMeta = jobId ? jobsStore[jobId] : null;
    if (jobMeta && jobMeta.totalParts > 1) {
      let btnCount = 0;
      for (let tp = 1; tp <= jobMeta.totalParts; tp++) {
        if (tp === partNumber) continue;
        replyKb.text(`▶️ الجزء ${tp}`, `getpart:${jobId}:${tp}`);
        btnCount++;
        if (btnCount % 3 === 0) replyKb.row();
      }
    }

    await bot.api.sendVideo(chatId, new InputFile(outFile, `${safeTitle}.mp4`), {
      caption: `✅ ${title || 'تم التحميل'}${rangeNote} [${maxH}p] (${sizeMB.toFixed(1)} MB)`,
      supports_streaming: true,
      ...(replyKb.inline_keyboard.length > 0 ? { reply_markup: replyKb } : {})
    });

    if (statusMsg) await bot.api.deleteMessage(chatId, statusMsg.message_id).catch(() => {});
  } catch (err) {
    console.error('[DL_ERR]', err.message);
    const aiExplain = await askGemini(
      `فشل تحميل هذا الرابط: ${url}\nالخطأ: ${err.message.slice(0, 350)}\n` +
      `اشرح للمستخدم باللهجة العراقية في سطرين فقط سبب الفشل واقترح حلاً بديلاً.`
    );
    const reasonText = aiExplain ? `\n\n🤖 السبب: ${aiExplain}` : '';
    await bot.api.sendMessage(chatId, `❌ ما كدرت أحمّل هذا الرابط:\n${err.message.slice(0, 200)}${reasonText}`);
  } finally {
    cleanup(outFile);
    if (statusMsg) await bot.api.deleteMessage(chatId, statusMsg.message_id).catch(() => {});
  }
}

async function sendOptionsMenu(chatId, { title = '', duration = 0, targetPrefix, idRef, showQualities = false }) {
  const durNote = duration ? `\n⏱ المدة: ${formatDuration(duration)}` : '';
  const headerText = `⚙️ *خيارات المشاهدة والتحميل:*\n🎬 ${escapeMd(title || 'رابط خارجي')}${durNote}`;

  const kb = new InlineKeyboard();
  if (!showQualities) {
    kb.text('🎬 تحميل مباشر (480p)', `${targetPrefix}_dl:${idRef}:480`)
      .text('🎞️ اختيار الدقة', `${targetPrefix}_q:${idRef}`)
      .row()
      .text('✂️ تقسيم نص ساعة', `${targetPrefix}_sp:${idRef}:480`)
      .text('🎵 صوت MP3', `${targetPrefix}_dl:${idRef}:audio`);
  } else {
    kb.text('📱 360p (خفيف)', `${targetPrefix}_dl:${idRef}:360`)
      .text('🎬 480p (متوسط)', `${targetPrefix}_dl:${idRef}:480`)
      .row()
      .text('🔥 720p HD', `${targetPrefix}_dl:${idRef}:720`)
      .text('💎 1080p Full HD', `${targetPrefix}_dl:${idRef}:1080`)
      .row()
      .text('✂️ 720p مقسم نص ساعة', `${targetPrefix}_sp:${idRef}:720`)
      .text('🔙 رجوع', `${targetPrefix}_opt:${idRef}`);
  }

  return bot.api.sendMessage(chatId, headerText, { parse_mode: 'Markdown', reply_markup: kb });
}

async function showVideoCardsPage(chatId, pageIndex) {
  const cache = getChatCache(chatId);
  const perPage = 5;
  const start = pageIndex * perPage;

  if (start >= cache.results.length && cache.mode === 'search' && cache.query) {
    const newLimit = (cache.fetchCount || 15) + 15;
    const waitMsg = await bot.api.sendMessage(chatId, '🔎 جاي أجيبلك نتائج إضافية...');
    const { items } = await smartYouTubeSearch(cache.query, newLimit);
    await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
    if (items.length > cache.results.length) {
      cache.results = items;
      cache.fetchCount = newLimit;
      setChatCache(chatId, cache);
    }
  }

  const slice = cache.results.slice(start, start + perPage);
  if (!slice.length) {
    return bot.api.sendMessage(chatId, 'ماكو نتائج إضافية بعد، جرّب تبحث بكلمة ثانية.');
  }

  for (let i = 0; i < slice.length; i++) {
    const v = slice[i];
    const idx = start + i;
    const num = idx + 1;
    const viewsText = formatViews(v.viewCount) ? `  |  👁 ${formatViews(v.viewCount)}` : '';
    const cardCaption =
      `*${num}.* ${escapeMd(v.title)}\n` +
      `📺 ${escapeMd(v.uploader)}\n` +
      `⏱ ${formatDuration(v.duration)}  |  📅 ${formatUploadDateExact(v)}${viewsText}`;

    const kb = new InlineKeyboard()
      .text('📥 خيارات التحميل', `s_opt:${idx}`)
      .text('🔔 اشتراك', `s_sub:${idx}`);

    if (cache.mode === 'feed') {
      kb.row().text('👍 عجبني هذا المحتوى', `s_like:${idx}`);
    }

    try {
      await bot.api.sendPhoto(chatId, `https://i.ytimg.com/vi/${v.id}/hqdefault.jpg`, {
        caption: cardCaption,
        parse_mode: 'Markdown',
        reply_markup: kb
      });
    } catch (_) {
      await bot.api.sendMessage(chatId, cardCaption.replace(/[*\\]/g, ''), { reply_markup: kb });
    }
    await new Promise((r) => setTimeout(r, 150));
  }

  const navKb = new InlineKeyboard();
  if (cache.mode === 'feed') {
    navKb.text('🔄 مقترحات جديدة', 'menu:feed').text('🏠 الرئيسية', 'menu:home');
  } else {
    navKb.text('➡️ التالي (نتائج أكثر)', `page:${pageIndex + 1}`).text('🏠 الرئيسية', 'menu:home');
  }

  await bot.api.sendMessage(chatId, `📌 عرض (${start + 1} - ${start + slice.length}):`, { reply_markup: navKb });
}

async function executeSearch(chatId, rawQuery) {
  const query = rawQuery.replace(/^(?:بحث|يوتيوب|دورلي على|ابحث عن)\s+/i, '').trim();
  const waitMsg = await bot.api.sendMessage(chatId, `🔍 جاي أدور بيوتيوب على: "${query}"...`);

  const { items, correctionNote } = await smartYouTubeSearch(query, 15);
  await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});

  if (!items.length) {
    return bot.api.sendMessage(chatId, `❌ ما لكيت نتائج لـ "${query}"، جرّب تكتب الاسم بشكل أوضح.`);
  }

  if (correctionNote) {
    await bot.api.sendMessage(chatId, correctionNote, { parse_mode: 'Markdown' }).catch(() => {});
  }

  setChatCache(chatId, { results: items, page: 0, query, mode: 'search', fetchCount: 15 });
  await showVideoCardsPage(chatId, 0);
}

async function subscribeToChannelQuery(chatId, target) {
  const waitMsg = await bot.api.sendMessage(chatId, `⏳ جاي أدور على القناة وأفعّل الاشتراك...`);
  let channelId = '';
  let channelName = '';
  let latestVideoId = '';

  try {
    if (target.startsWith('http://') || target.startsWith('https://')) {
      const rawInfo = await runYtDlp([target, '--playlist-items', '1', '--dump-json', '--flat-playlist'], { cookieType: 'yt', timeoutMs: 25000 });
      const info = JSON.parse(rawInfo.trim().split('\n')[0]);
      channelId = info.channel_id || info.playlist_channel_id || '';
      channelName = info.channel || info.uploader || info.playlist_uploader || 'قناة يوتيوب';
      latestVideoId = info.id || '';
    } else {
      const items = await fetchYouTubeEntries(`ytsearch5:${target}`, 5);
      if (items.length > 0) {
        const matched = items.find((it) => it.uploader.toLowerCase().includes(target.toLowerCase())) || items[0];
        channelId = matched.channelId;
        channelName = matched.uploader;
        latestVideoId = matched.id;
        if (!channelId) {
          const rawInfo = await runYtDlp([`https://www.youtube.com/watch?v=${matched.id}`, '--dump-json', '--skip-download'], { cookieType: 'yt', timeoutMs: 20000 });
          const info = JSON.parse(rawInfo.trim().split('\n')[0]);
          channelId = info.channel_id || '';
          channelName = info.channel || info.uploader || channelName;
        }
      }
    }
  } catch (_) {}

  await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});

  if (!channelId || !channelId.startsWith('UC')) {
    return bot.api.sendMessage(chatId, `❌ ما كدرت ألكه قناة بهذا الاسم ("${target}")، جرّب تكتب اسم القناة الكامل أو تدز رابطها.`);
  }

  if (subscriptions.some((s) => s.channelId === channelId)) {
    return bot.api.sendMessage(chatId, `✅ إنت مشترك أصلاً بقناة *${escapeMd(channelName)}* وإشعاراتها شغالة.`, { parse_mode: 'Markdown' });
  }

  const realOk = await subscribeRealYouTubeAccount(channelId);
  const rssVids = await fetchChannelRssVideos(channelId);
  subscriptions.push({
    channelId,
    channelName,
    lastVideoId: rssVids[0]?.id || latestVideoId || '',
    addedAt: Date.now()
  });
  writeJson(SUBS_FILE, subscriptions);
  recordInterest('', channelName);

  const note = realOk
    ? 'تم الاشتراك بحسابك الحقيقي على يوتيوب + تفعيل إشعارات تليكرام.'
    : 'تم تفعيل إشعارات القناة هنا بتليكرام أول بأول.';

  await bot.api.sendMessage(chatId, `🔔 *تم الاشتراك بنجاح!*\n📺 القناة: *${escapeMd(channelName)}*\n${note}`, { parse_mode: 'Markdown' });
}

// =========================================================================
// استقبال الملفات والملازم والصور المرسلة أو المحوّلة للبوت لترجمتها إلى PDF
// =========================================================================
async function handleUploadedDocumentOrPhoto(ctx, { fileId, fileName, mimeType, fileSize = 0 }) {
  const chatId = ctx.chat.id;
  if (!process.env.GEMINI_API_KEY) {
    return ctx.reply('⚠️ مفتاح الذكاء الاصطناعي (GEMINI_API_KEY) غير مضاف لتشغيل ترجمة الملفات.');
  }

  const isSupportedMime =
    mimeType.startsWith('image/') ||
    mimeType === 'application/pdf' ||
    mimeType.startsWith('text/') ||
    /\.(pdf|png|jpe?g|webp|txt|md|csv|html?)$/i.test(fileName);

  if (!isSupportedMime) {
    return ctx.reply('⚠️ عذراً، ميزة الترجمة تدعم ملفات **PDF** أو **الصور** (صفحات الملازم) أو الملفات النصية فقط.', {
      parse_mode: 'Markdown'
    });
  }

  const maxUploadBytes = USE_LOCAL_API ? 20 * 1024 * 1024 : 19.5 * 1024 * 1024;
  if (fileSize > maxUploadBytes) {
    return ctx.reply('⚠️ حجم الملزمة كبير جداً (الحد الأقصى للترجمة الذكية هو 20 ميجابايت).');
  }

  const waitMsg = await ctx.reply(
    `📥 استلمت الملف (*${escapeMd(fileName)}*)، جاي أجهز خيارات الترجمة...`,
    { parse_mode: 'Markdown' }
  );

  try {
    const tgFile = await ctx.api.getFile(fileId);
    const localBase = USE_LOCAL_API ? 'http://127.0.0.1:8081' : 'https://api.telegram.org';
    const fileUrl = tgFile.file_path.startsWith('/')
      ? tgFile.file_path
      : `${localBase}/file/bot${BOT_TOKEN}/${tgFile.file_path}`;

    const localPath = `/tmp/src_${Date.now()}_${safeTempFilename(fileName)}`;
    if (fs.existsSync(fileUrl)) {
      fs.copyFileSync(fileUrl, localPath);
    } else {
      const res = await fetchWithConnectTimeout(fileUrl, {}, 30000);
      if (!res.ok || !res.body) throw new Error('فشل تنزيل الملف من تليكرام');
      await pipeline(Readable.fromWeb(res.body), fs.createWriteStream(localPath));
    }

    const docJobId = saveJob({
      type: 'doc_translate',
      localPath,
      fileName,
      mimeType
    });

    await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});

    const kb = new InlineKeyboard()
      .text('🇮🇶 ترجمة مباشرة (عربي فقط)', `doctr:${docJobId}:direct:ar`)
      .row()
      .text('🇬🇧 ترجمة مباشرة (إنكليزي فقط)', `doctr:${docJobId}:direct:en`)
      .row()
      .text('🔀 ترجمة مختلطة (الأصلي + ترجمته تحته)', `doctr:${docJobId}:bilingual:ar`)
      .row()
      .text('📝 ملخص مترجم (عربي)', `doctr:${docJobId}:summary:ar`)
      .text('📝 ملخص مترجم (إنكليزي)', `doctr:${docJobId}:summary:en`);

    return ctx.reply(
      `📄 *تم استلام الملزمة جاهزة للترجمة إلى PDF:*\n` +
      `📌 الاسم: *${escapeMd(fileName)}*\n\n` +
      `👇 اختار نوع الترجمة اللي تريدها وراح أرجعها إلك كملف PDF منسق:`,
      { parse_mode: 'Markdown', reply_markup: kb }
    );
  } catch (err) {
    await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
    return ctx.reply(`❌ تعذر استلام الملف: ${err.message}`);
  }
}

bot.on('message:document', async (ctx) => {
  const doc = ctx.message.document;
  if (!doc) return;
  const fileName = doc.file_name || 'document.pdf';
  const mimeType = doc.mime_type || 'application/pdf';
  return handleUploadedDocumentOrPhoto(ctx, {
    fileId: doc.file_id,
    fileName,
    mimeType,
    fileSize: doc.file_size || 0
  });
});

bot.on('message:photo', async (ctx) => {
  const photos = ctx.message.photo || [];
  if (!photos.length) return;
  const bestPhoto = photos[photos.length - 1];
  return handleUploadedDocumentOrPhoto(ctx, {
    fileId: bestPhoto.file_id,
    fileName: `lecture_page_${Date.now()}.jpg`,
    mimeType: 'image/jpeg',
    fileSize: bestPhoto.file_size || 0
  });
});

bot.on('callback_query:data', async (ctx) => {
  const data = ctx.callbackQuery.data || '';
  const chatId = ctx.chat?.id;
  await ctx.answerCallbackQuery().catch(() => {});
  if (!chatId) return;

  const state = getChatState(chatId);
  const cache = getChatCache(chatId);

  if (data === 'menu:home') {
    state.chatMode = false;
    saveChatState(chatId);
    return bot.api.sendMessage(chatId, '🏠 *القائمة الرئيسية — اختار اللي تريده:*', {
      parse_mode: 'Markdown',
      reply_markup: getMainMenuKeyboard()
    });
  }

  if (data === 'menu:translate_help') {
    return bot.api.sendMessage(
      chatId,
      `📄 *ميزة ترجمة الملازم والملفات الذكية (PDF):*\n\n` +
      `فقط **ارفع أو حوّل (Forward)** أي ملزمة PDF أو صورة صفحة محاضرة هنا بالمحادثة، وراح تطلعلك خيارات فورية:\n` +
      `1️⃣ *ترجمة مباشرة (عربي أو إنكليزي فقط):* تترجم الملف بالكامل وتطلعه PDF مرتب.\n` +
      `2️⃣ *ترجمة مختلطة (الأصلي + ترجمته تحته):* تخلي كل مقطع باللغة الأم وتحته مباشرة ترجمته داخل ملف PDF واضح ومريح للدراسة.\n` +
      `3️⃣ *ملخص مترجم:* يستخرج الزبدة والتعاريف والقوانين ويترجمها إلك بملف PDF.`,
      { parse_mode: 'Markdown', reply_markup: new InlineKeyboard().text('🏠 رجوع للرئيسية', 'menu:home') }
    );
  }

  if (data.startsWith('doctr:')) {
    const [, docJobId, mode, targetLang] = data.split(':');
    const lockKey = `doctr:${docJobId}`;
    if (activeLocks.has(lockKey)) return;
    const docJob = jobsStore[docJobId];
    if (!docJob || !docJob.localPath || !fs.existsSync(docJob.localPath)) {
      return bot.api.sendMessage(chatId, '⚠️ انتهت صلاحية هذا الملف المؤقت، ارفع الملزمة أو حوّلها مرة ثانية.');
    }
    activeLocks.add(lockKey);
    try {
      try { await ctx.deleteMessage(); } catch (_) {}
      await processDocumentTranslationJob(chatId, docJob, { mode, targetLang });
    } finally {
      activeLocks.delete(lockKey);
    }
    return;
  }

  if (data === 'menu:reels') {
    const kb = new InlineKeyboard()
      .text('▶️ يوتيوب Shorts', 'reel_start:yt')
      .text('🎵 تيك توك For You', 'reel_start:tt')
      .row()
      .text('🏠 رجوع للرئيسية', 'menu:home');
    return bot.api.sendMessage(chatId, '🎬 *قسم الريلز والشورتس*\nاختار المنصة اللي تريد تكلّب بيها مقطع ورا مقطع:', {
      parse_mode: 'Markdown',
      reply_markup: kb
    });
  }

  if (data.startsWith('reel_start:') || data.startsWith('reel_next:')) {
    const platform = data.split(':')[1];
    const lockKey = `reel:${chatId}`;
    if (activeLocks.has(lockKey)) return;
    activeLocks.add(lockKey);
    try {
      state.reelsPlatform = platform;
      saveChatState(chatId);
      await sendNextReel(chatId, platform);
    } finally {
      activeLocks.delete(lockKey);
    }
    return;
  }

  if (data === 'menu:feed') {
    const waitMsg = await bot.api.sendMessage(chatId, '📺 جاي أجهزلك مقترحات يوتيوب على ذوقك...');
    const feedItems = await buildYouTubeRecommendations();
    await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
    if (!feedItems.length) return bot.api.sendMessage(chatId, 'ما كدرت أجيب مقترحات هسه، جرّب تبحث عن أي شي أول.');
    setChatCache(chatId, { results: feedItems, page: 0, query: 'مقترحات يوتيوب', mode: 'feed', fetchCount: 15 });
    return showVideoCardsPage(chatId, 0);
  }

  if (data === 'menu:chat') {
    state.chatMode = true;
    saveChatState(chatId);
    const kb = new InlineKeyboard().text('🔙 الخروج من الدردشة', 'menu:home');
    return bot.api.sendMessage(
      chatId,
      '💬 *دخلت وضع الدردشة الذكية (Gemini)!*\nاسألني أي شي (دراسة، برمجة، ترجمة، كتابة، أو أي سالفة) وراح أجاوبك مباشرة بدون ما أبحث بيوتيوب.',
      { parse_mode: 'Markdown', reply_markup: kb }
    );
  }

  if (data === 'menu:subs') {
    const kb = new InlineKeyboard()
      .text('🔎 فحص القنوات هسه', 'subs:check')
      .text('📥 استيراد قنواتي من يوتيوب', 'subs:import')
      .row()
      .text('🏠 الرئيسية', 'menu:home');

    if (!subscriptions.length) {
      return bot.api.sendMessage(
        chatId,
        '📭 ما عندك قنوات مضافة للإشعارات بعد.\nتكدر تكلي *"اشترك بقناة فلان"* أو تضغط *"استيراد قنواتي من يوتيوب"* بالأسفل:',
        { parse_mode: 'Markdown', reply_markup: kb }
      );
    }
    const list = subscriptions.map((s, i) => `${i + 1}. ${escapeMd(s.channelName)}`).join('\n');
    return bot.api.sendMessage(
      chatId,
      `🔔 *قنواتك المشترك بيها (${subscriptions.length} قناة):*\n\n${list}\n\n💡 لحذف قناة اكتب: *الغاء اشتراك 1*`,
      { parse_mode: 'Markdown', reply_markup: kb }
    );
  }

  if (data === 'subs:check') {
    if (!subscriptions.length) return bot.api.sendMessage(chatId, 'ماكو قنوات مشترك بيها حالياً.');
    await bot.api.sendMessage(chatId, '🔎 جاي أفحص قنواتك...');
    return checkSubscriptionsForNewVideos(true);
  }

  if (data === 'subs:import') {
    if (!HAS_YT_COOKIES()) {
      return bot.api.sendMessage(chatId, '⚠️ كوكيز يوتيوب غير مضافة حتى أستورد قنواتك.');
    }
    const waitMsg = await bot.api.sendMessage(chatId, '⏳ جاي أسحب القنوات المشترك بيها بحسابك على يوتيوب...');
    try {
      const raw = await runYtDlp([
        'https://www.youtube.com/feed/channels',
        '--dump-json',
        '--flat-playlist'
      ], { cookieType: 'yt', timeoutMs: 30000 });

      const lines = raw.trim().split('\n').map((l) => { try { return JSON.parse(l); } catch (_) { return null; } }).filter(Boolean);
      let imported = 0;
      for (const ch of lines.slice(0, 25)) {
        const cId = ch.channel_id || ch.id || '';
        const cName = ch.title || ch.channel || ch.uploader || '';
        if (cId.startsWith('UC') && cName && !subscriptions.some((s) => s.channelId === cId)) {
          subscriptions.push({ channelId: cId, channelName: cName, lastVideoId: '', addedAt: Date.now() });
          imported++;
        }
      }
      writeJson(SUBS_FILE, subscriptions);
      await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
      return bot.api.sendMessage(chatId, `✅ تم استيراد *${imported}* قناة من حسابك وتفعيل إشعاراتها! (المجموع صار ${subscriptions.length} قناة).`, { parse_mode: 'Markdown' });
    } catch (_) {
      await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
      return bot.api.sendMessage(chatId, '❌ ما كدرت أستورد القائمة تلقائياً، تكدر تضيف أي قناة بكتابة: *اشترك بقناة اسم القناة*.', { parse_mode: 'Markdown' });
    }
  }

  if (data === 'menu:help') {
    const helpText =
      `📜 *قائمة الأوامر والاختصارات السريعة:*\n\n` +
      `📄 *ترجمة الملازم والملفات إلى PDF:*\n` +
      `• ارفع أو حوّل أي ملزمة PDF أو صورة صفحة محاضرة، واختار: ترجمة مباشرة (عربي/إنكليزي)، ترجمة مختلطة (النص الأصلي وتحته ترجمته)، أو ملخص.\n\n` +
      `🔗 *تحليل وسحب أي رابط ملف بالعالم (لحد 2GB):*\n` +
      `• الصق أي رابط (APK, PDF, ZIP, RAR, Pixeldrain, MediaFire...) وراح يحلله ويسحبه كملف واحد كامل بدون تقسيم.\n\n` +
      `🎬 *التصفح والريلز والفيديوهات:*\n` +
      `• *ريلز* أو *شورتس* ⬅️ تقليب شورتس يوتيوب وتيك توك For You\n` +
      `• *مقترحات* / *اشترك بقناة [الاسم]* / *قنواتي*\n` +
      `• الصق أي رابط فيديو (يوتيوب، Kick، تيك توك) مع إمكانية القص مثل: *اول 3 ساعات [الرابط]*\n\n` +
      `💬 *الذكاء الاصطناعي (Gemini):*\n` +
      `• اضغط *دردشة جمناي* أو اكتب *سؤال [سؤالك]*`;

    return bot.api.sendMessage(chatId, helpText, {
      parse_mode: 'Markdown',
      reply_markup: new InlineKeyboard().text('🏠 رجوع للرئيسية', 'menu:home')
    });
  }

  if (data === 'menu:ping') {
    return bot.api.sendMessage(
      chatId,
      `🟢 *البوت شغال 24/7 ومستقر 100%*\n` +
      `📦 حد رفع الملفات: ${USE_LOCAL_API ? '2000 MB (2 GB) مفعّل ✅' : '50 MB (قياسي)'}\n` +
      `👑 عدد الأونرات المصرّح لهم: ${OWNER_IDS.length}\n` +
      `🧠 ذكاء جمناي (Gemini 4 / 3.8): ${process.env.GEMINI_API_KEY ? 'مفعّل ✅' : 'غير مضاف'}\n` +
      `🍪 كوكيز يوتيوب: ${HAS_YT_COOKIES() ? 'مفعّلة ✅' : 'غير مضافة'}\n` +
      `🎵 كوكيز تيك توك: ${HAS_TT_COOKIES() ? 'مفعّلة ✅' : 'غير مضافة'}\n` +
      `🔔 قنوات الإشعارات: ${subscriptions.length} قناة\n` +
      `♻️ التجديد التلقائي للسيرفر: ${process.env.GH_TOKEN ? 'مفعّل ✅' : 'افتراضي'}`,
      { parse_mode: 'Markdown' }
    );
  }

  if (data.startsWith('s_opt:') || data.startsWith('s_q:')) {
    const isQual = data.startsWith('s_q:');
    const idx = parseInt(data.split(':')[1], 10);
    const item = cache.results[idx];
    if (!item) return bot.api.sendMessage(chatId, 'انتهت صلاحية هاي القائمة، ابحث من جديد.');
    try { await ctx.deleteMessage(); } catch (_) {}
    return sendOptionsMenu(chatId, {
      title: item.title,
      duration: item.duration,
      targetPrefix: 's',
      idRef: String(idx),
      showQualities: isQual
    });
  }

  if (data.startsWith('s_dl:') || data.startsWith('s_sp:')) {
    const isSplit = data.startsWith('s_sp:');
    const [, idxStr, quality] = data.split(':');
    const item = cache.results[parseInt(idxStr, 10)];
    if (!item) return bot.api.sendMessage(chatId, 'انتهت صلاحية هاي القائمة، ابحث من جديد.');
    try { await ctx.deleteMessage(); } catch (_) {}
    return processMediaDownload(chatId, {
      url: `https://www.youtube.com/watch?v=${item.id}`,
      title: item.title,
      uploader: item.uploader,
      quality,
      splitMode: isSplit ? 'split' : 'auto'
    });
  }

  if (data.startsWith('s_sub:')) {
    const item = cache.results[parseInt(data.split(':')[1], 10)];
    if (!item) return;
    if (item.channelId && item.channelId.startsWith('UC')) {
      if (subscriptions.some((s) => s.channelId === item.channelId)) {
        return bot.api.sendMessage(chatId, `✅ إنت مشترك أصلاً بقناة *${escapeMd(item.uploader)}*.`, { parse_mode: 'Markdown' });
      }
      await subscribeRealYouTubeAccount(item.channelId);
      const rssVids = await fetchChannelRssVideos(item.channelId);
      subscriptions.push({ channelId: item.channelId, channelName: item.uploader, lastVideoId: rssVids[0]?.id || item.id, addedAt: Date.now() });
      writeJson(SUBS_FILE, subscriptions);
      recordInterest('', item.uploader);
      return bot.api.sendMessage(chatId, `🔔 تم الاشتراك وتفعيل إشعارات قناة: *${escapeMd(item.uploader)}*`, { parse_mode: 'Markdown' });
    }
    return subscribeToChannelQuery(chatId, `https://www.youtube.com/watch?v=${item.id}`);
  }

  if (data.startsWith('s_like:')) {
    const item = cache.results[parseInt(data.split(':')[1], 10)];
    if (item) {
      recordInterest(item.title, item.uploader);
      return bot.api.sendMessage(chatId, `👍 عاشت ايدك، حفظت اهتمامك بـ (*${escapeMd(item.uploader)}*) للمقترحات الجاية.`, { parse_mode: 'Markdown' });
    }
    return;
  }

  if (data.startsWith('jopt:') || data.startsWith('jq:')) {
    const isQual = data.startsWith('jq:');
    const jobId = data.split(':')[1];
    const job = jobsStore[jobId];
    if (!job) return bot.api.sendMessage(chatId, 'انتهت صلاحية هذا الرابط، دزه مرة ثانية.');
    try { await ctx.deleteMessage(); } catch (_) {}
    return sendOptionsMenu(chatId, {
      title: job.title || job.url,
      duration: job.duration || 0,
      targetPrefix: 'j',
      idRef: jobId,
      showQualities: isQual
    });
  }

  if (data.startsWith('jdl:') || data.startsWith('jsp:')) {
    const isSplit = data.startsWith('jsp:');
    const [, jobId, quality] = data.split(':');
    const job = jobsStore[jobId];
    if (!job) return bot.api.sendMessage(chatId, 'انتهت صلاحية هذا الرابط، دزه مرة ثانية.');
    try { await ctx.deleteMessage(); } catch (_) {}
    return processMediaDownload(chatId, {
      url: job.url,
      title: job.title,
      uploader: job.uploader,
      quality,
      splitMode: isSplit ? 'split' : 'auto',
      section: job.section || '',
      sectionLabel: job.sectionLabel || '',
      jobId
    });
  }

  if (data.startsWith('jlike:')) {
    const job = jobsStore[data.split(':')[1]];
    if (job) {
      recordInterest(job.title, job.uploader);
      return bot.api.sendMessage(chatId, `👍 تم حفظ إعجابك بهذا المحتوى لتحسين الريلز والمقترحات.`);
    }
    return;
  }

  if (data.startsWith('getpart:')) {
    const [, jobId, partStr] = data.split(':');
    const partNum = parseInt(partStr, 10);
    const job = jobsStore[jobId];
    if (!job) return bot.api.sendMessage(chatId, 'انتهت صلاحية هذا الطلب، دز الرابط من جديد.');

    const startSec = (partNum - 1) * 1800;
    const endSec = Math.min(job.totalDur || partNum * 1800, partNum * 1800);
    const startHms = secToHms(startSec);
    const endHms = secToHms(endSec);

    return processMediaDownload(chatId, {
      url: job.url,
      title: job.title,
      uploader: job.uploader,
      quality: job.quality || '480',
      splitMode: 'single_part',
      section: `*${startHms}-${endHms}`,
      sectionLabel: `الجزء ${partNum} من ${job.totalParts} (${startHms.slice(0, 5)} - ${endHms.slice(0, 5)})`,
      partNumber: partNum,
      jobId
    });
  }

  if (data.startsWith('subpart:')) {
    const [, subJobId, numStr] = data.split(':');
    const idx = parseInt(numStr, 10) - 1;
    const job = jobsStore[subJobId];
    if (!job || !job.subParts) return bot.api.sendMessage(chatId, 'انتهت صلاحية هذا المقطع.');

    const filePath = job.subParts[idx];
    if (filePath && fs.existsSync(filePath)) {
      const partMB = fs.statSync(filePath).size / (1024 * 1024);
      return bot.api.sendVideo(chatId, new InputFile(filePath, `part_${idx + 1}.mp4`), {
        caption: `🎬 ${job.title || 'فيديو'}\n📌 المقطع ${idx + 1} من ${job.subParts.length} (${partMB.toFixed(1)} MB)`,
        supports_streaming: true
      });
    }
    return bot.api.sendMessage(chatId, '⚠️ تم تنظيف الملف المؤقت من السيرفر، أعد طلب الفيديو من جديد.');
  }

  if (data.startsWith('suball:')) {
    const subJobId = data.split(':')[1];
    const job = jobsStore[subJobId];
    if (!job || !job.subParts) return bot.api.sendMessage(chatId, 'انتهت صلاحية هذا المقطع.');
    for (let i = 1; i < job.subParts.length; i++) {
      const fp = job.subParts[i];
      if (fp && fs.existsSync(fp)) {
        const partMB = fs.statSync(fp).size / (1024 * 1024);
        await bot.api.sendVideo(chatId, new InputFile(fp, `part_${i + 1}.mp4`), {
          caption: `🎬 ${job.title || 'فيديو'}\n📌 المقطع ${i + 1} من ${job.subParts.length} (${partMB.toFixed(1)} MB)`,
          supports_streaming: true
        });
      }
    }
    return;
  }

  if (data.startsWith('page:')) {
    const pageNum = parseInt(data.split(':')[1], 10);
    cache.page = pageNum;
    setChatCache(chatId, cache);
    return showVideoCardsPage(chatId, pageNum);
  }
});

bot.command('start', async (ctx) => {
  const chatId = ctx.chat.id;
  const state = getChatState(chatId);
  state.chatMode = false;
  saveChatState(chatId);

  const welcomeMsg =
    `هلا بيك عيني 👋 نورت البوت!\n\n` +
    `هذا البوت صار مساعدك الشخصي الشامل داخل تليكرام ويكدر يسويلك كل هذني:\n` +
    `• *ترجمة الملازم إلى PDF:* ارفع أو حوّل أي ملزمة PDF أو صورة صفحة محاضرة وراح يترجمها إلك (مباشر عربي/إنكليزي، أو مختلط النص الأصلي وتحته ترجمته) ويرجعها ملف PDF منسق.\n` +
    `• *تحليل وسحب أي رابط ملف بالعالم (لحد 2GB):* دز أي رابط (APK, PDF, ZIP, Pixeldrain, MediaFire...) ويسحبه إلك كملف واحد كامل بدون تقسيم.\n` +
    `• *البحث والتحميل من يوتيوب:* اكتب اسم أي أغنية، حلقة، أو فيديو وراح تطلعلك نتايج مرتبة ويا أزرار الدقة والتقسيم.\n` +
    `• *تصفح الريلز والشورتس:* يوتيوب Shorts وتيك توك For You الطبيعي مقطع ورا مقطع.\n` +
    `• *إشعارات القنوات:* اشترك بأي قناة ويجيك إشعار أول ما تنزل فيديو أو تفتح بث مباشر.\n` +
    `• *دردشة جمناي (Gemini):* اسألني أي سؤال دراسي، برمجي، أو عام.\n\n` +
    `👇 اختار من الأزرار بالأسفل أو اكتب طلبك مباشرة:`;

  await ctx.reply(welcomeMsg, {
    parse_mode: 'Markdown',
    reply_markup: getMainMenuKeyboard()
  });
});

bot.on('message:text', async (ctx) => {
  const text = (ctx.message.text || '').trim();
  const chatId = ctx.chat.id;
  if (!text || text.startsWith('/start')) return;

  const state = getChatState(chatId);

  if (/^(رجوع|خروج|القائمة|القائمه|الرئيسية|الرئيسيه|\/menu)$/i.test(text)) {
    state.chatMode = false;
    saveChatState(chatId);
    return ctx.reply('🏠 رجعنا للقائمة الرئيسية:', { reply_markup: getMainMenuKeyboard() });
  }

  // معالجة أي رابط أولاً حتى لو كان المستخدم بوضع دردشة جمناي
  const urlMatch = text.match(/(https?:\/\/[^\s]+)/i);
  if (urlMatch) {
    const cleanUrl = urlMatch[1].replace(/[)>\]"']+$/, '');
    const surroundingText = text.replace(urlMatch[1], ' ').trim();
    const options = parseModifiers(surroundingText);

    // 1. تحليل الرابط وسحبه كملف مباشر كامل
    const downloadedAsFile = await tryAnalyzeAndDownloadAnyFile(chatId, cleanUrl);
    if (downloadedAsFile) return;

    // 2. إذا حدد المستخدم الدقة أو الفترة الزمنية بجانب الرابط
    if (options.hasExplicitQuality || options.section || options.splitMode === 'split' || options.splitMode === 'full') {
      return processMediaDownload(chatId, {
        url: cleanUrl,
        quality: options.quality,
        splitMode: options.splitMode,
        section: options.section,
        sectionLabel: options.sectionLabel
      });
    }

    // 3. فحص الرابط كفيديو وعرض خيارات التحميل
    const waitMsg = await bot.api.sendMessage(chatId, '🔎 جاي أفحص الرابط وأجهزلك خياراته...');
    let linkTitle = '';
    let linkDur = 0;
    try {
      const infoRaw = await runYtDlp([
        cleanUrl,
        '--dump-json',
        '--skip-download'
      ], {
        cookieType: /youtube\.com|youtu\.be/i.test(cleanUrl) ? 'yt' : (/tiktok\.com/i.test(cleanUrl) ? 'tt' : 'none'),
        extraArgs: ['--impersonate', 'chrome'],
        timeoutMs: 20000
      });
      const info = JSON.parse(infoRaw.trim().split('\n')[0]);
      linkTitle = info.title || '';
      linkDur = info.duration || 0;
    } catch (_) {}

    await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
    const jobId = saveJob({ url: cleanUrl, title: linkTitle, duration: linkDur });
    return sendOptionsMenu(chatId, {
      title: linkTitle || cleanUrl,
      duration: linkDur,
      targetPrefix: 'j',
      idRef: jobId,
      showQualities: false
    });
  }

  if (state.chatMode) {
    const waitMsg = await ctx.reply('🧠 ...');
    const aiReply = await askGemini(
      `أنت مساعد ذكي ودود تتحدث باللهجة العراقية المهذبة والواضحة (أو بالإنجليزية إذا طلب المستخدم شرحاً دراسياً أو كوداً برمجياً). أجب على رسالة المستخدم بدقة واحترافية:\n${text}`,
      { model: 'gemini-4-hydrogen', timeoutMs: 40000 }
    );
    await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
    return sendLongMessage(chatId, aiReply || '❌ صار خلل بسيط بالاتصال، حاول مرة ثانية.', {
      reply_markup: new InlineKeyboard().text('🔙 الخروج من الدردشة', 'menu:home')
    });
  }

  if (/^(حالة|فحص|ping|تيست|\/ping)$/i.test(text)) {
    return ctx.reply(
      `🟢 *البوت شغال 24/7 ومستقر 100%*\n` +
      `📦 حد رفع الملفات: ${USE_LOCAL_API ? '2000 MB (2 GB) مفعّل ✅' : '50 MB (قياسي)'}\n` +
      `👑 عدد الأونرات المصرّح لهم: ${OWNER_IDS.length}\n` +
      `🧠 ذكاء جمناي (Gemini 4 / 3.8): ${process.env.GEMINI_API_KEY ? 'مفعّل ✅' : 'غير مضاف'}\n` +
      `🍪 كوكيز يوتيوب: ${HAS_YT_COOKIES() ? 'مفعّلة ✅' : 'غير مضافة'}\n` +
      `🎵 كوكيز تيك توك: ${HAS_TT_COOKIES() ? 'مفعّلة ✅' : 'غير مضافة'}\n` +
      `🔔 قنوات الإشعارات: ${subscriptions.length} قناة\n` +
      `♻️ التجديد التلقائي: ${process.env.GH_TOKEN ? 'مفعّل ✅' : 'افتراضي'}`,
      { parse_mode: 'Markdown' }
    );
  }

  if (/^(الاوامر|الأوامر|مساعدة|المساعدة|\/help)$/i.test(text)) {
    return ctx.reply('اضغط على زر الأوامر بالأسفل لعرض كل الاختصارات:', {
      reply_markup: new InlineKeyboard().text('📜 عرض قائمة الأوامر', 'menu:help')
    });
  }

  if (/^(ريلز|شورتس|الريلز|الشورتس|كلبلي|\/reels)$/i.test(text)) {
    const kb = new InlineKeyboard()
      .text('▶️ يوتيوب Shorts', 'reel_start:yt')
      .text('🎵 تيك توك For You', 'reel_start:tt');
    return ctx.reply('🎬 اختار المنصة اللي تريد تكلّب بيها:', { reply_markup: kb });
  }

  if (/^(مقترحات|المقترحات|تصفح|اقترحلي|اقترح|\/feed)$/i.test(text)) {
    const waitMsg = await ctx.reply('📺 جاي أجهزلك مقترحات يوتيوب على ذوقك...');
    const feedItems = await buildYouTubeRecommendations();
    await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
    if (!feedItems.length) return ctx.reply('ما كدرت أجيب مقترحات هسه، جرّب تبحث عن أي فيديو أول.');
    setChatCache(chatId, { results: feedItems, page: 0, query: 'مقترحات يوتيوب', mode: 'feed', fetchCount: 15 });
    return showVideoCardsPage(chatId, 0);
  }

  if (/^(قنواتي|اشتراكاتي|القنوات|\/subs)$/i.test(text)) {
    const kb = new InlineKeyboard()
      .text('🔎 فحص القنوات هسه', 'subs:check')
      .text('📥 استيراد قنواتي من يوتيوب', 'subs:import');
    if (!subscriptions.length) {
      return ctx.reply('📭 ما عندك قنوات مضافة للإشعارات بعد.', { reply_markup: kb });
    }
    const list = subscriptions.map((s, i) => `${i + 1}. ${escapeMd(s.channelName)}`).join('\n');
    return bot.api.sendMessage(chatId, `🔔 *قنواتك المشترك بيها (${subscriptions.length}):*\n\n${list}\n\n💡 للحذف اكتب: *الغاء اشتراك 1*`, {
      parse_mode: 'Markdown',
      reply_markup: kb
    });
  }

  if (/^(فحص القنوات|تحديث القنوات)$/i.test(text)) {
    if (!subscriptions.length) return ctx.reply('ماكو قنوات مشترك بيها حالياً.');
    await ctx.reply('🔎 جاي أفحص قنواتك...');
    return checkSubscriptionsForNewVideos(true);
  }

  const unsubMatch = text.match(/^(?:الغاء اشتراك|إلغاء اشتراك|حذف قناة)\s+(.+)$/i);
  if (unsubMatch) {
    const q = unsubMatch[1].trim();
    const num = parseInt(q, 10);
    let removed = null;
    if (!isNaN(num) && subscriptions[num - 1]) {
      removed = subscriptions.splice(num - 1, 1)[0];
    } else {
      const idx = subscriptions.findIndex((s) => s.channelName.toLowerCase().includes(q.toLowerCase()));
      if (idx !== -1) removed = subscriptions.splice(idx, 1)[0];
    }
    if (!removed) return ctx.reply('ما لكيت هاي القناة باشتراكاتك.');
    writeJson(SUBS_FILE, subscriptions);
    return ctx.reply(`🗑️ تم إلغاء الاشتراك من قناة: *${escapeMd(removed.channelName)}*`, { parse_mode: 'Markdown' });
  }

  const explicitSubMatch = text.match(/^(?:اريد\s+)?(?:اشترك|اشتراك|تابع)\s+(?:بـ\s*|بقناة\s+|بقناه\s+|في\s+قناة\s+|في\s+)?(.+)$/i);
  if (explicitSubMatch) {
    const channelTarget = explicitSubMatch[1].trim();
    if (channelTarget) {
      return subscribeToChannelQuery(chatId, channelTarget);
    }
  }

  const isExplicitSearch = /^(?:بحث|يوتيوب|دورلي|ابحث)\s+/i.test(text);
  const isExplicitAi = /^(?:ذكاء|سؤال|اسأل|ai)\s+/i.test(text);

  if (isExplicitAi) {
    const q = text.replace(/^(?:ذكاء|سؤال|اسأل|ai)\s+/i, '').trim();
    const waitMsg = await ctx.reply('🧠 ...');
    const aiReply = await askGemini(
      `أجب المستخدم باللهجة العراقية الواضحة والعملية (أو بالإنجليزية للكود والدراسة):\n${q}`,
      { model: 'gemini-4-hydrogen', timeoutMs: 35000 }
    );
    await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
    return sendLongMessage(chatId, aiReply || '❌ ما كدرت أتصل بالذكاء الاصطناعي هسه.');
  }

  if (!isExplicitSearch && process.env.GEMINI_API_KEY) {
    const routerRaw = await askGemini(
      `أنت العقل المدبر لبوت تليكرام عراقي ذكي. حلل رسالة المستخدم التالية بدقة متناهية وأرجع JSON فقط:\n` +
      `{"intent":"chat"|"subscribe"|"reels"|"feed"|"search","reply":string,"clean_target":string}\n\n` +
      `قواعد التصنيف الصارمة:\n` +
      `1. "subscribe": إذا أراد المستخدم الاشتراك بقناة يوتيوب (مثل: "اشترك بقناة المنتقم"، "اريد اشترك بالملواني"، "تابع قناة فلان"). ضع في "clean_target" اسم القناة الصافي فقط بدون كلمة "اشتراك" أو "قناة" (مثلاً: "المنتقم").\n` +
      `2. "chat": إذا كانت الرسالة تحية، كلام عابر، كلمة مفردة غير مفهومة كبحث (مثل "نحب"، "شلونك"، "هلو")، سؤال عام، دراسة، برمجة، ترجمة، أو طلب نصي. اكتب رداً ذكياً ولطيفاً باللهجة العراقية في "reply".\n` +
      `3. "reels": إذا طلب تصفح ريلز أو شورتس أو مقاطع قصيرة.\n` +
      `4. "feed": إذا طلب مقترحات يوتيوب أو تصفح الصفحة الرئيسية.\n` +
      `5. "search": فقط إذا كان يبحث عن أغنية، فنان، حلقة مسلسل، فيلم، مقطع يوتيوب، أو محتوى للمشاهدة. ضع في "clean_target" كلمات البحث الصافية فقط.\n\n` +
      `رسالة المستخدم: "${text}"`,
      { model: 'gemini-3.5-flash-lite', jsonMode: true, timeoutMs: 12000 }
    );

    if (routerRaw) {
      try {
        const cleanedRouter = routerRaw.replace(/^```json\s*/i, '').replace(/```$/i, '').trim();
        const decision = JSON.parse(cleanedRouter);
        if (decision.intent === 'subscribe' && decision.clean_target) {
          return subscribeToChannelQuery(chatId, decision.clean_target);
        }
        if (decision.intent === 'chat' && decision.reply) {
          return sendLongMessage(chatId, decision.reply);
        }
        if (decision.intent === 'reels') {
          const kb = new InlineKeyboard()
            .text('▶️ يوتيوب Shorts', 'reel_start:yt')
            .text('🎵 تيك توك For You', 'reel_start:tt');
          return ctx.reply('🎬 اختار المنصة اللي تريد تكلّب بيها:', { reply_markup: kb });
        }
        if (decision.intent === 'feed') {
          const waitMsg = await ctx.reply('📺 جاي أجهزلك مقترحات يوتيوب...');
          const feedItems = await buildYouTubeRecommendations();
          await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
          setChatCache(chatId, { results: feedItems, page: 0, query: 'مقترحات يوتيوب', mode: 'feed', fetchCount: 15 });
          return showVideoCardsPage(chatId, 0);
        }
        if (decision.intent === 'search' && decision.clean_target) {
          return executeSearch(chatId, decision.clean_target);
        }
      } catch (_) {}
    }
  }

  await executeSearch(chatId, text);
});

setTimeout(() => checkSubscriptionsForNewVideos(false), 30000);
setInterval(() => checkSubscriptionsForNewVideos(false), 10 * 60 * 1000);

async function shutdownGracefully() {
  try { await bot.stop(); } catch (_) {}
  try { if (sharedBrowser) await sharedBrowser.close(); } catch (_) {}
  try { healthServer.close(); } catch (_) {}
  process.exit(0);
}
process.on('SIGINT', shutdownGracefully);
process.on('SIGTERM', shutdownGracefully);

(async () => {
  if (USE_LOCAL_API) {
    try {
      await fetch(`https://api.telegram.org/bot${BOT_TOKEN}/logOut`);
    } catch (_) {}
  }
  bot.start({
    onStart: () => console.log(`Iraqi Telegram Media & AI Bot (Pro) is online 24/7! LocalAPI(2GB): ${USE_LOCAL_API} | Owners: ${OWNER_IDS.length}`)
  });
})();
