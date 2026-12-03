const { Bot, InlineKeyboard, InputFile } = require('grammy');
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { execFile } = require('child_process');
const { pipeline } = require('stream/promises');
const { Readable } = require('stream');

process.on('uncaughtException', (err) => console.error('[UNCAUGHT]', err.message));
process.on('unhandledRejection', (err) => console.error('[UNHANDLED]', err?.message || err));

const BOT_TOKEN = (process.env.BOT_TOKEN || '').trim();
const OWNER_ID = (process.env.OWNER_ID || '').trim();

if (!BOT_TOKEN) {
  console.error('Missing BOT_TOKEN secret!');
  process.exit(1);
}

const PORT = process.env.PORT || 7860;
http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Telegram Media & AI Bot is Running 24/7!');
}).listen(PORT, () => console.log('Health server listening on port', PORT));

const DATA_DIR = path.join(__dirname, 'data');
const CACHE_FILE = path.join(DATA_DIR, 'search_cache.json');
const SUBS_FILE = path.join(DATA_DIR, 'subscriptions.json');
const INTERESTS_FILE = path.join(DATA_DIR, 'interests.json');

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

let searchCache = readJson(CACHE_FILE, { results: [], page: 0, query: '', mode: 'search' });
let subscriptions = readJson(SUBS_FILE, []);
let userInterests = readJson(INTERESTS_FILE, { channels: [], history: [] });

function recordInterest(title, channel = '') {
  if (title) {
    userInterests.history = [title, ...userInterests.history.filter((t) => t !== title)].slice(0, 20);
  }
  if (channel) {
    userInterests.channels = [channel, ...userInterests.channels.filter((c) => c !== channel)].slice(0, 15);
  }
  writeJson(INTERESTS_FILE, userInterests);
}

const HAS_COOKIES = fs.existsSync('/tmp/cookies.txt');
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

function runYtDlp(args, { useCookies = true, extraArgs = [], timeoutMs = 1000 * 60 * 12 } = {}) {
  const cookieArgs = useCookies && HAS_COOKIES ? ['--cookies', '/tmp/cookies.txt'] : [];
  return execCmd('yt-dlp', [...BASE_YTDLP_ARGS, ...cookieArgs, ...extraArgs, ...args], timeoutMs);
}

async function askGemini(prompt, { jsonMode = false, timeoutMs = 15000 } = {}) {
  const apiKey = (process.env.GEMINI_API_KEY || '').trim();
  if (!apiKey) return null;

  try {
    const url = `https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key=${encodeURIComponent(apiKey)}`;
    const body = {
      contents: [{ parts: [{ text: prompt }] }],
      generationConfig: {
        temperature: 0.3,
        ...(jsonMode ? { responseMimeType: 'application/json' } : {})
      }
    };

    const res = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs)
    });

    if (!res.ok) return null;
    const data = await res.json();
    return (data?.candidates?.[0]?.content?.parts?.[0]?.text || '').trim() || null;
  } catch (_) {
    return null;
  }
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

async function downloadDirectFile(url, destPath) {
  const res = await fetch(url, {
    redirect: 'follow',
    headers: {
      'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36'
    },
    signal: AbortSignal.timeout(1000 * 60 * 6)
  });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  const contentType = (res.headers.get('content-type') || '').toLowerCase();
  if (contentType.includes('text/html')) throw new Error('HTML_PAGE');
  const fileStream = fs.createWriteStream(destPath);
  await pipeline(Readable.fromWeb(res.body), fileStream);
}

function cleanup(targets) {
  const list = Array.isArray(targets) ? targets : [targets];
  for (const f of list) {
    if (f && fs.existsSync(f)) {
      try { fs.unlinkSync(f); } catch (_) {}
    }
  }
}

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

function formatRelativeUploadTime(v) {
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

  if (!uploadMs) return 'غير محدد';
  const diffSec = Math.max(0, Math.floor((Date.now() - uploadMs) / 1000));
  const mins = Math.floor(diffSec / 60);
  const hours = Math.floor(diffSec / 3600);
  const days = Math.floor(diffSec / 86400);
  const months = Math.floor(days / 30);
  const years = Math.floor(days / 365);

  if (mins < 60) return `قبل ${Math.max(1, mins)} دقيقة`;
  if (hours < 24) return hours === 1 ? 'قبل ساعة' : hours === 2 ? 'قبل ساعتين' : `قبل ${hours} ساعات`;
  if (days < 30) return days === 1 ? 'قبل يوم' : days === 2 ? 'قبل يومين' : `قبل ${days} أيام`;
  if (months < 12) return months === 1 ? 'قبل شهر' : months === 2 ? 'قبل شهرين' : `قبل ${months} أشهر`;
  return years === 1 ? 'قبل سنة' : years === 2 ? 'قبل سنتين' : `قبل ${years} سنوات`;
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
    if (t === 'صوت' || t === 'mp3' || t === 'ص') quality = 'audio';
    else if (t === '360' || t === 'ضعيف') quality = '360';
    else if (t === '480') quality = '480';
    else if (t === '720' || t === 'عالي' || t === 'عالية' || t === 'ع') quality = '720';
    else if (t === '1080' || t === 'فول' || t === 'ف') quality = '1080';
    else if (t === 'مقسم' || t === 'اجزاء' || t === 'أجزاء' || t === 'ق') splitMode = 'split';
    else if (t === 'كامل' || t === 'ك') splitMode = 'full';
  }

  return { quality, splitMode, section, sectionLabel };
}

function mapVideoItem(v) {
  return {
    id: v.id,
    title: v.title,
    duration: v.duration || 0,
    uploader: v.uploader || v.channel || 'YouTube',
    channelId: v.channel_id || '',
    timestamp: v.timestamp || v.release_timestamp || 0,
    upload_date: v.upload_date || '',
    published: v.published || '',
    viewCount: v.view_count || 0
  };
}

async function fetchYouTubeEntries(ytTarget, limit = 10) {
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

  try {
    const raw = await runYtDlp([
      ytTarget,
      '--dump-json',
      '--no-download',
      '--ignore-errors',
      '--extractor-args', 'youtube:player_skip=webpage,configs,js;skip=hls,dash'
    ], { timeoutMs: 22000 });
    const items = parseLines(raw);
    if (items.length > 0) return items;
  } catch (_) {}

  const rawFlat = await runYtDlp([
    ytTarget,
    '--dump-json',
    '--flat-playlist',
    '--ignore-errors'
  ], { timeoutMs: 25000 });
  return parseLines(rawFlat);
}

async function smartYouTubeSearch(rawQuery) {
  let usedQuery = rawQuery.trim();
  let correctionNote = '';

  if (usedQuery.length <= 2) {
    const suggestions = await getYouTubeSuggestions(usedQuery);
    if (suggestions.length > 0) {
      usedQuery = suggestions[0];
      correctionNote = `💡 تم توسيع البحث تلقائياً إلى: *${usedQuery}*`;
    }
  }

  try {
    const items = await fetchYouTubeEntries(`ytsearch10:${usedQuery}`, 10);
    if (items.length > 0) return { items, usedQuery, correctionNote };
  } catch (_) {}

  const suggestions = await getYouTubeSuggestions(rawQuery);
  for (const sug of suggestions.slice(0, 2)) {
    if (sug.toLowerCase() === usedQuery.toLowerCase()) continue;
    try {
      const items = await fetchYouTubeEntries(`ytsearch10:${sug}`, 10);
      if (items.length > 0) {
        return {
          items,
          usedQuery: sug,
          correctionNote: `💡 تم البحث بأقرب اقتراح من يوتيوب: *${sug}*`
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
      const items = await fetchYouTubeEntries(`ytsearch10:${fixedQuery}`, 10);
      if (items.length > 0) {
        return {
          items,
          usedQuery: fixedQuery,
          correctionNote: `🤖 تم تصحيح البحث تلقائياً إلى: *${fixedQuery}*`
        };
      }
    } catch (_) {}
  }

  return { items: [], usedQuery, correctionNote: '' };
}

async function subscribeRealYouTubeAccount(channelId) {
  if (!HAS_COOKIES || !channelId) return false;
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
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36'
      },
      body: JSON.stringify({
        context: {
          client: { clientName: 'WEB', clientVersion: '2.20261101.00.00' }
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

  if (HAS_COOKIES) {
    try {
      const homeItems = await fetchYouTubeEntries('https://www.youtube.com', 8);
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
      `اقترح 2 عبارات بحث قصيرة لاكتشاف فيديوهات أو حلقات جديدة وممتعة تناسب ذوقه بالضبط.\n` +
      `أرجع النتيجة بصيغة JSON مصفوفة نصوص فقط مثل: ["عبارة 1", "عبارة 2"]`,
      { jsonMode: true, timeoutMs: 8000 }
    );
    if (aiQueriesRaw) {
      try {
        const queries = JSON.parse(aiQueriesRaw);
        for (const q of queries.slice(0, 2)) {
          const items = await fetchYouTubeEntries(`ytsearch4:${q}`, 4);
          addUnique(items);
        }
      } catch (_) {}
    }
  }

  if (collected.length < 4) {
    const fallbackItems = await fetchYouTubeEntries('ytsearch8:أحدث فيديوهات يوتيوب العراق والعرب', 8);
    addUnique(fallbackItems);
  }

  return collected.slice(0, 10);
}

const bot = new Bot(BOT_TOKEN);

bot.catch((err) => {
  console.error('[GRAMMY_ERR]', err.message);
});

// قفل الأمان: لا يستجيب إلا لصاحب الحساب فقط
bot.use(async (ctx, next) => {
  const fromId = String(ctx.from?.id || '');
  if (OWNER_ID && fromId !== OWNER_ID) return;
  await next();
});

async function checkSubscriptionsForNewVideos(manualCheck = false) {
  if (!OWNER_ID || subscriptions.length === 0) return 0;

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

      const kb = new InlineKeyboard()
        .text('🎬 فيديو 480p', `vid:${latest.id}:480`)
        .text('🔥 HD 720p', `vid:${latest.id}:720`)
        .row()
        .text('🎵 صوت MP3', `vid:${latest.id}:audio`);

      const caption =
        `🔔 *إشعار حلقة / فيديو جديد!*\n` +
        `📺 القناة: *${sub.channelName || latest.uploader}*\n` +
        `🎬 العنوان: *${latest.title}*\n` +
        `🕒 النشر: ${formatRelativeUploadTime(latest)}`;

      try {
        await bot.api.sendPhoto(OWNER_ID, `https://i.ytimg.com/vi/${latest.id}/hqdefault.jpg`, {
          caption,
          parse_mode: 'Markdown',
          reply_markup: kb
        });
      } catch (_) {
        await bot.api.sendMessage(OWNER_ID, caption, { reply_markup: kb });
      }
    }
  }

  if (manualCheck && newCount === 0 && OWNER_ID) {
    await bot.api.sendMessage(OWNER_ID, `✅ تم فحص ${subscriptions.length} قناة مشترك بها، لا توجد حلقات جديدة حالياً.`);
  }

  return newCount;
}

async function sendMediaToChat(chatId, url, { quality = '480', splitMode = 'auto', section = '', sectionLabel = '' } = {}, metaItem = null) {
  const id = Date.now();
  let outFile = '';
  let splitFiles = [];

  const customTitle = metaItem?.title || '';
  if (metaItem) recordInterest(metaItem.title, metaItem.uploader);

  const isYouTube = /(?:youtube\.com|youtu\.be)/i.test(url);
  const isKick = /kick\.com/i.test(url);
  const sectionArgs = section ? ['--download-sections', section] : [];

  const runSmartDownload = async (dlArgs) => {
    if (isKick) {
      try {
        return await runYtDlp(dlArgs, {
          useCookies: false,
          extraArgs: ['--impersonate', 'chrome']
        });
      } catch (_) {}
    }

    try {
      return await runYtDlp(dlArgs, { useCookies: isYouTube });
    } catch (firstErr) {
      try {
        return await runYtDlp(dlArgs, {
          useCookies: false,
          extraArgs: ['--no-check-certificates', '--impersonate', 'chrome']
        });
      } catch (_) {
        try {
          return await runYtDlp(dlArgs, {
            useCookies: false,
            extraArgs: [
              '--no-check-certificates',
              '--user-agent',
              'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36'
            ]
          });
        } catch (_) {
          throw firstErr;
        }
      }
    }
  };

  let statusMsg = null;
  try {
    const label = quality === 'audio' ? 'صوت MP3' : `دقة ${quality}p`;
    const rangeNote = sectionLabel ? ` | ⏱ ${sectionLabel}` : '';
    statusMsg = await bot.api.sendMessage(chatId, `⏳ جاري التحميل (${label}${rangeNote})، انتظر قليلاً...`);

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
      const safeName = `${(customTitle || 'audio').replace(/[\\/:*?"<>|]/g, '_')}.mp3`;
      await bot.api.sendAudio(chatId, new InputFile(outFile, safeName), {
        caption: `🎵 ${customTitle || 'تم تحميل الصوت'}${rangeNote} (${sizeMB.toFixed(1)} MB)`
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
    const safeTitle = (customTitle || (isKick ? 'kick_stream' : 'video')).replace(/[\\/:*?"<>|]/g, '_');

    // سقف الرفع الرسمي لبوتات تليكرام هو 50 MB للملف الواحد؛ لذا نقسم تلقائياً أي ملف يتجاوز 47 MB أو 30 دقيقة
    const MAX_TG_MB = 47;
    const MAX_PART_SEC = 1800;
    const exceedsTgBotLimit = sizeMB > MAX_TG_MB;
    const needsSplit =
      exceedsTgBotLimit ||
      (splitMode !== 'full' && (splitMode === 'split' || durationSec > MAX_PART_SEC));

    if (needsSplit && durationSec > 45) {
      const targetSec = exceedsTgBotLimit
        ? Math.max(60, Math.min(MAX_PART_SEC, Math.floor((43 / sizeMB) * durationSec)))
        : MAX_PART_SEC;

      await bot.api.sendMessage(
        chatId,
        `✂️ جاري تقسيم الفيديو (${formatDuration(durationSec)} | ${sizeMB.toFixed(1)} MB) إلى أجزاء متتابعة لتشغيلها بسلاسة في تليكرام...`
      );

      splitFiles = await splitVideoFile(outFile, targetSec, id);

      if (splitFiles.length > 1) {
        for (let i = 0; i < splitFiles.length; i++) {
          const partPath = splitFiles[i];
          const partMB = fs.statSync(partPath).size / (1024 * 1024);
          await bot.api.sendVideo(chatId, new InputFile(partPath, `${safeTitle}_part${i + 1}.mp4`), {
            caption: `🎬 ${customTitle || 'فيديو'}${rangeNote}\n📌 الجزء ${i + 1} من ${splitFiles.length} [${maxH}p] (${partMB.toFixed(1)} MB)`,
            supports_streaming: true
          });
        }
        if (statusMsg) await bot.api.deleteMessage(chatId, statusMsg.message_id).catch(() => {});
        return;
      }
    }

    await bot.api.sendVideo(chatId, new InputFile(outFile, `${safeTitle}.mp4`), {
      caption: `✅ ${customTitle || 'تم التحميل'}${rangeNote} [${maxH}p] (${sizeMB.toFixed(1)} MB)`,
      supports_streaming: true
    });

    if (statusMsg) await bot.api.deleteMessage(chatId, statusMsg.message_id).catch(() => {});
  } catch (err) {
    console.error('[DL_ERR]', err.message);
    const aiExplain = await askGemini(
      `فشل تحميل هذا الرابط في أداة yt-dlp: ${url}\n` +
      `رسالة الخطأ: ${err.message.slice(0, 400)}\n` +
      `اشرح للمستخدم بالعربية في سطرين فقط سبب فشل الرابط واقترح حلاً بديلاً إن وجد.`
    );
    const reasonText = aiExplain ? `\n\n🤖 التشخيص: ${aiExplain}` : '';
    await bot.api.sendMessage(chatId, `❌ تعذر تحميل الرابط:\n${err.message.slice(0, 220)}${reasonText}`);
  } finally {
    cleanup(outFile);
    cleanup(splitFiles);
  }
}

async function showVideoCardsPage(chatId, pageIndex) {
  const perPage = 5;
  const start = pageIndex * perPage;
  const slice = searchCache.results.slice(start, start + perPage);

  if (!slice.length) {
    return bot.api.sendMessage(chatId, 'لا توجد نتائج إضافية حالياً.');
  }

  for (let i = 0; i < slice.length; i++) {
    const v = slice[i];
    const idx = start + i;
    const num = idx + 1;
    const viewsText = formatViews(v.viewCount) ? `  |  👁 ${formatViews(v.viewCount)}` : '';
    const cardCaption =
      `${num}. ${v.title}\n` +
      `📺 ${v.uploader || 'YouTube'}\n` +
      `⏱ ${formatDuration(v.duration)}  |  📅 ${formatRelativeUploadTime(v)}${viewsText}`;

    const kb = new InlineKeyboard()
      .text('🎬 480p', `dl:${idx}:480`)
      .text('🔥 720p HD', `dl:${idx}:720`)
      .text('💎 1080p', `dl:${idx}:1080`)
      .row()
      .text('🎵 صوت MP3', `dl:${idx}:audio`)
      .text('🔔 اشتراك', `sub:${idx}`)
      .text('👍 عجبني', `like:${idx}`);

    try {
      await bot.api.sendPhoto(chatId, `https://i.ytimg.com/vi/${v.id}/hqdefault.jpg`, {
        caption: cardCaption,
        reply_markup: kb
      });
    } catch (_) {
      await bot.api.sendMessage(chatId, cardCaption, { reply_markup: kb });
    }
    await new Promise((r) => setTimeout(r, 150));
  }

  const hasMore = searchCache.results.length > start + perPage;
  if (hasMore) {
    const navKb = new InlineKeyboard().text('➡️ عرض المزيد من النتائج', `page:${pageIndex + 1}`);
    await bot.api.sendMessage(chatId, `تم عرض النتائج (${start + 1} - ${start + slice.length}):`, {
      reply_markup: navKb
    });
  }
}

async function executeSearch(chatId, rawQuery) {
  const query = rawQuery.replace(/^(?:بحث|يوتيوب)\s+/i, '').trim();
  const waitMsg = await bot.api.sendMessage(chatId, `🔍 جاري البحث في يوتيوب عن: "${query}"...`);

  const { items, correctionNote } = await smartYouTubeSearch(query);
  await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});

  if (!items.length) {
    return bot.api.sendMessage(chatId, `❌ لم يتم العثور على نتائج مطابقة لعبارة "${query}".`);
  }

  if (correctionNote) {
    await bot.api.sendMessage(chatId, correctionNote);
  }

  searchCache = { results: items, page: 0, query, mode: 'search' };
  writeJson(CACHE_FILE, searchCache);
  await showVideoCardsPage(chatId, 0);
}

// معالجة ضغطات الأزرار التفاعلية تحت الفيديوهات
bot.on('callback_query:data', async (ctx) => {
  const data = ctx.callbackQuery.data || '';
  const chatId = ctx.chat?.id;
  await ctx.answerCallbackQuery().catch(() => {});
  if (!chatId) return;

  if (data.startsWith('dl:')) {
    const [, idxStr, quality] = data.split(':');
    const item = searchCache.results[parseInt(idxStr, 10)];
    if (!item) return bot.api.sendMessage(chatId, 'انتهت صلاحية هذه القائمة، ابحث من جديد.');
    await sendMediaToChat(chatId, `https://www.youtube.com/watch?v=${item.id}`, { quality }, item);
    return;
  }

  if (data.startsWith('vid:')) {
    const [, videoId, quality] = data.split(':');
    await sendMediaToChat(chatId, `https://www.youtube.com/watch?v=${videoId}`, { quality });
    return;
  }

  if (data.startsWith('page:')) {
    const pageNum = parseInt(data.split(':')[1], 10);
    searchCache.page = pageNum;
    writeJson(CACHE_FILE, searchCache);
    await showVideoCardsPage(chatId, pageNum);
    return;
  }

  if (data.startsWith('like:')) {
    const item = searchCache.results[parseInt(data.split(':')[1], 10)];
    if (item) {
      recordInterest(item.title, item.uploader);
      await bot.api.sendMessage(chatId, `👍 تم حفظ اهتمامك بـ (${item.uploader}) لتحسين المقترحات القادمة.`);
    }
    return;
  }

  if (data.startsWith('sub:')) {
    const item = searchCache.results[parseInt(data.split(':')[1], 10)];
    if (!item) return;
    let channelId = item.channelId;
    let channelName = item.uploader;

    if (!channelId) {
      try {
        const rawInfo = await runYtDlp([`https://www.youtube.com/watch?v=${item.id}`, '--dump-json', '--no-download'], { timeoutMs: 20000 });
        const info = JSON.parse(rawInfo.trim().split('\n')[0]);
        channelId = info.channel_id || '';
        channelName = info.channel || info.uploader || channelName;
      } catch (_) {}
    }

    if (!channelId || !channelId.startsWith('UC')) {
      return bot.api.sendMessage(chatId, '❌ تعذر تحديد معرّف هذه القناة.');
    }

    if (subscriptions.some((s) => s.channelId === channelId)) {
      return bot.api.sendMessage(chatId, `✅ أنت مشترك بالفعل في قناة (${channelName}).`);
    }

    const realOk = await subscribeRealYouTubeAccount(channelId);
    const rssVids = await fetchChannelRssVideos(channelId);
    subscriptions.push({
      channelId,
      channelName,
      lastVideoId: rssVids[0]?.id || item.id,
      addedAt: Date.now()
    });
    writeJson(SUBS_FILE, subscriptions);
    recordInterest('', channelName);

    const note = realOk
      ? 'تم الاشتراك بحسابك الحقيقي على يوتيوب + تفعيل إشعارات تليكرام.'
      : 'تم تفعيل إشعارات القناة في تليكرام فوراً.';
    await bot.api.sendMessage(chatId, `🔔 تم الاشتراك في قناة: ${channelName}\n${note}`);
  }
});

bot.command('start', async (ctx) => {
  const mainKb = new InlineKeyboard()
    .text('📺 مقترحات يوتيوب', 'cmd:feed')
    .text('🔔 قنواتي', 'cmd:subs')
    .row()
    .text('🟢 فحص حالة السيرفر', 'cmd:ping');

  await ctx.reply(
    `أهلاً بك في بوت الميديا والذكاء الاصطناعي المتكامل (24/7)!\n` +
    `🆔 معرّف حسابك: ${ctx.from.id}\n\n` +
    `• اكتب أي اسم للبحث في يوتيوب مع أزرار تحميل مباشرة.\n` +
    `• الصق أي رابط (يوتيوب، Kick، تيك توك، إنستغرام، أو رابط مباشر).\n` +
    `• للقص الزمني أرسل مثلاً: اول 3 ساعات https://kick.com/...\n` +
    `• أرسل كلمة (مقترحات) لتصفح مقترحات يوتيوب، أو اسأل الذكاء الاصطناعي عن أي شيء.`,
    { reply_markup: mainKb }
  );
});

bot.on('message:text', async (ctx) => {
  const text = (ctx.message.text || '').trim();
  const chatId = ctx.chat.id;
  if (!text || text.startsWith('/start')) return;

  if (/^(حالة|فحص|ping|تيست|\/ping)$/i.test(text)) {
    const aiStatus = process.env.GEMINI_API_KEY ? 'مفعّل ✅' : 'غير مضاف';
    const cookieStatus = HAS_COOKIES ? 'مفعّلة ✅' : 'غير مضافة';
    const patStatus = process.env.GH_TOKEN ? 'مفعّل ✅' : 'افتراضي';
    return ctx.reply(
      `🟢 بوت تليكرام متصل وشغال 24/7 بدون توقف.\n` +
      `🤖 الذكاء الاصطناعي (Gemini): ${aiStatus}\n` +
      `🍪 كوكيز يوتيوب: ${cookieStatus}\n` +
      `🔔 القنوات المشترك بها: ${subscriptions.length} قناة\n` +
      `♻️ التجديد التلقائي للسيرفر: ${patStatus}`
    );
  }

  if (/^(مقترحات|المقترحات|الرئيسية|تصفح|اقترحلي|اقترح|\/feed)$/i.test(text)) {
    const waitMsg = await ctx.reply('📺 جاري تجهيز مقترحات يوتيوب المخصصة لك...');
    const feedItems = await buildYouTubeRecommendations();
    await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
    if (!feedItems.length) {
      return ctx.reply('تعذر جلب المقترحات حالياً، جرّب البحث عن أي فيديو أولاً.');
    }
    searchCache = { results: feedItems, page: 0, query: 'مقترحات يوتيوب', mode: 'feed' };
    writeJson(CACHE_FILE, searchCache);
    return showVideoCardsPage(chatId, 0);
  }

  if (/^(قنواتي|اشتراكاتي|القنوات|\/subs)$/i.test(text)) {
    if (!subscriptions.length) {
      return ctx.reply('📭 لم تشترك في أي قناة بعد. اضغط زر (🔔 اشتراك) تحت أي فيديو أو أرسل رابط القناة.');
    }
    const list = subscriptions.map((s, i) => `${i + 1}. ${s.channelName}`).join('\n');
    return ctx.reply(`📺 القنوات المشترك بها (${subscriptions.length}):\n\n${list}\n\nأرسل (فحص القنوات) للتحقق الآن، أو (الغاء اشتراك 1) للحذف.`);
  }

  if (/^(فحص القنوات|تحديث القنوات)$/i.test(text)) {
    if (!subscriptions.length) return ctx.reply('لا توجد قنوات مشترك بها حالياً.');
    await ctx.reply('🔎 جاري فحص القنوات المشترك بها...');
    await checkSubscriptionsForNewVideos(true);
    return;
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
    if (!removed) return ctx.reply('لم يتم العثور على هذه القناة في اشتراكاتك.');
    writeJson(SUBS_FILE, subscriptions);
    return ctx.reply(`🗑️ تم إلغاء الاشتراك من قناة: ${removed.channelName}`);
  }

  const subLinkMatch = text.match(/^(?:اشتراك|اشترك)\s+(https?:\/\/[^\s]+)$/i);
  if (subLinkMatch) {
    const target = subLinkMatch[1].trim();
    try {
      const rawInfo = await runYtDlp([target, '--playlist-items', '1', '--dump-json', '--flat-playlist'], { timeoutMs: 25000 });
      const info = JSON.parse(rawInfo.trim().split('\n')[0]);
      const channelId = info.channel_id || info.playlist_channel_id || '';
      const channelName = info.channel || info.uploader || 'قناة يوتيوب';
      if (!channelId.startsWith('UC')) return ctx.reply('❌ تعذر تحديد معرّف القناة من هذا الرابط.');
      if (subscriptions.some((s) => s.channelId === channelId)) {
        return ctx.reply(`✅ أنت مشترك بالفعل في قناة (${channelName}).`);
      }
      await subscribeRealYouTubeAccount(channelId);
      const rssVids = await fetchChannelRssVideos(channelId);
      subscriptions.push({ channelId, channelName, lastVideoId: rssVids[0]?.id || '', addedAt: Date.now() });
      writeJson(SUBS_FILE, subscriptions);
      return ctx.reply(`🔔 تم الاشتراك وتفعيل إشعارات قناة: ${channelName}`);
    } catch (_) {
      return ctx.reply('❌ تعذر قراءة بيانات القناة من الرابط.');
    }
  }

  // اكتشاف أي رابط (YouTube, Kick, TikTok, Instagram, روابط مباشرة)
  const urlMatch = text.match(/(https?:\/\/[^\s]+)/i);
  if (urlMatch) {
    const cleanUrl = urlMatch[1].replace(/[)>\]"']+$/, '');
    const surroundingText = text.replace(urlMatch[1], ' ').trim();
    const isDirectExtension = /\.(zip|rar|7z|apk|ipa|pdf|exe|dmg|iso|mp3|m4a|wav|aac|ogg|flac|mp4|mkv|avi|mov|webm|ts)(\?.*)?$/i.test(cleanUrl);
    const isKnownVideoSite = /(?:youtube\.com|youtu\.be|kick\.com|tiktok\.com|instagram\.com|facebook\.com|fb\.watch|twitter\.com|x\.com|vimeo\.com|dailymotion\.com|twitch\.tv|soundcloud\.com|t\.me)/i.test(cleanUrl);

    if (isDirectExtension && !isKnownVideoSite) {
      const urlName = decodeURIComponent(path.basename(new URL(cleanUrl).pathname) || 'download.bin');
      const tempFile = `/tmp/file_${Date.now()}_${urlName.replace(/[\\/:*?"<>|]/g, '_')}`;
      const waitMsg = await ctx.reply(`📥 جاري سحب الملف المباشر (${urlName})...`);
      try {
        await downloadDirectFile(cleanUrl, tempFile);
        await bot.api.sendDocument(chatId, new InputFile(tempFile, urlName));
        await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
        return;
      } catch (_) {
        cleanup(tempFile);
        await bot.api.deleteMessage(chatId, waitMsg.message_id).catch(() => {});
      }
    }

    const options = parseModifiers(surroundingText);
    await sendMediaToChat(chatId, cleanUrl, options, null);
    return;
  }

  // التوجيه الذكي عبر Gemini بين (سؤال عام) و (بحث يوتيوب)
  const isExplicitAi = /^(?:ذكاء|سؤال|اسأل|ai)\s+/i.test(text);
  const isExplicitYt = /^(?:بحث|يوتيوب|فيديو|اغنية|أغنية|حلقة|مقطع)\s+/i.test(text);

  if (isExplicitAi) {
    const q = text.replace(/^(?:ذكاء|سؤال|اسأل|ai)\s+/i, '').trim();
    const aiReply = await askGemini(`أجب المستخدم بوضوح واختصار عملي باللغة العربية:\n${q}`, { timeoutMs: 20000 });
    return ctx.reply(aiReply || '❌ تعذر الاتصال بالذكاء الاصطناعي حالياً.');
  }

  if (!isExplicitYt && process.env.GEMINI_API_KEY) {
    const routerRaw = await askGemini(
      `صنّف رسالة المستخدم التالية في تليكرام وأرجع JSON فقط:\n` +
      `{"type":"chat"|"search","reply":string,"query":string}\n` +
      `القواعد:\n` +
      `- إذا كانت الرسالة سؤالاً عاماً، طلب كتابة، ترجمة، برمجة، معلومة، أو دردشة: اجعل type="chat" واكتب الإجابة الكاملة باللغة العربية في "reply".\n` +
      `- إذا كانت الرسالة اسم فنان، أغنية، مسلسل، فيلم، قناة، أو بحث عن فيديو: اجعل type="search" واكتب عبارة البحث في "query".\n` +
      `رسالة المستخدم: "${text}"`,
      { jsonMode: true, timeoutMs: 12000 }
    );

    if (routerRaw) {
      try {
        const decision = JSON.parse(routerRaw);
        if (decision.type === 'chat' && decision.reply) {
          return ctx.reply(decision.reply);
        }
        if (decision.type === 'search' && decision.query) {
          return executeSearch(chatId, decision.query);
        }
      } catch (_) {}
    }
  }

  await executeSearch(chatId, text);
});

setTimeout(() => checkSubscriptionsForNewVideos(false), 30000);
setInterval(() => checkSubscriptionsForNewVideos(false), 10 * 60 * 1000);

bot.start({
  onStart: () => console.log('Telegram Bot started and listening 24/7!')
});
