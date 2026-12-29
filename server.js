const express = require('express');
const { spawn } = require('child_process');
const path = require('path');
const os = require('os');
const fs = require('fs');
const crypto = require('crypto');
const http = require('http');
const https = require('https');
const { Worker } = require('bullmq');

const { redisOptions, redisConnection, downloadQueue, scrapeQueue, activeProcesses, isRedisReady, isRedisAlive } = require('./queue');
const { extractInstagramUsername, downloadInstagramProfile, isInstaloaderAvailable } = require('./instagramService');
const {
  startInstagramLoginPopup,
  cancelInstagramLoginPopup,
  openInstagramInBrowser,
  getInstagramSessionStatus,
  clearInstagramSession,
  saveManualSession,
  findBrowserExe
} = require('./instagramAuthService');
const {
  isBridgeConnected,
  getBridgeState,
  handleBridgePoll,
  handleBridgeResult,
  getCookiesSummary,
  saveGenericCookies,
  clearDomainCookies,
  ensureCdpBrowser,
  scanWebpage,
  sniffMediaStream,
  scrapePageAllMedia
} = require('./scraperService');

const app = express();
const PORT = 3456;

// ── Process-Level Socket / Error Guards ──────────────────────────────────────
process.on('uncaughtException', (err) => {
  console.warn('  ⚠️ Handled Uncaught Exception:', err && err.message ? err.message : err);
});

process.on('unhandledRejection', (reason) => {
  console.warn('  ⚠️ Handled Unhandled Rejection:', reason && reason.message ? reason.message : reason);
});

// ── Paths ──────────────────────────────────────────────────────────────────
const YTDLP_EXE     = path.join(__dirname, 'yt-dlp.exe');
const GALLERYDL_EXE = path.join(__dirname, 'gallery-dl.exe');
const COOKIES       = path.join(__dirname, 'cookies.txt');
const QUEUE_STATE_FILE = path.join(__dirname, 'queue-state.json');
const SCRAPE_ARCHIVE_FILE = path.join(__dirname, 'scrape-archive.json');
const DOWNLOAD_DIR  = path.join(os.homedir(), 'Downloads', 'yt-dlp');

// Ensure download directories exist
if (!fs.existsSync(DOWNLOAD_DIR)) {
  fs.mkdirSync(DOWNLOAD_DIR, { recursive: true });
}
const IG_DOWNLOAD_DIR = path.join(DOWNLOAD_DIR, 'Instagram');
if (!fs.existsSync(IG_DOWNLOAD_DIR)) {
  fs.mkdirSync(IG_DOWNLOAD_DIR, { recursive: true });
}

// ── In-Memory Job Snapshot (Synchronized with BullMQ & SSE) ──────────────────
// Map of jobId -> { id, type, url, status, progress, title, error, log, badge }
const jobs = new Map();
const sseClients = new Set();

function broadcast(data) {
  const msg = `data: ${JSON.stringify(data)}\n\n`;
  for (const res of sseClients) {
    try { res.write(msg); } catch (_) {}
  }
}

app.use(express.json({ limit: '5mb' }));
app.use((req, res, next) => {
  if (req.path.startsWith('/scraper/bridge') || req.path === '/scraper/push-scan') {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
    if (req.method === 'OPTIONS') return res.sendStatus(204);
  }
  next();
});
app.use(express.static(path.join(__dirname, 'public')));

function sanitizeFileName(name) {
  return String(name || '')
    .replace(/[<>:"/\\|?*\x00-\x1F]/g, '_')
    .replace(/\s+/g, ' ')
    .trim()
    .slice(0, 120)
    .replace(/[\s.]+$/, '');
}

function extractOutputIdFromUrl(rawUrl) {
  if (!rawUrl || typeof rawUrl !== 'string') return '';
  try {
    const u = new URL(rawUrl);
    const segs = u.pathname.split('/').filter(Boolean);
    // Prefer a numeric or alphanumeric media ID segment (skip generic words like 'play', 'watch', 'video')
    const idSeg = [...segs].reverse().find(s => /^[0-9]{4,}$/.test(s))
      || [...segs].reverse().find(s => !/^(play|watch|video|videos|embed|index)$/i.test(s) && /^[A-Za-z0-9_-]{4,24}$/.test(s));
    if (idSeg) return idSeg;
  } catch (_) {}
  return crypto.createHash('sha1').update(String(rawUrl)).digest('hex').slice(0, 8);
}

let saveQueueTimer = null;
function saveQueueStateNow() {
  try {
    const list = [...jobs.entries()].map(([id, j]) => ({
      ...serializeJob(id, j),
      mode: j.mode || 'auto',
      useCookies: j.useCookies !== false
    }));
    const tmp = QUEUE_STATE_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify({ savedAt: Date.now(), jobs: list }, null, 2), 'utf8');
    fs.renameSync(tmp, QUEUE_STATE_FILE);
  } catch (e) {
    console.warn('  ⚠️ Could not persist queue state:', e.message);
  }
}

function scheduleSaveQueueState() {
  if (saveQueueTimer) clearTimeout(saveQueueTimer);
  saveQueueTimer = setTimeout(() => {
    saveQueueTimer = null;
    saveQueueStateNow();
  }, 250);
}

// ── Scrape Download Archive & Disk Deduplication ─────────────────────────────
const scrapeArchive = new Map(); // key (normalized pageUrl or outputId) -> { pageUrl, outputId, title, fileName, savedAt }

function normalizePageUrl(rawUrl) {
  return String(rawUrl || '').trim().split('#')[0].replace(/\/+$/, '');
}

function loadScrapeArchive() {
  if (!fs.existsSync(SCRAPE_ARCHIVE_FILE)) return;
  try {
    const data = JSON.parse(fs.readFileSync(SCRAPE_ARCHIVE_FILE, 'utf8'));
    if (Array.isArray(data.entries)) {
      for (const e of data.entries) {
        if (!e) continue;
        if (e.pageUrl) scrapeArchive.set('url:' + normalizePageUrl(e.pageUrl), e);
        if (e.outputId) scrapeArchive.set('id:' + e.outputId, e);
      }
    }
  } catch (e) {
    console.warn('  ⚠️ Could not load scrape-archive.json:', e.message);
  }
}

function saveScrapeArchiveNow() {
  try {
    const unique = new Map();
    for (const e of scrapeArchive.values()) {
      const k = e.outputId || normalizePageUrl(e.pageUrl);
      if (k) unique.set(k, e);
    }
    const tmp = SCRAPE_ARCHIVE_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify({ updatedAt: Date.now(), entries: Array.from(unique.values()) }, null, 2), 'utf8');
    fs.renameSync(tmp, SCRAPE_ARCHIVE_FILE);
  } catch (_) {}
}

function recordScrapedDownload({ pageUrl, outputId, title, fileName = '' }) {
  const normUrl = normalizePageUrl(pageUrl);
  const oid = outputId || extractOutputIdFromUrl(pageUrl);
  const entry = {
    pageUrl: normUrl,
    outputId: oid,
    title: title || '',
    fileName: fileName || '',
    savedAt: Date.now()
  };
  if (normUrl) scrapeArchive.set('url:' + normUrl, entry);
  if (oid) scrapeArchive.set('id:' + oid, entry);
  saveScrapeArchiveNow();
}

const COMPLETED_MEDIA_RE = /\.(mp4|mkv|webm|mov|m4v)$/i;
function findExistingDownload(pageUrl, title = '') {
  const normUrl = normalizePageUrl(pageUrl);
  const outputId = extractOutputIdFromUrl(normUrl);

  let files = [];
  try {
    files = fs.readdirSync(DOWNLOAD_DIR);
  } catch (_) {
    return null;
  }

  const completedFiles = files.filter(f => {
    if (!COMPLETED_MEDIA_RE.test(f)) return false;
    try {
      const st = fs.statSync(path.join(DOWNLOAD_DIR, f));
      return st.isFile() && st.size > 102400; // > 100 KB
    } catch (_) {
      return false;
    }
  });

  // 1. Exact ID match on disk: "... [<outputId>].mp4"
  if (outputId) {
    const idMarker = `[${sanitizeFileName(outputId)}]`;
    const byId = completedFiles.find(f => f.includes(idMarker));
    if (byId) {
      // Completed media is already saved; clean up any orphaned temp/part/ytdl files for this ID
      try {
        for (const f of files) {
          if (f.includes(idMarker) && (/\.part/i.test(f) || /\.ytdl$/i.test(f))) {
            try { fs.unlinkSync(path.join(DOWNLOAD_DIR, f)); } catch (_) {}
          }
        }
      } catch (_) {}
      return byId;
    }

    // Only reject as unfinished if incomplete .part/.ytdl files exist AND no completed file was found
    const hasPartial = files.some(f => f.includes(idMarker) && (/\.part/i.test(f) || /\.ytdl$/i.test(f)));
    if (hasPartial) return null;
  }

  // 2. Check archive entry & confirm a corresponding file still exists on disk
  const archived = (normUrl && scrapeArchive.get('url:' + normUrl)) || (outputId && scrapeArchive.get('id:' + outputId));
  if (archived) {
    if (archived.fileName && completedFiles.includes(archived.fileName)) {
      return archived.fileName;
    }
    const safeArchTitle = sanitizeFileName(archived.title || '');
    if (safeArchTitle.length >= 16) {
      const byArchTitle = completedFiles.find(f => f.startsWith(safeArchTitle));
      if (byArchTitle) return byArchTitle;
    }
  }

  // 3. Fallback title prefix match on disk when descriptive title is known
  const safeTitle = sanitizeFileName(title);
  if (safeTitle.length >= 16) {
    const byTitle = completedFiles.find(f => f.startsWith(safeTitle));
    if (byTitle) return byTitle;
  }

  return null;
}

loadScrapeArchive();

// ── yt-dlp Worker Handler ────────────────────────────────────────────────────
const STREAM_EXPIRED_RE = /(HTTP Error 410|410:\s*Gone|HTTP Error 403|403:\s*Forbidden|HTTP Error 401|401:\s*Unauthorized|Unable to download fragment)/i;
const FRAG_CORRUPT_RE = /(Errno 2|No such file or directory|part-Frag|unable to rename)/i;

function makeTypedError(message, code) {
  const err = new Error(message || 'Download error');
  err.code = code;
  return err;
}

function cleanupPartialFilesForId(customId) {
  const safeId = sanitizeFileName(customId);
  if (!safeId) return 0;
  let removed = 0;
  try {
    const marker = `[${safeId}]`;
    const files = fs.readdirSync(DOWNLOAD_DIR);
    for (const f of files) {
      if (f.includes(marker) && (/\.part/i.test(f) || /\.ytdl$/i.test(f))) {
        try {
          fs.unlinkSync(path.join(DOWNLOAD_DIR, f));
          removed++;
        } catch (_) {}
      }
    }
  } catch (_) {}
  return removed;
}

function cleanupBrokenFragFiles(customId, targetFilePath = '') {
  let removed = 0;
  try {
    if (targetFilePath && fs.existsSync(targetFilePath)) {
      try {
        fs.unlinkSync(targetFilePath);
        removed++;
      } catch (_) {}
    }
    const safeId = sanitizeFileName(customId);
    const files = fs.readdirSync(DOWNLOAD_DIR);
    for (const f of files) {
      if (!f.includes('part-Frag')) continue;
      if (safeId && f.includes(`[${safeId}]`)) {
        try {
          fs.unlinkSync(path.join(DOWNLOAD_DIR, f));
          removed++;
        } catch (_) {}
      } else if (!safeId) {
        try {
          const fullP = path.join(DOWNLOAD_DIR, f);
          const st = fs.statSync(fullP);
          if (Date.now() - st.mtimeMs > 60000 || st.size === 0) {
            fs.unlinkSync(fullP);
            removed++;
          }
        } catch (_) {}
      }
    }
  } catch (_) {}
  return removed;
}

function runYtdlpDownload(job) {
  return new Promise((resolve, reject) => {
    const {
      url,
      resolvedHeaders,
      customOutputTitle,
      customOutputId,
      useCookies = true,
      abortSignal = null,
      detectExpiry = false,
      noContinue = false,
      impersonateTarget = ''
    } = job.data;
    const id = job.id;

    if (abortSignal && abortSignal.aborted) {
      return reject(new Error('Cancelled by user'));
    }

    const j = jobs.get(id);
    if (j) {
      j.status = 'downloading';
      j.log = 'Connecting to stream source...';
      broadcast({ type: 'job', ...j });
    }

    const safeCustomTitle = sanitizeFileName(customOutputTitle);
    const outputId = customOutputId || extractOutputIdFromUrl(url);
    const safeCustomId = sanitizeFileName(outputId);

    // Wipe any leftover 0-byte or corrupted in-flight fragment files so yt-dlp won't crash on [Errno 2]
    if (safeCustomId) {
      cleanupBrokenFragFiles(safeCustomId);
    }

    const outTemplate = safeCustomTitle
      ? path.join(DOWNLOAD_DIR, `${safeCustomTitle} [${safeCustomId || '%(id)s'}].%(ext)s`)
      : path.join(DOWNLOAD_DIR, '%(title)s [%(id)s].%(ext)s');

    const args = [
      '--no-playlist',
      '--concurrent-fragments', '1',
      '--socket-timeout', '20',
      '--retries', '5',
      '--fragment-retries', '5',
      '--file-access-retries', '10',
      '--retry-sleep', 'file_access:linear=1::2',
      '--windows-filenames',
      '--js-runtimes', `node:${process.execPath}`,
      '-o', outTemplate,
      '--newline',
      '--progress-template', '%(progress._percent_str)s|%(info.title)s|%(progress._speed_str)s|%(progress._eta_str)s',
    ];

    if (noContinue) {
      args.push('--no-continue');
    }
    if (impersonateTarget) {
      args.push('--impersonate', impersonateTarget);
    }

    if (resolvedHeaders && resolvedHeaders.referer) {
      args.push('--referer', resolvedHeaders.referer);
    }
    if (resolvedHeaders && resolvedHeaders.userAgent) {
      args.push('--user-agent', resolvedHeaders.userAgent);
    }
    if (resolvedHeaders && resolvedHeaders.cookieHeader) {
      args.push('--add-header', `Cookie:${resolvedHeaders.cookieHeader}`);
    }

    let tempCookiesPath = null;
    if (useCookies && fs.existsSync(COOKIES)) {
      try {
        tempCookiesPath = path.join(os.tmpdir(), `ytdlp_cookies_${id}.txt`);
        fs.copyFileSync(COOKIES, tempCookiesPath);
        args.push('--cookies', tempCookiesPath);
      } catch (_) {
        args.push('--cookies', COOKIES);
      }
    }

    args.push(url);

    const proc = spawn(YTDLP_EXE, args, { windowsHide: true });
    activeProcesses.set(id, proc);

    let progress = 0;
    let title = job.data.title || url;
    let settled = false;
    let expiredHitCount = 0;
    let lastProgressAt = Date.now();
    let stallTimer = null;

    const killProc = () => {
      try {
        proc.kill('SIGTERM');
        if (proc.pid) {
          spawn('taskkill', ['/pid', proc.pid.toString(), '/f', '/t'], { windowsHide: true });
        }
      } catch (_) {}
    };

    const cleanup = () => {
      if (stallTimer) clearInterval(stallTimer);
      activeProcesses.delete(id);
      if (tempCookiesPath && fs.existsSync(tempCookiesPath)) {
        try { fs.unlinkSync(tempCookiesPath); } catch (_) {}
      }
    };

    const triggerExpired = (reason) => {
      if (!detectExpiry || settled) return;
      settled = true;
      killProc();
      cleanup();
      reject(makeTypedError(reason, 'STREAM_EXPIRED'));
    };

    if (detectExpiry) {
      stallTimer = setInterval(() => {
        if (settled) return;
        // Never stall-abort when the download has reached 98%+ (it is finalizing or renaming)
        if (progress >= 98) return;
        if (Date.now() - lastProgressAt > 90000) {
          triggerExpired('Download stalled for 90s without progress');
        }
      }, 5000);
    }

    const checkLineForExpiry = (line) => {
      if (!detectExpiry || !line) return;
      // Never abort for stream expiry if already at 98%+ (all video fragments downloaded)
      if (progress >= 98) return;
      if (STREAM_EXPIRED_RE.test(line)) {
        expiredHitCount++;
        if (expiredHitCount >= 2) {
          triggerExpired(`Stream token expired (${line.slice(0, 90)})`);
        }
      }
    };

    proc.stdout.on('data', (chunk) => {
      const lines = chunk.toString().split(/[\r\n]+/);
      for (const line of lines) {
        const trimmed = line.trim();
        if (!trimmed) continue;

        checkLineForExpiry(trimmed);
        if (settled) return;

        // Custom template: "XX.X%|Title|Speed|ETA"
        if (trimmed.includes('|')) {
          const parts = trimmed.split('|');
          if (parts.length >= 2) {
            const pct = parts[0];
            const extractedTitle = parts[1];
            const speed = parts[2];
            const eta = parts[3];
            const num = parseFloat(pct.replace('%', ''));
            if (!isNaN(num)) {
              progress = num;
              lastProgressAt = Date.now();
              expiredHitCount = 0;
              const isGenericTitle = !extractedTitle || extractedTitle === 'NA' || /^(index|master|playlist|chunklist|video|stream)$/i.test(extractedTitle.trim());
              if (!customOutputTitle && !isGenericTitle) {
                title = extractedTitle;
              }
              let logMsg = `Speed: ${speed || 'N/A'} • ETA: ${eta || 'N/A'}`;
              if (job && typeof job.updateProgress === 'function') {
                try { job.updateProgress({ progress, title, log: logMsg }); } catch (_) {}
              }
              const item = jobs.get(id);
              if (item) {
                item.progress = progress;
                item.title = title;
                item.log = logMsg;
                item.status = 'downloading';
                item.stage = 'downloading';
              }
              broadcast({ type: 'progress', id, status: 'downloading', stage: 'downloading', progress, title, log: logMsg });
              continue;
            }
          }
        }

        if (trimmed.startsWith('[download]')) {
          const m = trimmed.match(/(\d+\.?\d*)%/);
          if (m) {
            progress = parseFloat(m[1]);
          }
          if (!/Got error:|Retrying/i.test(trimmed)) {
            lastProgressAt = Date.now();
          }
          const item = jobs.get(id);
          if (item) {
            item.progress = progress;
            item.log = trimmed;
            item.status = 'downloading';
            item.stage = 'downloading';
          }
          broadcast({ type: 'progress', id, status: 'downloading', stage: 'downloading', progress, title: item ? item.title : title, log: trimmed });
        } else {
          // General informational line (e.g. "[info] Extracting URL: ...")
          const item = jobs.get(id);
          if (item) {
            item.log = trimmed;
            item.status = 'downloading';
            item.stage = 'downloading';
          }
          broadcast({ type: 'progress', id, status: 'downloading', stage: 'downloading', progress, title: item ? item.title : title, log: trimmed });
        }
      }
    });

    let stderrBuf = '';
    proc.stderr.on('data', (chunk) => {
      const text = chunk.toString();
      stderrBuf += text;
      const lines = text.split(/[\r\n]+/).map(l => l.trim()).filter(Boolean);
      for (const l of lines) {
        checkLineForExpiry(l);
      }
      if (settled) return;
      const lastLine = lines[lines.length - 1];
      if (lastLine && !lastLine.includes('frame=') && !lastLine.includes('fps=')) {
        const item = jobs.get(id);
        if (item) { item.log = lastLine; }
        broadcast({ type: 'progress', id, status: 'downloading', progress, title, log: lastLine });
      }
    });

    if (abortSignal) {
      abortSignal.addEventListener('abort', () => {
        if (settled) return;
        settled = true;
        killProc();
        cleanup();
        reject(new Error('Cancelled by user'));
      }, { once: true });
    }

    proc.on('close', async (code) => {
      if (settled) return;
      settled = true;
      cleanup();
      if (code === 0 || progress >= 98) {
        // Clean up any leftover .ytdl file
        if (safeCustomId) {
          try {
            const files = fs.readdirSync(DOWNLOAD_DIR);
            const marker = `[${safeCustomId}]`;
            for (const f of files) {
              if (f.includes(marker) && /\.ytdl$/i.test(f)) {
                try { fs.unlinkSync(path.join(DOWNLOAD_DIR, f)); } catch (_) {}
              }
            }
          } catch (_) {}
        }

        // Ensure that if .part still exists on disk, it gets safely renamed to .mp4
        if (safeCustomId) {
          try {
            const files = fs.readdirSync(DOWNLOAD_DIR);
            const marker = `[${safeCustomId}]`;
            const partFile = files.find(f => f.includes(marker) && /\.part$/i.test(f) && !f.includes('part-Frag'));
            if (partFile) {
              const src = path.join(DOWNLOAD_DIR, partFile);
              const dst = src.replace(/\.part$/i, '');
              if (!fs.existsSync(dst)) {
                for (let r = 0; r < 5; r++) {
                  try {
                    fs.renameSync(src, dst);
                    break;
                  } catch (_) {
                    await new Promise(res => setTimeout(res, 1000));
                  }
                }
              }
            }
          } catch (_) {}
        }

        return resolve({ title, progress: 100 });
      } else {
        // Check for Windows [WinError 32] rename lock:
        // Even if yt-dlp exited with error, the file download may have fully finished,
        // and Windows Defender/antivirus just held a temporary lock during the final rename.
        if (/unable to rename file|WinError 32/i.test(stderrBuf)) {
          console.log(`  🛡️ [${id}] Windows rename lock detected: attempting safe Node rename fallback...`);
          let resolvedByRename = false;
          let dstTarget = '';
          let srcPart = '';

          const renameMatch = stderrBuf.match(/Unable to rename file[\s\S]*?'([^']+)'\s*->\s*'([^']+)'/i);
          if (renameMatch && renameMatch[1] && renameMatch[2]) {
            srcPart = renameMatch[1].trim().replace(/\\\\/g, '\\');
            dstTarget = renameMatch[2].trim().replace(/\\\\/g, '\\').replace(/['"].*$/, '');
          } else if (safeCustomId) {
            try {
              const files = fs.readdirSync(DOWNLOAD_DIR);
              const marker = `[${safeCustomId}]`;
              const foundPart = files.find(f => f.includes(marker) && /\.part$/i.test(f) && !f.includes('part-Frag'));
              if (foundPart) {
                srcPart = path.join(DOWNLOAD_DIR, foundPart);
                dstTarget = srcPart.replace(/\.part$/i, '');
              }
            } catch (_) {}
          }

          if (srcPart || dstTarget) {
            for (let r = 0; r < 8; r++) {
              await new Promise(res => setTimeout(res, 1000));
              try {
                if (dstTarget && fs.existsSync(dstTarget) && fs.statSync(dstTarget).size > 102400) {
                  resolvedByRename = true;
                  if (srcPart && fs.existsSync(srcPart)) {
                    try { fs.unlinkSync(srcPart); } catch (_) {}
                  }
                  break;
                }
                if (srcPart && fs.existsSync(srcPart)) {
                  fs.renameSync(srcPart, dstTarget);
                  resolvedByRename = true;
                  break;
                }
              } catch (_) {}
            }
          }

          if (resolvedByRename && dstTarget && fs.existsSync(dstTarget)) {
            console.log(`  ✅ [${id}] Successfully renamed locked file on disk: ${path.basename(dstTarget)}`);
            try {
              const ytdlFile = dstTarget + '.ytdl';
              if (fs.existsSync(ytdlFile)) fs.unlinkSync(ytdlFile);
            } catch (_) {}
            return resolve({ title, progress: 100 });
          }
        }

        // Clean up broken fragment file if mentioned in error
        if (/part-Frag/i.test(stderrBuf)) {
          const fragMatch = stderrBuf.match(/['"]([^'"]+part-Frag\d+)['"]/i);
          if (fragMatch && fragMatch[1]) {
            try {
              const matchedFrag = fragMatch[1].replace(/\\\\/g, '\\');
              cleanupBrokenFragFiles(safeCustomId, matchedFrag);
            } catch (_) {}
          } else {
            cleanupBrokenFragFiles(safeCustomId);
          }
        }

        const errLines = stderrBuf.split('\n').map(l => l.trim()).filter(Boolean);
        const lastErr = errLines.reverse().find(l => l.includes('ERROR') || l.includes('error') || l.includes('Unable') || l.includes('Sign in') || l.includes('429')) || errLines[0] || `exit code ${code}`;
        let cleanErr = lastErr.replace(/^ERROR:\s*/i, '');
        if (cleanErr.includes('[instagram:user]') || (cleanErr.includes('Unable to extract data') && cleanErr.includes('instagram'))) {
          cleanErr = 'Instagram profiles cannot be downloaded via standard yt-dlp. Please use the Instagram Profile Downloader tab with your cookies.txt.';
        } else if (cleanErr.includes('empty media response') || cleanErr.includes('Instagram API is not granting access')) {
          cleanErr = 'Instagram requires login cookies. Please export cookies (including sessionid) to cookies.txt.';
        }
        if (detectExpiry && FRAG_CORRUPT_RE.test(stderrBuf)) {
          return reject(makeTypedError(cleanErr, 'FRAG_CORRUPT'));
        }
        if (detectExpiry && (STREAM_EXPIRED_RE.test(stderrBuf) || /timed out/i.test(cleanErr))) {
          return reject(makeTypedError(cleanErr, 'STREAM_EXPIRED'));
        }
        reject(new Error(cleanErr));
      }
    });

    proc.on('error', (err) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(err);
    });
  });
}

const STANDARD_FALLBACK_ERR_RE = /(ConnectionResetError|10054|TransportError|Unable to download webpage|HTTP Error 403|HTTP Error 429|JSONDecodeError|Failed to parse JSON|Unsupported URL|No video formats found|Unable to extract|RemoteDisconnected|SSL|timed out)/i;

async function runSmartStandardDownload(job) {
  const id = job.id;
  const url = job.data.url;
  const abortSignal = job.data.abortSignal || null;

  try {
    return await runYtdlpDownload(job);
  } catch (firstErr) {
    const msg = firstErr && firstErr.message ? firstErr.message : '';
    if ((abortSignal && abortSignal.aborted) || /Cancelled by user/i.test(msg)) {
      throw firstErr;
    }
    if (!STANDARD_FALLBACK_ERR_RE.test(msg) || !/^https?:\/\//i.test(url)) {
      throw firstErr;
    }

    const j = jobs.get(id);
    if (j) {
      j.status = 'downloading';
      j.log = 'Connection reset or blocked — retrying with browser TLS impersonation...';
      broadcast({ type: 'job', ...j });
    }

    try {
      return await runYtdlpDownload({
        ...job,
        data: { ...job.data, impersonateTarget: 'chrome' }
      });
    } catch (secondErr) {
      const msg2 = secondErr && secondErr.message ? secondErr.message : '';
      if ((abortSignal && abortSignal.aborted) || /Cancelled by user/i.test(msg2)) {
        throw secondErr;
      }

      if (j) {
        j.status = 'downloading';
        j.log = 'Extractor failed — sniffing live media stream in browser...';
        broadcast({ type: 'job', ...j });
      }

      try {
        const sniffed = await sniffMediaStream({
          url,
          mode: 'auto',
          cookiesFilePath: COOKIES,
          abortSignal
        });

        if (j) {
          j.title = sniffed.title || j.title;
          j.streamUrl = sniffed.mediaUrl;
          j.log = `Stream captured via ${sniffed.via || 'browser'}! Downloading direct media...`;
          broadcast({ type: 'job', ...j });
        }

        return await runYtdlpDownload({
          id,
          data: {
            ...job.data,
            url: sniffed.mediaUrl,
            customOutputTitle: sniffed.title || undefined,
            customOutputId: extractOutputIdFromUrl(url),
            impersonateTarget: 'chrome',
            resolvedHeaders: {
              referer: sniffed.referer || url,
              userAgent: sniffed.userAgent || '',
              cookieHeader: sniffed.cookieHeader || ''
            }
          }
        });
      } catch (sniffErr) {
        // Surface the most informative error if browser sniff also fails
        throw new Error(`${msg2 || msg} (Browser fallback: ${sniffErr.message})`);
      }
    }
  }
}

// ── Lulustream Native Video Extractor & Downloader ───────────────────────────
const LULUSTREAM_DOMAINS_RE = /^https?:\/\/(?:www\.)?(?:lplaygo\.com|lulustream\.com|luluvdo\.com|ponstream\.com|vidlulu\.com|luluvid\.(?:com|net)|bembed\.net|playlulu\.com)\/(?:[a-z]\/)?([a-zA-Z0-9]+)/i;

function isLulustreamUrl(url) {
  return typeof url === 'string' && LULUSTREAM_DOMAINS_RE.test(url.trim());
}

function unpackDeanEdwards(scriptText) {
  const m = scriptText.match(/return\s+p\s*}\s*\(\s*['"]([\s\S]*?)['"]\s*,\s*(\d+)\s*,\s*(\d+)\s*,\s*['"]([\s\S]*?)['"]\.split\(['"]\|['"]\)/);
  if (!m) return null;
  const p = m[1], a = parseInt(m[2]), c = parseInt(m[3]), k = m[4].split('|');
  function e(c) {
    return (c < a ? '' : e(parseInt(c / a))) + ((c = c % a) > 35 ? String.fromCharCode(c + 29) : c.toString(36));
  }
  let str = p;
  let count = c;
  while (count--) {
    if (k[count]) {
      str = str.replace(new RegExp('\\b' + e(count) + '\\b', 'g'), k[count]);
    }
  }
  return str;
}

async function extractLulustreamMedia(pageUrl) {
  return new Promise((resolve, reject) => {
    const u = new URL(pageUrl);
    const client = u.protocol === 'https:' ? https : http;
    const req = client.get(pageUrl, {
      headers: {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Referer': pageUrl,
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8'
      }
    }, (res) => {
      if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location) {
        return extractLulustreamMedia(new URL(res.headers.location, pageUrl).href).then(resolve, reject);
      }
      if (res.statusCode !== 200) {
        return reject(new Error(`Failed to load page (HTTP ${res.statusCode})`));
      }
      let html = '';
      res.on('data', chunk => html += chunk);
      res.on('end', () => {
        let title = '';
        const docTitleMatch = html.match(/document\.title\s*=\s*["']([^"']+)["']/i);
        if (docTitleMatch) {
          title = docTitleMatch[1].replace(/\\u002d/g, '-').replace(/\s*-\s*Lulustream\.mp4$/i, '').trim();
        }
        if (!title) {
          const tagTitle = html.match(/<title>([^<]+)<\/title>/i);
          if (tagTitle) {
            title = tagTitle[1].replace(/\s*-\s*Lulustream\.mp4$/i, '').trim();
          }
        }
        const idMatch = pageUrl.match(LULUSTREAM_DOMAINS_RE);
        const mediaId = idMatch ? idMatch[1] : 'video';
        if (!title) {
          title = `Lulustream_${mediaId}`;
        }

        const packedMatch = html.match(/eval\(function\(p,a,c,k,e,d\)[\s\S]+?\.split\('\|'\)\)\)/);
        if (!packedMatch) {
          return reject(new Error('Could not find player packed script on page'));
        }

        const unpacked = unpackDeanEdwards(packedMatch[0]);
        if (!unpacked) {
          return reject(new Error('Failed to unpack player JavaScript'));
        }

        const m3u8Match = unpacked.match(/https?:\/\/[^"'\s]+\.m3u8[^"'\s]*/i);
        if (!m3u8Match) {
          const srcMatch = unpacked.match(/(?:file|sources)\s*:\s*\[?\{?\s*["']?(?:file|src)?["']?\s*:\s*["']([^"']+)["']/i);
          if (srcMatch && srcMatch[1]) {
            return resolve({
              mediaId,
              title,
              mediaUrl: srcMatch[1],
              durationSec: 0,
              pageUrl
            });
          }
          return reject(new Error('Could not find stream URL in unpacked player script'));
        }

        const durMatch = unpacked.match(/duration\s*:\s*["']?([\d.]+)["']?/i);
        const durationSec = durMatch ? parseFloat(durMatch[1]) : 0;

        resolve({
          mediaId,
          title,
          mediaUrl: m3u8Match[0],
          durationSec,
          pageUrl
        });
      });
    });
    req.on('error', reject);
  });
}

async function resolveLulustreamVariant(masterUrl, origin) {
  return new Promise((resolve) => {
    https.get(masterUrl, {
      headers: {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Referer': origin
      }
    }, (res) => {
      let body = '';
      res.on('data', c => body += c);
      res.on('end', () => {
        const lines = body.split('\n');
        const variant = lines.find(l => l && l.trim().startsWith('http'));
        resolve(variant ? variant.trim() : masterUrl);
      });
    }).on('error', () => resolve(masterUrl));
  });
}

async function runLulustreamDownload(job) {
  const { url, abortSignal = null } = job.data;
  const id = job.id;

  const j = jobs.get(id);
  if (j) {
    j.status = 'downloading';
    j.log = 'Connecting to host and extracting stream...';
    broadcast({ type: 'job', ...j });
  }

  const details = await extractLulustreamMedia(url);
  const mediaId = details.mediaId;
  const safeTitle = sanitizeFileName(details.title.replace(/\.mp4$/i, '')) || `Lulustream_${mediaId}`;
  const outFileName = `${safeTitle} [${mediaId}].mp4`;
  const outFilePath = path.join(DOWNLOAD_DIR, outFileName);

  if (j) {
    j.title = details.title;
    j.log = 'Resolving media stream playlist...';
    broadcast({ type: 'job', ...j });
  }

  const origin = new URL(url).origin + '/';
  let streamUrl = details.mediaUrl;
  try {
    streamUrl = await resolveLulustreamVariant(details.mediaUrl, origin);
  } catch (_) {}

  return new Promise((resolve, reject) => {
    const ffmpegArgs = [
      '-headers', `Referer: ${origin}\r\nUser-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36\r\n`,
      '-allowed_segment_extensions', 'ALL',
      '-extension_picky', '0',
      '-i', streamUrl,
      '-c', 'copy',
      '-bsf:a', 'aac_adtstoasc',
      '-progress', 'pipe:1',
      '-nostats',
      '-y',
      outFilePath
    ];

    const proc = spawn('ffmpeg', ffmpegArgs);
    activeProcesses.set(id, proc);

    let progress = 0;
    let stdoutBuf = '';

    proc.stdout.on('data', (d) => {
      stdoutBuf += d.toString();
      const lines = stdoutBuf.split('\n');
      stdoutBuf = lines.pop();

      for (const line of lines) {
        const trimmed = line.trim();
        if (trimmed.startsWith('out_time_us=')) {
          const us = parseInt(trimmed.split('=')[1], 10);
          if (!isNaN(us)) {
            const curSec = us / 1000000;
            if (details.durationSec > 0) {
              progress = Math.min(Math.round((curSec / details.durationSec) * 100), 99);
            } else {
              progress = Math.min(Math.round(curSec / 10), 95);
            }
            const item = jobs.get(id);
            const logMsg = details.durationSec > 0
              ? `Downloading HLS stream: ${curSec.toFixed(0)}s / ${details.durationSec.toFixed(0)}s (${progress}%)`
              : `Downloading HLS stream: ${curSec.toFixed(0)}s downloaded...`;
            if (item) {
              item.progress = progress;
              item.log = logMsg;
            }
            broadcast({
              type: 'progress',
              id,
              status: 'downloading',
              stage: 'downloading',
              progress,
              title: details.title,
              log: logMsg
            });
          }
        } else if (trimmed === 'progress=end') {
          progress = 100;
        }
      }
    });

    let stderrBuf = '';
    proc.stderr.on('data', (d) => {
      const s = d.toString();
      stderrBuf += s;
      if (stderrBuf.length > 8000) stderrBuf = stderrBuf.slice(-4000);

      if (!details.durationSec || details.durationSec <= 0) {
        const durMatch = stderrBuf.match(/Duration:\s*(\d{2}):(\d{2}):(\d{2}(?:\.\d+)?)/i);
        if (durMatch) {
          details.durationSec = parseInt(durMatch[1], 10) * 3600 + parseInt(durMatch[2], 10) * 60 + parseFloat(durMatch[3]);
        }
      }
    });

    if (abortSignal) {
      abortSignal.addEventListener('abort', () => {
        try {
          if (proc.pid) spawn('taskkill', ['/pid', proc.pid.toString(), '/f', '/t'], { windowsHide: true });
          proc.kill('SIGKILL');
        } catch (_) {}
        reject(new Error('Cancelled by user'));
      }, { once: true });
    }

    proc.on('close', (code) => {
      activeProcesses.delete(id);
      if (code === 0 || (fs.existsSync(outFilePath) && fs.statSync(outFilePath).size > 102400)) {
        resolve({ title: details.title, progress: 100 });
      } else {
        const cleanErr = stderrBuf.trim().split('\n').pop() || `ffmpeg exited with code ${code}`;
        reject(new Error(`Download failed: ${cleanErr}`));
      }
    });

    proc.on('error', (err) => {
      activeProcesses.delete(id);
      reject(err);
    });
  });
}

// ── Vidara Native Video Extractor & Downloader ──────────────────────────────
const VIDARA_DOMAINS_RE = /^https?:\/\/(?:www\.)?(?:vidara\.to|fhjabs\.com)\/(?:v|e|embed)\/([a-zA-Z0-9]+)/i;

function isVidaraUrl(url) {
  return typeof url === 'string' && VIDARA_DOMAINS_RE.test(url.trim());
}

function fetchTextWithRedirects(urlStr, headers = {}) {
  return new Promise((resolve, reject) => {
    const u = new URL(urlStr);
    const client = u.protocol === 'https:' ? https : http;
    client.get(u, { headers }, (res) => {
      if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location) {
        return fetchTextWithRedirects(new URL(res.headers.location, urlStr).href, headers).then(resolve, reject);
      }
      let b = '';
      res.on('data', c => b += c);
      res.on('end', () => resolve({ body: b, status: res.statusCode, headers: res.headers }));
    }).on('error', reject);
  });
}

function postJsonData(urlStr, data, headers = {}) {
  return new Promise((resolve, reject) => {
    const u = new URL(urlStr);
    const body = JSON.stringify(data);
    const client = u.protocol === 'https:' ? https : http;
    const req = client.request(u, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(body),
        ...headers
      }
    }, (res) => {
      let b = '';
      res.on('data', c => b += c);
      res.on('end', () => {
        try {
          resolve(JSON.parse(b));
        } catch (e) {
          reject(new Error(`Invalid JSON from ${urlStr}: ${b.slice(0, 200)}`));
        }
      });
    });
    req.on('error', reject);
    req.write(body);
    req.end();
  });
}

async function extractVidaraMedia(pageUrl) {
  const ua = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36';
  const pageRes = await fetchTextWithRedirects(pageUrl, {
    'User-Agent': ua,
    'Referer': pageUrl,
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8'
  });

  if (pageRes.status !== 200) {
    throw new Error(`Failed to load page (HTTP ${pageRes.status})`);
  }

  let title = '';
  const titleM = pageRes.body.match(/<h1[^>]*>([^<]+)<\/h1>/i) || pageRes.body.match(/<title>([^<]+)<\/title>/i);
  if (titleM) {
    title = titleM[1].replace(/^Watch\s+/i, '').replace(/\s*-\s*Vidara$/i, '').trim();
  }

  const iframeM = pageRes.body.match(/<iframe[^>]+src=["']([^"']+)["']/i);
  const embedUrl = iframeM ? (iframeM[1].startsWith('//') ? 'https:' + iframeM[1] : iframeM[1]) : pageUrl;

  const filecodeM = embedUrl.match(/\/(?:v|e|embed)\/([a-zA-Z0-9]+)/i) || pageUrl.match(/\/(?:v|e|embed)\/([a-zA-Z0-9]+)/i);
  const mediaId = filecodeM ? filecodeM[1] : 'video';
  if (!title) title = `Vidara_${mediaId}`;

  const embedOrigin = new URL(embedUrl).origin;
  const streamData = await postJsonData(`${embedOrigin}/api/stream`, {
    filecode: mediaId,
    device: 'web',
    codecs: []
  }, {
    'Referer': embedUrl,
    'Origin': embedOrigin,
    'User-Agent': ua
  });

  if (!streamData || !streamData.streaming_url) {
    throw new Error('Failed to resolve video stream from Vidara API');
  }

  if (streamData.title && !title) {
    title = streamData.title;
  }

  let durationSec = 0;
  let masterStreamUrl = streamData.streaming_url;
  try {
    const plRes = await fetchTextWithRedirects(masterStreamUrl, { 'User-Agent': ua, 'Referer': embedUrl });
    const variantLine = plRes.body.split('\n').find(l => l && l.trim().includes('.m3u8'));
    let subUrl = masterStreamUrl;
    if (variantLine) {
      subUrl = new URL(variantLine.trim(), masterStreamUrl).href;
    }
    const subRes = await fetchTextWithRedirects(subUrl, { 'User-Agent': ua, 'Referer': embedUrl });
    const durMatches = subRes.body.matchAll(/#EXTINF:([\d.]+)/g);
    for (const dm of durMatches) {
      durationSec += parseFloat(dm[1]);
    }
  } catch (_) {}

  return {
    mediaId,
    title,
    streamUrl: masterStreamUrl,
    embedOrigin: embedOrigin + '/',
    durationSec,
    pageUrl
  };
}

async function runVidaraDownload(job) {
  const { url, abortSignal = null } = job.data;
  const id = job.id;

  const j = jobs.get(id);
  if (j) {
    j.status = 'downloading';
    j.log = 'Connecting to Vidara host and resolving stream...';
    broadcast({ type: 'job', ...j });
  }

  const details = await extractVidaraMedia(url);
  const mediaId = details.mediaId;
  const safeTitle = sanitizeFileName(details.title.replace(/\.mp4$/i, '')) || `Vidara_${mediaId}`;
  const outFileName = `${safeTitle} [${mediaId}].mp4`;
  const outFilePath = path.join(DOWNLOAD_DIR, outFileName);

  if (j) {
    j.title = details.title;
    j.log = 'Starting stream download...';
    broadcast({ type: 'job', ...j });
  }

  return new Promise((resolve, reject) => {
    const ffmpegArgs = [
      '-headers', `Referer: ${details.embedOrigin}\r\nUser-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36\r\n`,
      '-allowed_segment_extensions', 'ALL',
      '-extension_picky', '0',
      '-i', details.streamUrl,
      '-c', 'copy',
      '-bsf:a', 'aac_adtstoasc',
      '-progress', 'pipe:1',
      '-nostats',
      '-y',
      outFilePath
    ];

    const proc = spawn('ffmpeg', ffmpegArgs);
    activeProcesses.set(id, proc);

    let progress = 0;
    let stdoutBuf = '';

    proc.stdout.on('data', (d) => {
      stdoutBuf += d.toString();
      const lines = stdoutBuf.split('\n');
      stdoutBuf = lines.pop();

      for (const line of lines) {
        const trimmed = line.trim();
        if (trimmed.startsWith('out_time_us=')) {
          const us = parseInt(trimmed.split('=')[1], 10);
          if (!isNaN(us)) {
            const curSec = us / 1000000;
            if (details.durationSec > 0) {
              progress = Math.min(Math.round((curSec / details.durationSec) * 100), 99);
            } else {
              progress = Math.min(Math.round(curSec / 10), 95);
            }
            const item = jobs.get(id);
            const logMsg = details.durationSec > 0
              ? `Downloading HLS stream: ${curSec.toFixed(0)}s / ${details.durationSec.toFixed(0)}s (${progress}%)`
              : `Downloading HLS stream: ${curSec.toFixed(0)}s downloaded...`;
            if (item) {
              item.progress = progress;
              item.log = logMsg;
            }
            broadcast({
              type: 'progress',
              id,
              status: 'downloading',
              stage: 'downloading',
              progress,
              title: details.title,
              log: logMsg
            });
          }
        } else if (trimmed === 'progress=end') {
          progress = 100;
        }
      }
    });

    let stderrBuf = '';
    proc.stderr.on('data', (d) => {
      const s = d.toString();
      stderrBuf += s;
      if (stderrBuf.length > 8000) stderrBuf = stderrBuf.slice(-4000);

      if (!details.durationSec || details.durationSec <= 0) {
        const durMatch = stderrBuf.match(/Duration:\s*(\d{2}):(\d{2}):(\d{2}(?:\.\d+)?)/i);
        if (durMatch) {
          details.durationSec = parseInt(durMatch[1], 10) * 3600 + parseInt(durMatch[2], 10) * 60 + parseFloat(durMatch[3]);
        }
      }
    });

    if (abortSignal) {
      abortSignal.addEventListener('abort', () => {
        try {
          if (proc.pid) spawn('taskkill', ['/pid', proc.pid.toString(), '/f', '/t'], { windowsHide: true });
          proc.kill('SIGKILL');
        } catch (_) {}
        reject(new Error('Cancelled by user'));
      }, { once: true });
    }

    proc.on('close', (code) => {
      activeProcesses.delete(id);
      if (code === 0 || (fs.existsSync(outFilePath) && fs.statSync(outFilePath).size > 102400)) {
        resolve({ title: details.title, progress: 100 });
      } else {
        const cleanErr = stderrBuf.trim().split('\n').pop() || `ffmpeg exited with code ${code}`;
        reject(new Error(`Download failed: ${cleanErr}`));
      }
    });

    proc.on('error', (err) => {
      activeProcesses.delete(id);
      reject(err);
    });
  });
}

// ── BullMQ Worker Setup ──────────────────────────────────────────────────────
const downloadWorker = new Worker('downloadQueue', async (job) => {
  const j = jobs.get(job.id);
  if (j) {
    j.status = 'downloading';
    j.log = 'Worker picked up task...';
    broadcast({ type: 'job', ...j });
  }

  if (job.data.type === 'instagram_profile') {
    // 📸 Instagram Profile Downloader Job
    const { username, cookieSource, mediaScope, outputFormat } = job.data;
    const res = await downloadInstagramProfile({
      jobId: job.id,
      username,
      mediaScope: mediaScope || 'all',
      outputFormat: outputFormat || 'mp4_h264',
      cookieSource,
      downloadDir: DOWNLOAD_DIR,
      cookiesFile: COOKIES,
      galleryDlExe: GALLERYDL_EXE,
      activeProcesses,
      onProgress: ({ downloadedCount, currentFile, log }) => {
        const title = currentFile ? `[#${downloadedCount}] ${currentFile}` : `Downloaded ${downloadedCount} item(s)`;
        const item = jobs.get(job.id);
        const progress = Math.min(downloadedCount * 3, 95); // dynamic indicator
        if (item) {
          item.progress = progress;
          item.title = title;
          item.log = log || `Downloaded ${downloadedCount} item(s)`;
          item.status = 'downloading';
        }
        broadcast({
          type: 'progress',
          id: job.id,
          status: 'downloading',
          progress,
          title,
          log: log || `Downloaded ${downloadedCount} item(s)`
        });
      }
    });
    return res;
  } else if (job.data.type === 'lulustream' || isLulustreamUrl(job.data.url)) {
    // ⚡ Lulustream Native Video Downloader Job
    return await runLulustreamDownload(job);
  } else if (job.data.type === 'vidara' || isVidaraUrl(job.data.url)) {
    // 🎬 Vidara Native Video Downloader Job
    return await runVidaraDownload(job);
  } else {
    // ⬇️ Standard URL Downloader Job
    return await runSmartStandardDownload(job);
  }
}, {
  connection: redisOptions,
  concurrency: 3
});

downloadWorker.on('completed', (job, result) => {
  const j = jobs.get(job.id);
  if (j) {
    j.status = 'done';
    j.progress = 100;
    if (result && result.title) j.title = result.title;
    if (result && result.downloadedCount !== undefined) {
      j.title = `Completed: @${job.data.username} (${result.downloadedCount} photo(s) & video(s) saved)`;
      j.log = `All media downloaded to Downloads/yt-dlp/Instagram/${job.data.username}/`;
    } else {
      j.log = 'Download complete. File saved to Downloads/yt-dlp/';
    }
    broadcast({ type: 'job', ...j });
    scheduleSaveQueueState();
  }
});

downloadWorker.on('failed', (job, err) => {
  const j = jobs.get(job.id);
  if (j) {
    j.status = 'error';
    j.error = err.message || 'Download failed';
    j.log = 'Failed: ' + (err.message || 'Error occurred');
    broadcast({ type: 'job', ...j });
    scheduleSaveQueueState();
  }
});

downloadWorker.on('error', () => {
  // Handled silently when Redis is unavailable
});

// ── Full Webpage Scraper Sequential Worker (Concurrency: 1) ──────────────────
const activeScrapeAborts = new Map();
let directScrapeChain = Promise.resolve();
let scrapeGeneration = 0;

async function runScrapeJob(job) {
  const id = job.id;
  const { pageUrl, mode = 'auto', title: presetTitle, useCookies = true, skipExisting = true } = job.data;

  const j = jobs.get(id);
  if (j && j.status === 'cancelled') {
    throw new Error('Cancelled by user');
  }

  const outputId = extractOutputIdFromUrl(pageUrl);
  if (skipExisting) {
    const existingFile = findExistingDownload(pageUrl, presetTitle || '');
    if (existingFile) {
      return {
        title: presetTitle || pageUrl,
        progress: 100,
        streamUrl: (j && j.streamUrl) || '',
        skipped: true,
        existingFile
      };
    }
  }

  const controller = new AbortController();
  activeScrapeAborts.set(id, controller);

  const MAX_REFRESH_ATTEMPTS = 5;
  let forceNoContinue = false;
  let currentMediaUrl = '';
  const excludeUrls = [];

  try {
    let lastError = null;
    for (let attempt = 1; attempt <= MAX_REFRESH_ATTEMPTS; attempt++) {
      if (controller.signal.aborted || (j && j.status === 'cancelled')) {
        throw new Error('Cancelled by user');
      }

      if (currentMediaUrl && !excludeUrls.includes(currentMediaUrl)) {
        excludeUrls.push(currentMediaUrl);
      }

      if (j) {
        j.status = 'downloading';
        j.stage = 'sniffing';
        if (attempt === 1) {
          j.log = 'Opening muted tab & auto-clicking Play to capture stream...';
        } else if (!j.log || !j.log.startsWith('🔄')) {
          j.log = `🔄 Reopening browser to capture fresh link (attempt ${attempt}/${MAX_REFRESH_ATTEMPTS})...`;
        }
        broadcast({ type: 'job', ...j });
      }

      let sniffed;
      try {
        sniffed = await sniffMediaStream({
          url: pageUrl,
          mode,
          cookiesFilePath: COOKIES,
          abortSignal: controller.signal,
          excludeUrls: attempt > 1 ? excludeUrls : []
        });
      } catch (sniffErr) {
        lastError = sniffErr;
        if (attempt < MAX_REFRESH_ATTEMPTS && !controller.signal.aborted && (!j || j.status !== 'cancelled')) {
          if (j) {
            j.log = `🔄 Capture timed out (${sniffErr.message}) — retrying in browser (${attempt + 1}/${MAX_REFRESH_ATTEMPTS})...`;
            broadcast({ type: 'job', ...j });
          }
          await new Promise(r => setTimeout(r, 1200));
          continue;
        }
        throw sniffErr;
      }

      if (j && j.status === 'cancelled') {
        throw new Error('Cancelled by user');
      }

      currentMediaUrl = sniffed.mediaUrl;
      const resolvedTitle = sniffed.title || presetTitle || pageUrl;
      if (j) {
        j.title = resolvedTitle;
        j.streamUrl = sniffed.mediaUrl;
        j.stage = 'downloading';
        j.log = attempt === 1
          ? `Stream link captured via ${sniffed.via || 'browser'}! Starting yt-dlp download...`
          : `🔄 Fresh stream link captured (attempt ${attempt}/${MAX_REFRESH_ATTEMPTS})! ${forceNoContinue ? 'Restarting clean download...' : 'Resuming download...'}`;
        broadcast({ type: 'job', ...j });
        scheduleSaveQueueState();
      }

      if (attempt > 1 && outputId) {
        try {
          const files = fs.readdirSync(DOWNLOAD_DIR);
          const marker = `[${sanitizeFileName(outputId)}]`;
          const partFile = files.find(f => f.includes(marker) && /\.part$/i.test(f) && !f.includes('part-Frag'));
          const ytdlFile = files.find(f => f.includes(marker) && /\.ytdl$/i.test(f));

          if (partFile && !ytdlFile) {
            // .part exists but .ytdl is missing:
            // If previous progress reached 98%+, all fragments were already downloaded! Finalize directly!
            if (j && j.progress >= 98) {
              const src = path.join(DOWNLOAD_DIR, partFile);
              const dst = src.replace(/\.part$/i, '');
              try { fs.renameSync(src, dst); } catch (_) {}
              if (fs.existsSync(dst) && fs.statSync(dst).size > 102400) {
                recordScrapedDownload({ pageUrl, outputId, title: resolvedTitle, fileName: path.basename(dst) });
                return { title: resolvedTitle, progress: 100, streamUrl: sniffed.mediaUrl };
              }
            } else {
              // Without .ytdl, yt-dlp would restart from fragment 0 and duplicate chunks into .part.
              // Wipe the incomplete file and start clean from 0%.
              cleanupPartialFilesForId(outputId);
              forceNoContinue = true;
            }
          }
        } catch (_) {}
      }

      try {
        const result = await runYtdlpDownload({
          id,
          data: {
            url: sniffed.mediaUrl,
            title: resolvedTitle,
            customOutputTitle: resolvedTitle,
            customOutputId: outputId,
            useCookies,
            detectExpiry: true,
            noContinue: forceNoContinue,
            abortSignal: controller.signal,
            resolvedHeaders: {
              referer: sniffed.referer,
              userAgent: sniffed.userAgent,
              cookieHeader: sniffed.cookieHeader
            }
          }
        });

        const matchedFile = findExistingDownload(pageUrl, resolvedTitle) || '';
        recordScrapedDownload({
          pageUrl,
          outputId,
          title: resolvedTitle,
          fileName: matchedFile
        });

        return {
          ...result,
          title: resolvedTitle,
          streamUrl: sniffed.mediaUrl
        };
      } catch (dlErr) {
        lastError = dlErr;
        if (dlErr && dlErr.code === 'FRAG_CORRUPT' && attempt < MAX_REFRESH_ATTEMPTS && !controller.signal.aborted) {
          if (attempt >= 2) {
            const removed = cleanupPartialFilesForId(outputId);
            forceNoContinue = true;
            if (j) {
              j.progress = 0;
              j.log = `🔄 Fragment mismatch detected (cleaned ${removed} temp file(s)) — grabbing fresh link & restarting clean (${attempt + 1}/${MAX_REFRESH_ATTEMPTS})...`;
              broadcast({ type: 'job', ...j });
            }
          } else {
            cleanupBrokenFragFiles(outputId);
            if (j) {
              j.log = `🔄 Incomplete fragment file cleared — retrying download (${attempt + 1}/${MAX_REFRESH_ATTEMPTS})...`;
              broadcast({ type: 'job', ...j });
            }
          }
          console.log(`  🔄 [${id}] Fragment error (${dlErr.message}) — retrying (${attempt + 1}/${MAX_REFRESH_ATTEMPTS})`);
          await new Promise(r => setTimeout(r, 1000));
          continue;
        }
        if (dlErr && dlErr.code === 'STREAM_EXPIRED' && attempt < MAX_REFRESH_ATTEMPTS && !controller.signal.aborted) {
          if (attempt >= 4) {
            const removed = cleanupPartialFilesForId(outputId);
            forceNoContinue = true;
            if (j) {
              j.progress = 0;
              j.log = `🔄 Repeated stream expiry — resetting download files (${removed} removed) and restarting from scratch (${attempt + 1}/${MAX_REFRESH_ATTEMPTS})...`;
              broadcast({ type: 'job', ...j });
            }
          } else {
            cleanupBrokenFragFiles(outputId);
            if (j) {
              j.log = `🔄 Stream token expired — refreshing link in browser to resume remaining chunks (${attempt + 1}/${MAX_REFRESH_ATTEMPTS})...`;
              broadcast({ type: 'job', ...j });
            }
          }
          console.log(`  🔄 [${id}] ${dlErr.message} — refreshing stream URL (attempt ${attempt + 1}/${MAX_REFRESH_ATTEMPTS})...`);
          await new Promise(r => setTimeout(r, 1000));
          continue;
        }
        throw dlErr;
      }
    }
    throw lastError || new Error('Download failed after retry attempts.');
  } finally {
    activeScrapeAborts.delete(id);
  }
}

function isWebpBuffer(buf) {
  return Buffer.isBuffer(buf) && buf.length >= 12 &&
    buf.toString('ascii', 0, 4) === 'RIFF' &&
    buf.toString('ascii', 8, 12) === 'WEBP';
}

function convertImageToJpeg(srcPath, dstPath) {
  return new Promise((resolve, reject) => {
    const proc = spawn('ffmpeg', ['-y', '-i', srcPath, '-q:v', '2', dstPath], { windowsHide: true });
    let err = '';
    proc.stderr.on('data', d => err += d.toString());
    proc.on('close', (code) => {
      if (code === 0 && fs.existsSync(dstPath) && fs.statSync(dstPath).size > 0) {
        resolve();
      } else {
        reject(new Error(err.trim().split('\n').pop() || `ffmpeg image convert failed (${code})`));
      }
    });
    proc.on('error', reject);
  });
}

async function runPageMediaJob(job) {
  const {
    pageUrl,
    downloadImages = true,
    downloadVideos = true,
    convertWebpToJpeg = true
  } = job.data;
  const id = job.id;
  const j = jobs.get(id);

  const controller = new AbortController();
  activeScrapeAborts.set(id, controller);

  const updateJob = (patch) => {
    if (!j) return;
    Object.assign(j, patch);
    broadcast({ type: 'progress', id, ...j });
  };

  try {
    updateJob({
      status: 'downloading',
      stage: 'scraping',
      progress: 5,
      log: 'Opening page in browser & auto-scrolling...'
    });

    return await scrapePageAllMedia({
      url: pageUrl,
      cookiesFilePath: COOKIES,
      abortSignal: controller.signal,
      onStatus: (msg) => {
        updateJob({ status: 'downloading', stage: 'scraping', log: msg });
      },
      processMedia: async ({ pageTitle, images, videos, cookieHeader, userAgent, fetchInTab }) => {
        const cleanTitle = sanitizeFileName(pageTitle) || `Page_${extractOutputIdFromUrl(pageUrl) || Date.now()}`;
        const targetFolder = path.join(DOWNLOAD_DIR, cleanTitle);
        if (!fs.existsSync(targetFolder)) {
          fs.mkdirSync(targetFolder, { recursive: true });
        }

        const imgsToDownload = downloadImages ? images : [];
        const vidsToDownload = downloadVideos ? videos : [];
        const totalItems = imgsToDownload.length + vidsToDownload.length;

        if (totalItems === 0) {
          throw new Error('No downloadable images or videos were found on this page after scrolling.');
        }

        updateJob({
          title: cleanTitle,
          progress: 10,
          log: `Found ${imgsToDownload.length} image(s) and ${vidsToDownload.length} video(s). Saving to ${cleanTitle}/...`
        });

        let savedCount = 0;
        let failedCount = 0;
        let convertedCount = 0;

        // Download images with 4x concurrency
        const padLen = Math.max(3, String(imgsToDownload.length).length);
        let nextIdx = 0;

        const downloadOneImage = async (imgUrl, index) => {
          if (controller.signal.aborted) throw new Error('Cancelled by user');
          const numPrefix = String(index + 1).padStart(padLen, '0');
          let buf = null;
          let contentType = '';

          try {
            const headers = {
              'User-Agent': userAgent,
              'Referer': pageUrl
            };
            if (cookieHeader) headers['Cookie'] = cookieHeader;
            const res = await fetch(imgUrl, { headers, signal: controller.signal });
            if (res.ok) {
              contentType = (res.headers.get('content-type') || '').toLowerCase();
              buf = Buffer.from(await res.arrayBuffer());
            }
          } catch (_) {}

          if (!buf || buf.length < 100) {
            // Fallback to fetching bytes inside the authenticated CDP browser tab
            const tabRes = await fetchInTab(imgUrl);
            contentType = (tabRes.ct || '').toLowerCase();
            buf = Buffer.from(tabRes.b64, 'base64');
          }

          if (!buf || buf.length === 0) {
            throw new Error('Empty image payload');
          }

          const urlLower = imgUrl.split('?')[0].toLowerCase();
          const isWebp = isWebpBuffer(buf) || contentType.includes('webp') || urlLower.endsWith('.webp');

          if (isWebp && convertWebpToJpeg) {
            const tmpWebp = path.join(targetFolder, `${numPrefix}.tmp.webp`);
            const outJpg = path.join(targetFolder, `${numPrefix}.jpg`);
            fs.writeFileSync(tmpWebp, buf);
            try {
              await convertImageToJpeg(tmpWebp, outJpg);
              convertedCount++;
            } finally {
              try { if (fs.existsSync(tmpWebp)) fs.unlinkSync(tmpWebp); } catch (_) {}
            }
          } else {
            let ext = '.jpg';
            if (isWebp) ext = '.webp';
            else if (contentType.includes('png') || urlLower.endsWith('.png')) ext = '.png';
            else if (contentType.includes('gif') || urlLower.endsWith('.gif')) ext = '.gif';
            else if (contentType.includes('avif') || urlLower.endsWith('.avif')) ext = '.avif';
            fs.writeFileSync(path.join(targetFolder, `${numPrefix}${ext}`), buf);
          }
        };

        const workers = Array.from({ length: Math.min(4, imgsToDownload.length) }, async () => {
          while (nextIdx < imgsToDownload.length) {
            if (controller.signal.aborted) break;
            const cur = nextIdx++;
            try {
              await downloadOneImage(imgsToDownload[cur], cur);
              savedCount++;
            } catch (_) {
              failedCount++;
            }
            const pct = 10 + Math.round(((savedCount + failedCount) / totalItems) * 85);
            updateJob({
              progress: Math.min(pct, 95),
              log: `Images: ${savedCount}/${imgsToDownload.length} saved${convertedCount ? ` (${convertedCount} WebP → JPG)` : ''}${failedCount ? ` • ${failedCount} failed` : ''}`
            });
          }
        });
        await Promise.all(workers);

        // Download any discovered videos into the same subfolder
        for (let v = 0; v < vidsToDownload.length; v++) {
          if (controller.signal.aborted) throw new Error('Cancelled by user');
          const vUrl = vidsToDownload[v];
          updateJob({
            log: `Downloading video ${v + 1}/${vidsToDownload.length}...`
          });
          try {
            await new Promise((resVid, rejVid) => {
              const outTpl = path.join(targetFolder, `video_${String(v + 1).padStart(2, '0')}.%(ext)s`);
              const vArgs = [
                '--no-playlist',
                '--impersonate', 'chrome',
                '--referer', pageUrl,
                '-o', outTpl,
                vUrl
              ];
              if (cookieHeader) vArgs.push('--add-header', `Cookie:${cookieHeader}`);
              const vProc = spawn(YTDLP_EXE, vArgs, { windowsHide: true });
              activeProcesses.set(id, vProc);
              vProc.on('close', (code) => {
                activeProcesses.delete(id);
                if (code === 0) resVid();
                else rejVid(new Error(`Video exit ${code}`));
              });
              vProc.on('error', (err) => {
                activeProcesses.delete(id);
                rejVid(err);
              });
            });
            savedCount++;
          } catch (_) {
            failedCount++;
          }
        }

        if (savedCount === 0) {
          throw new Error('Failed to download any media items from this page.');
        }

        return {
          title: cleanTitle,
          progress: 100,
          savedCount,
          convertedCount,
          folderName: cleanTitle
        };
      }
    });
  } finally {
    activeScrapeAborts.delete(id);
  }
}

function applyScrapeCompletedResult(j, result) {
  if (!j) return;
  j.status = 'done';
  j.stage = 'done';
  j.progress = 100;
  if (result && result.title) j.title = result.title;
  if (result && result.streamUrl) j.streamUrl = result.streamUrl;
  if (result && result.skipped) {
    j.badge = 'Skipped (Already Downloaded)';
    j.log = `⏭ Skipped — already exists on disk: ${result.existingFile || 'Downloaded'}`;
  } else if (result && result.folderName) {
    j.log = `Saved ${result.savedCount} file(s)${result.convertedCount ? ` (${result.convertedCount} WebP → JPG)` : ''} to Downloads/yt-dlp/${result.folderName}/`;
  } else {
    j.log = 'Download complete. File saved to Downloads/yt-dlp/';
  }
  broadcast({ type: 'job', ...j });
  scheduleSaveQueueState();
}

const scrapeWorker = new Worker('scrapeQueue', async (job) => {
  if (job.data && job.data.type === 'page_media') {
    return await runPageMediaJob(job);
  }
  return await runScrapeJob(job);
}, {
  connection: redisOptions,
  concurrency: 1
});

scrapeWorker.on('completed', (job, result) => {
  applyScrapeCompletedResult(jobs.get(job.id), result);
});

scrapeWorker.on('failed', (job, err) => {
  const j = jobs.get(job.id);
  if (j && j.status !== 'cancelled') {
    j.status = 'error';
    j.stage = 'error';
    j.error = err.message || 'Scrape download failed';
    j.log = 'Failed: ' + (err.message || 'Error occurred');
    broadcast({ type: 'job', ...j });
    scheduleSaveQueueState();
  }
});

scrapeWorker.on('error', () => {
  // Handled silently when Redis is unavailable
});

function serializeJob(id, j) {
  return {
    id,
    type: j.type,
    url: j.url,
    status: j.status,
    stage: j.stage || j.status,
    progress: j.progress,
    title: j.title,
    error: j.error,
    log: j.log || '',
    badge: j.badge,
    streamUrl: j.streamUrl || '',
    queueIndex: j.queueIndex || null,
    queueTotal: j.queueTotal || null
  };
}

// ── SSE Endpoint ─────────────────────────────────────────────────────────────
app.get('/events', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  // Send current snapshot
  const snapshot = [...jobs.entries()].map(([id, j]) => serializeJob(id, j));
  res.write(`data: ${JSON.stringify({ type: 'snapshot', jobs: snapshot })}\n\n`);

  sseClients.add(res);
  req.on('close', () => sseClients.delete(res));
});

// ── Helper to detect Instagram profile URLs vs single posts ──────────────────
function isInstagramProfileUrl(input) {
  if (!input || typeof input !== 'string') return null;
  const username = extractInstagramUsername(input);
  if (!username) return null;
  // If it contains /p/, /reel/, /tv/, or /stories/, it's an individual media item, not a profile
  if (/(?:\/p\/|\/reel\/|\/reels\/[A-Za-z0-9_-]+|\/tv\/|\/stories\/)/i.test(input)) {
    return null;
  }
  return username;
}

// ── Start standard downloads (YouTube, Reels, direct URLs) ────────────────────
app.post('/download', async (req, res) => {
  const { urls } = req.body;
  if (!Array.isArray(urls) || urls.length === 0) {
    return res.status(400).json({ error: 'No URLs provided' });
  }

  const started = [];
  const createdJobs = [];

  for (const rawUrl of urls) {
    const url = rawUrl.trim();
    if (!url) continue;

    // Auto-detect Instagram profile URLs pasted in standard downloader
    const igProfileUser = isInstagramProfileUrl(url);

    if (igProfileUser) {
      const id = `ig_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
      const jobData = {
        id,
        type: 'instagram_profile',
        username: igProfileUser,
        url: `https://www.instagram.com/${igProfileUser}/`,
        status: 'queued',
        progress: 0,
        title: `Instagram Profile: @${igProfileUser}`,
        log: 'Auto-routed to Instagram Profile Worker...',
        error: '',
        badge: 'Instagram Profile Download'
      };
      jobs.set(id, jobData);
      started.push(id);
      createdJobs.push(jobData);
      broadcast({ type: 'job', ...jobData });

      const runDirectIg = () => {
        jobData.status = 'downloading';
        jobData.log = 'Starting scraper directly...';
        broadcast({ type: 'job', ...jobData });
        downloadInstagramProfile({
          jobId: id,
          username: igProfileUser,
          cookieSource: 'cookies.txt',
          downloadDir: DOWNLOAD_DIR,
          cookiesFile: COOKIES,
          galleryDlExe: GALLERYDL_EXE,
          activeProcesses,
          onProgress: ({ downloadedCount, currentFile, log }) => {
            jobData.progress = Math.min(downloadedCount * 5, 95);
            jobData.title = currentFile ? `[#${downloadedCount}] ${currentFile}` : `Downloaded ${downloadedCount} videos`;
            jobData.log = log || `Downloaded ${downloadedCount} videos`;
            broadcast({
              type: 'progress',
              id,
              status: 'downloading',
              progress: jobData.progress,
              title: jobData.title,
              log: jobData.log
            });
          }
        })
          .then((result) => {
            jobData.status = 'done';
            jobData.progress = 100;
            jobData.title = `Completed: @${igProfileUser} (${result.downloadedCount} videos)`;
            jobData.log = 'Finished downloading all profile videos.';
            broadcast({ type: 'job', ...jobData });
          })
          .catch((e) => {
            jobData.status = 'error';
            jobData.error = e.message;
            jobData.log = 'Failed: ' + e.message;
            broadcast({ type: 'job', ...jobData });
          });
      };

      const redisOk = await isRedisAlive();
      if (redisOk) {
        try {
          await Promise.race([
            downloadQueue.add('instagram_profile', {
              type: 'instagram_profile',
              username: igProfileUser,
              cookieSource: 'cookies.txt',
              profileUrl: url
            }, { jobId: id }),
            new Promise((_, reject) => setTimeout(() => reject(new Error('BullMQ timeout')), 1500))
          ]);
          // Watchdog: If worker doesn't pick up within 3 seconds, start directly
          setTimeout(() => {
            const current = jobs.get(id);
            if (current && current.status === 'queued') {
              console.warn(`⚠️ Watchdog: IG job ${id} stayed queued >3s, starting direct fallback...`);
              runDirectIg();
            }
          }, 3000);
        } catch (err) {
          console.warn('⚠️ BullMQ add error for IG profile, running direct:', err.message);
          runDirectIg();
        }
      } else {
        runDirectIg();
      }
      continue;
    }

    // Auto-detect Lulustream / Lplaygo links pasted in standard downloader
    if (isLulustreamUrl(url)) {
      const id = `job_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
      const jobData = {
        id,
        type: 'lulustream',
        url,
        status: 'downloading',
        progress: 0,
        title: url,
        log: 'Connecting to host and extracting stream...',
        error: '',
        badge: 'Lulustream Video'
      };

      const runDirectLulu = () => {
        jobData.status = 'downloading';
        jobData.log = 'Connecting to host and extracting stream...';
        broadcast({ type: 'job', ...jobData });
        runLulustreamDownload({ id, data: { url } })
          .then((result) => {
            jobData.status = 'done';
            jobData.progress = 100;
            jobData.title = result.title || jobData.title;
            jobData.log = 'Download complete. File saved to Downloads/yt-dlp/';
            broadcast({ type: 'job', ...jobData });
            scheduleSaveQueueState();
          })
          .catch((e) => {
            jobData.status = 'error';
            jobData.error = e.message;
            jobData.log = 'Failed: ' + e.message;
            broadcast({ type: 'job', ...jobData });
            scheduleSaveQueueState();
          });
      };

      const redisOk = await isRedisAlive();
      if (redisOk) {
        jobData.status = 'queued';
        jobData.log = 'Queued in BullMQ worker...';
        jobs.set(id, jobData);
        started.push(id);
        createdJobs.push(jobData);
        broadcast({ type: 'job', ...jobData });

        try {
          await Promise.race([
            downloadQueue.add('lulustream', { type: 'lulustream', url }, { jobId: id }),
            new Promise((_, reject) => setTimeout(() => reject(new Error('BullMQ timeout')), 1500))
          ]);
          // Watchdog: If worker doesn't pick up within 3 seconds, start directly
          setTimeout(() => {
            const current = jobs.get(id);
            if (current && current.status === 'queued') {
              console.warn(`⚠️ Watchdog: Lulustream job ${id} stayed queued >3s, starting direct fallback...`);
              runDirectLulu();
            }
          }, 3000);
        } catch (err) {
          console.warn('⚠️ BullMQ add error for Lulustream, running direct:', err.message);
          runDirectLulu();
        }
      } else {
        jobs.set(id, jobData);
        started.push(id);
        createdJobs.push(jobData);
        broadcast({ type: 'job', ...jobData });
        runDirectLulu();
      }
      continue;
    }

    // Auto-detect Vidara / Fhjabs links pasted in standard downloader
    if (isVidaraUrl(url)) {
      const id = `job_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
      const jobData = {
        id,
        type: 'vidara',
        url,
        status: 'downloading',
        progress: 0,
        title: url,
        log: 'Connecting to Vidara host and resolving stream...',
        error: '',
        badge: 'Vidara Video'
      };

      const runDirectVidara = () => {
        jobData.status = 'downloading';
        jobData.log = 'Connecting to Vidara host and resolving stream...';
        broadcast({ type: 'job', ...jobData });
        runVidaraDownload({ id, data: { url } })
          .then((result) => {
            jobData.status = 'done';
            jobData.progress = 100;
            jobData.title = result.title || jobData.title;
            jobData.log = 'Download complete. File saved to Downloads/yt-dlp/';
            broadcast({ type: 'job', ...jobData });
            scheduleSaveQueueState();
          })
          .catch((e) => {
            jobData.status = 'error';
            jobData.error = e.message;
            jobData.log = 'Failed: ' + e.message;
            broadcast({ type: 'job', ...jobData });
            scheduleSaveQueueState();
          });
      };

      const redisOk = await isRedisAlive();
      if (redisOk) {
        jobData.status = 'queued';
        jobData.log = 'Queued in BullMQ worker...';
        jobs.set(id, jobData);
        started.push(id);
        createdJobs.push(jobData);
        broadcast({ type: 'job', ...jobData });

        try {
          await Promise.race([
            downloadQueue.add('vidara', { type: 'vidara', url }, { jobId: id }),
            new Promise((_, reject) => setTimeout(() => reject(new Error('BullMQ timeout')), 1500))
          ]);
          // Watchdog: If worker doesn't pick up within 3 seconds, start directly
          setTimeout(() => {
            const current = jobs.get(id);
            if (current && current.status === 'queued') {
              console.warn(`⚠️ Watchdog: Vidara job ${id} stayed queued >3s, starting direct fallback...`);
              runDirectVidara();
            }
          }, 3000);
        } catch (err) {
          console.warn('⚠️ BullMQ add error for Vidara, running direct:', err.message);
          runDirectVidara();
        }
      } else {
        jobs.set(id, jobData);
        started.push(id);
        createdJobs.push(jobData);
        broadcast({ type: 'job', ...jobData });
        runDirectVidara();
      }
      continue;
    }

    const id = `job_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
    const jobData = {
      id,
      type: 'standard',
      url,
      status: 'downloading',
      progress: 0,
      title: url,
      log: 'Starting download...',
      error: '',
      badge: 'Video Download'
    };

    const runDirectYtdlp = () => {
      jobData.status = 'downloading';
      jobData.log = 'Starting download directly...';
      broadcast({ type: 'job', ...jobData });
      runSmartStandardDownload({ id, data: { url } })
        .then((result) => {
          jobData.status = 'done';
          jobData.progress = 100;
          jobData.title = result.title || jobData.title;
          jobData.log = 'Download complete. File saved to Downloads/yt-dlp/';
          broadcast({ type: 'job', ...jobData });
        })
        .catch((e) => {
          jobData.status = 'error';
          jobData.error = e.message;
          jobData.log = 'Failed: ' + e.message;
          broadcast({ type: 'job', ...jobData });
        });
    };

    const redisOk = await isRedisAlive();
    if (redisOk) {
      jobData.status = 'queued';
      jobData.log = 'Queued in BullMQ worker...';
      jobs.set(id, jobData);
      started.push(id);
      createdJobs.push(jobData);
      broadcast({ type: 'job', ...jobData });

      try {
        await Promise.race([
          downloadQueue.add('standard', { type: 'standard', url }, { jobId: id }),
          new Promise((_, reject) => setTimeout(() => reject(new Error('BullMQ timeout')), 1500))
        ]);
        // Watchdog: If worker doesn't pick up within 3 seconds, start directly
        setTimeout(() => {
          const current = jobs.get(id);
          if (current && current.status === 'queued') {
            console.warn(`⚠️ Watchdog: Standard job ${id} stayed queued >3s, starting direct fallback...`);
            runDirectYtdlp();
          }
        }, 3000);
      } catch (err) {
        console.warn('⚠️ BullMQ add error, running direct download:', err.message);
        runDirectYtdlp();
      }
    } else {
      jobs.set(id, jobData);
      started.push(id);
      createdJobs.push(jobData);
      broadcast({ type: 'job', ...jobData });
      runDirectYtdlp();
    }
  }

  res.json({ started, jobs: createdJobs });
});

// ── Page Scraper (Image / Video) Auto-Scroll & WebP→JPEG Endpoint ────────────
async function enqueuePageMediaJob({
  pageUrl,
  downloadImages = true,
  downloadVideos = true,
  convertWebpToJpeg = true,
  queueIndex = 1,
  queueTotal = 1,
  redisOk = false
}) {
  const id = `job_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
  const jobData = {
    id,
    type: 'page_media',
    url: pageUrl,
    status: 'queued',
    stage: 'queued',
    progress: 0,
    title: pageUrl,
    log: 'Queued for auto-scroll media scraping...',
    error: '',
    badge: 'Page Scraper (Image / Video)',
    streamUrl: '',
    queueIndex,
    queueTotal,
    downloadImages: Boolean(downloadImages),
    downloadVideos: Boolean(downloadVideos),
    convertWebpToJpeg: Boolean(convertWebpToJpeg)
  };

  jobs.set(id, jobData);
  broadcast({ type: 'job', ...jobData });

  const payload = {
    type: 'page_media',
    pageUrl,
    downloadImages: Boolean(downloadImages),
    downloadVideos: Boolean(downloadVideos),
    convertWebpToJpeg: Boolean(convertWebpToJpeg)
  };

  let queuedInBull = false;
  if (redisOk) {
    try {
      await Promise.race([
        scrapeQueue.add('page_media', payload, { jobId: id }),
        new Promise((_, reject) => setTimeout(() => reject(new Error('BullMQ timeout')), 1500))
      ]);
      queuedInBull = true;
    } catch (_) {}
  }

  if (!queuedInBull) {
    directScrapeChain = directScrapeChain.then(async () => {
      const current = jobs.get(id);
      if (!current || current.status === 'cancelled') return;
      try {
        const result = await runPageMediaJob({ id, data: payload });
        applyScrapeCompletedResult(jobs.get(id), result);
      } catch (err) {
        const cur = jobs.get(id);
        if (cur && cur.status !== 'cancelled') {
          cur.status = 'error';
          cur.stage = 'error';
          cur.error = err.message || 'Page scrape failed';
          cur.log = 'Failed: ' + cur.error;
          broadcast({ type: 'job', ...cur });
          scheduleSaveQueueState();
        }
      }
    });
  }

  return jobData;
}

app.post('/page-scraper/start', async (req, res) => {
  const {
    urls,
    downloadImages = true,
    downloadVideos = true,
    convertWebpToJpeg = true
  } = req.body || {};

  if (!Array.isArray(urls) || urls.length === 0) {
    return res.status(400).json({ error: 'Please paste at least one valid webpage URL.' });
  }

  const validUrls = urls.map(u => String(u).trim()).filter(u => /^https?:\/\//i.test(u));
  if (validUrls.length === 0) {
    return res.status(400).json({ error: 'No valid http:// or https:// URLs provided.' });
  }

  const redisOk = await isRedisAlive();
  const createdJobs = [];

  for (let i = 0; i < validUrls.length; i++) {
    const jobData = await enqueuePageMediaJob({
      pageUrl: validUrls[i],
      downloadImages,
      downloadVideos,
      convertWebpToJpeg,
      queueIndex: i + 1,
      queueTotal: validUrls.length,
      redisOk
    });
    createdJobs.push(jobData);
  }

  scheduleSaveQueueState();
  res.json({ started: createdJobs.map(j => j.id), jobs: createdJobs });
});

// ── Instagram Profile Download Endpoint ──────────────────────────────────────
app.post('/download/instagram-profile', async (req, res) => {
  const { profileUrl, cookieSource, mediaScope, outputFormat } = req.body;
  if (!profileUrl) {
    return res.status(400).json({ error: 'Instagram profile URL or username is required.' });
  }

  const username = extractInstagramUsername(profileUrl);
  if (!username) {
    return res.status(400).json({
      error: 'Invalid Instagram profile URL or handle. Example: https://www.instagram.com/cristiano/ or @natgeo'
    });
  }

  const scope = mediaScope || 'all';
  const format = outputFormat || 'mp4_h264';
  const scopeLabel = scope === 'video' ? 'Videos & Reels' : scope === 'image' ? 'Photos' : 'All Media';

  const id = `ig_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
  const jobData = {
    id,
    type: 'instagram_profile',
    username,
    mediaScope: scope,
    outputFormat: format,
    url: `https://www.instagram.com/${username}/`,
    status: 'queued',
    progress: 0,
    title: `Instagram Profile: @${username} (${scopeLabel})`,
    log: 'Queued in BullMQ worker...',
    error: '',
    badge: 'Instagram Profile Download'
  };
  jobs.set(id, jobData);
  broadcast({ type: 'job', ...jobData });

  const runDirectProfile = () => {
    jobData.status = 'downloading';
    jobData.log = 'Starting scraper directly...';
    broadcast({ type: 'job', ...jobData });
    downloadInstagramProfile({
      jobId: id,
      username,
      mediaScope: scope,
      outputFormat: format,
      cookieSource: cookieSource || 'cookies.txt',
      downloadDir: DOWNLOAD_DIR,
      cookiesFile: COOKIES,
      galleryDlExe: GALLERYDL_EXE,
      activeProcesses,
      onProgress: ({ downloadedCount, currentFile, log }) => {
        jobData.progress = Math.min(downloadedCount * 3, 95);
        jobData.title = currentFile ? `[#${downloadedCount}] ${currentFile}` : `Downloaded ${downloadedCount} item(s)`;
        jobData.log = log || `Downloaded ${downloadedCount} item(s)`;
        broadcast({
          type: 'progress',
          id,
          status: 'downloading',
          progress: jobData.progress,
          title: jobData.title,
          log: jobData.log
        });
      }
    })
      .then((result) => {
        jobData.status = 'done';
        jobData.progress = 100;
        jobData.title = `Completed: @${username} (${result.downloadedCount} item(s) saved)`;
        jobData.log = 'Finished downloading all profile media.';
        broadcast({ type: 'job', ...jobData });
      })
      .catch((e) => {
        jobData.status = 'error';
        jobData.error = e.message;
        jobData.log = 'Failed: ' + e.message;
        broadcast({ type: 'job', ...jobData });
      });
  };

  const redisOk = await isRedisAlive();
  if (redisOk) {
    try {
      await Promise.race([
        downloadQueue.add('instagram_profile', {
          type: 'instagram_profile',
          username,
          cookieSource: cookieSource || 'cookies.txt',
          mediaScope: scope,
          outputFormat: format,
          profileUrl
        }, { jobId: id }),
        new Promise((_, reject) => setTimeout(() => reject(new Error('BullMQ timeout')), 1500))
      ]);
    } catch (err) {
      console.warn('⚠️ BullMQ add error for profile, running direct:', err.message);
      runDirectProfile();
    }
  } else {
    runDirectProfile();
  }

  res.json({ started: [id], username, job: jobData });
});

// ── Get all jobs (Sync endpoint) ─────────────────────────────────────────────
app.get('/jobs', (_req, res) => {
  const list = [...jobs.entries()].map(([id, j]) => serializeJob(id, j));
  res.json({ jobs: list });
});

function stopJobExecution(id) {
  if (activeScrapeAborts.has(id)) {
    try { activeScrapeAborts.get(id).abort(); } catch (_) {}
    activeScrapeAborts.delete(id);
  }
  if (activeProcesses.has(id)) {
    const proc = activeProcesses.get(id);
    try {
      proc.kill('SIGTERM');
      if (proc.pid) {
        spawn('taskkill', ['/pid', proc.pid.toString(), '/f', '/t'], { windowsHide: true });
      }
    } catch (_) {}
    activeProcesses.delete(id);
  }
}

async function removeFromBullQueues(id) {
  if (!isRedisReady()) return;
  try {
    await Promise.race([
      (async () => {
        for (const q of [downloadQueue, scrapeQueue]) {
          const bullJob = await q.getJob(id);
          if (bullJob) await bullJob.remove();
        }
      })(),
      new Promise((_, reject) => setTimeout(() => reject(new Error('timeout')), 1000))
    ]);
  } catch (_) {}
}

// ── Cancel a job ─────────────────────────────────────────────────────────────
app.post('/cancel/:id', async (req, res) => {
  const id = req.params.id;
  const job = jobs.get(id);

  if (job) {
    job.status = 'cancelled';
    job.log = 'Download cancelled by user.';
  }
  stopJobExecution(id);
  await removeFromBullQueues(id);

  if (job) {
    broadcast({ type: 'job', ...job });
    scheduleSaveQueueState();
  }

  res.json({ ok: true });
});

// ── Delete single job from list ──────────────────────────────────────────────
app.delete('/job/:id', async (req, res) => {
  const id = req.params.id;
  const job = jobs.get(id);
  if (job) job.status = 'cancelled';

  stopJobExecution(id);
  await removeFromBullQueues(id);

  jobs.delete(id);
  saveQueueStateNow();
  broadcast({ type: 'job_removed', id });
  res.json({ ok: true });
});

// ── Clear finished downloads (preserves failed jobs so user doesn't lose links) ────
app.post('/clear', async (req, res) => {
  const includeFailed = Boolean(req.body && req.body.includeFailed);
  for (const [id, job] of jobs) {
    if (includeFailed) {
      if (['done', 'error', 'cancelled'].includes(job.status)) {
        jobs.delete(id);
      }
    } else {
      // PRESERVE failed ('error') and active downloads so the user NEVER loses failed links!
      if (job.status === 'done') {
        jobs.delete(id);
      }
    }
  }

  if (isRedisReady()) {
    try {
      await Promise.race([
        Promise.all([
          downloadQueue.clean(0, 100, 'completed'),
          includeFailed ? downloadQueue.clean(0, 100, 'failed') : Promise.resolve(),
          scrapeQueue.clean(0, 100, 'completed'),
          includeFailed ? scrapeQueue.clean(0, 100, 'failed') : Promise.resolve()
        ]),
        new Promise((_, reject) => setTimeout(() => reject(new Error('timeout')), 1000))
      ]);
    } catch (_) {}
  }

  saveQueueStateNow();
  broadcast({ type: 'cleared', includeFailed });
  res.json({ ok: true, includeFailed });
});

// ── Clear ENTIRE queue (stuck, queued, downloading, finished) ─────────────────
app.post('/clear-all', async (_req, res) => {
  // 1. Mark all queued/active jobs cancelled, reset sequential chain, & abort active sniffs / processes
  scrapeGeneration++;
  directScrapeChain = Promise.resolve();
  for (const [id, job] of jobs.entries()) {
    job.status = 'cancelled';
    stopJobExecution(id);
  }
  activeScrapeAborts.clear();
  activeProcesses.clear();

  // 2. Safely purge BullMQ queues if Redis is connected (with 1.5s timeout)
  if (isRedisReady()) {
    try {
      await Promise.race([
        (async () => {
          for (const q of [downloadQueue, scrapeQueue]) {
            try {
              await q.pause();
              await q.drain(true);
              await q.clean(0, 0, 'active');
              await q.clean(0, 0, 'wait');
              await q.clean(0, 0, 'delayed');
              await q.clean(0, 0, 'completed');
              await q.clean(0, 0, 'failed');
              await q.resume();
            } catch (_) {}
          }
        })(),
        new Promise((_, reject) => setTimeout(() => reject(new Error('timeout')), 1500))
      ]);
    } catch (e) {
      console.warn('  ⚠️ BullMQ purge notice:', e.message);
    }
  }

  // 3. Clear in-memory jobs completely & persist empty state
  const totalCleared = jobs.size;
  jobs.clear();
  saveQueueStateNow();

  // 4. Broadcast full wipe to all clients
  broadcast({ type: 'cleared_all' });
  res.json({ ok: true, cleared: totalCleared });
});

// ── Open download folder ──────────────────────────────────────────────────────
app.get('/open-folder', (_req, res) => {
  const { exec } = require('child_process');
  exec(`explorer "${DOWNLOAD_DIR}"`);
  res.json({ ok: true, path: DOWNLOAD_DIR });
});

// ── Info endpoint ─────────────────────────────────────────────────────────────
app.get('/info', (_req, res) => {
  let hasIgSession = false;
  if (fs.existsSync(COOKIES)) {
    try {
      const raw = fs.readFileSync(COOKIES, 'utf8');
      hasIgSession = raw.includes('sessionid') && raw.includes('.instagram.com');
    } catch (_) {}
  }

  res.json({
    downloadDir: DOWNLOAD_DIR,
    ytdlpExists: fs.existsSync(YTDLP_EXE),
    galleryDlExists: fs.existsSync(GALLERYDL_EXE),
    instaloaderExists: isInstaloaderAvailable(),
    cookiesExist: fs.existsSync(COOKIES),
    hasIgSession,
    redisConnected: isRedisReady(),
    bridgeConnected: isBridgeConnected(),
    extensionDir: path.join(__dirname, 'extension')
  });
});

// ── Full Webpage Scraper & Extension Bridge Routes ────────────────────────────
app.get('/scraper/bridge/poll', handleBridgePoll);

app.post('/scraper/bridge/result', (req, res) => {
  const matched = handleBridgeResult(req.body);
  res.json({ ok: true, matched });
});

app.get('/scraper/bridge/status', (req, res) => {
  const targetUrl = typeof req.query.url === 'string' ? req.query.url : '';
  res.json({
    ok: true,
    ...getBridgeState(),
    cookies: getCookiesSummary(COOKIES, targetUrl),
    extensionDir: path.join(__dirname, 'extension')
  });
});

function annotateScrapedItems(items) {
  return (Array.isArray(items) ? items : []).map(it => {
    const existingFile = findExistingDownload(it && it.url, it && it.title);
    return {
      ...it,
      alreadyDownloaded: Boolean(existingFile),
      existingFile: existingFile || ''
    };
  });
}

app.post('/scraper/scan', async (req, res) => {
  const { url, mode = 'auto' } = req.body || {};
  if (!url || typeof url !== 'string' || !/^https?:\/\//i.test(url.trim())) {
    return res.status(400).json({ error: 'Please enter a valid http:// or https:// webpage URL.' });
  }
  try {
    const result = await scanWebpage({
      url: url.trim(),
      mode,
      cookiesFilePath: COOKIES
    });
    const annotated = annotateScrapedItems(result.items);
    res.json({ ok: true, ...result, items: annotated });
  } catch (err) {
    res.status(500).json({ error: err.message || 'Failed to scan webpage.' });
  }
});

app.post('/scraper/push-scan', (req, res) => {
  const { pageTitle, pageUrl, items } = req.body || {};
  if (!Array.isArray(items)) {
    return res.status(400).json({ error: 'Invalid scan payload.' });
  }
  const annotated = annotateScrapedItems(items);
  broadcast({
    type: 'scraper_scan_push',
    pageTitle: pageTitle || pageUrl || 'Scanned Webpage',
    pageUrl: pageUrl || '',
    items: annotated
  });
  res.json({ ok: true, count: annotated.length });
});

async function scheduleScrapeExecution(jobData, redisOk) {
  const { id, url: pageUrl, title, mode = 'auto', useCookies = true, skipExisting = true } = jobData;
  const myGen = scrapeGeneration;

  const runDirectSequential = () => {
    directScrapeChain = directScrapeChain
      .catch(() => {})
      .then(async () => {
        if (myGen !== scrapeGeneration) return;
        const current = jobs.get(id);
        if (!current || current.status === 'cancelled') return;
        try {
          const result = await runScrapeJob({
            id,
            data: { pageUrl, title, mode, useCookies, skipExisting }
          });
          applyScrapeCompletedResult(current, result);
        } catch (err) {
          if (current.status !== 'cancelled') {
            current.status = 'error';
            current.stage = 'error';
            current.error = err.message || 'Scrape download failed';
            current.log = 'Failed: ' + (err.message || 'Error occurred');
            broadcast({ type: 'job', ...current });
            scheduleSaveQueueState();
          }
        }
      });
  };

  if (redisOk) {
    try {
      const existingBull = await scrapeQueue.getJob(id).catch(() => null);
      if (!existingBull) {
        await Promise.race([
          scrapeQueue.add('web_scrape', {
            type: 'web_scrape',
            pageUrl,
            title,
            mode,
            useCookies,
            skipExisting
          }, { jobId: id }),
          new Promise((_, reject) => setTimeout(() => reject(new Error('BullMQ timeout')), 1500))
        ]);
      }
      return;
    } catch (err) {
      console.warn('⚠️ BullMQ add error for scraper, running sequential fallback:', err.message);
    }
  }
  runDirectSequential();
}

async function enqueueScrapeJob({ pageUrl, title, mode, useCookies, skipExisting = true, queueIndex, queueTotal, redisOk }) {
  const id = `scr_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;

  if (skipExisting) {
    const existingFile = findExistingDownload(pageUrl, title);
    if (existingFile) {
      const skippedJob = {
        id,
        type: 'web_scrape',
        url: pageUrl,
        status: 'done',
        stage: 'done',
        progress: 100,
        title,
        log: `⏭ Skipped — already exists on disk: ${existingFile}`,
        error: '',
        badge: 'Skipped (Already Downloaded)',
        streamUrl: '',
        queueIndex,
        queueTotal,
        mode,
        useCookies,
        skipped: true
      };
      jobs.set(id, skippedJob);
      broadcast({ type: 'job', ...skippedJob });
      scheduleSaveQueueState();
      return skippedJob;
    }
  }

  const jobData = {
    id,
    type: 'web_scrape',
    url: pageUrl,
    status: 'queued',
    stage: 'queued',
    progress: 0,
    title,
    log: `Queued (#${queueIndex} of ${queueTotal}) — waiting for 1-by-1 slot...`,
    error: '',
    badge: 'Webpage Scraper (1-by-1)',
    streamUrl: '',
    queueIndex,
    queueTotal,
    mode,
    useCookies,
    skipExisting
  };

  jobs.set(id, jobData);
  broadcast({ type: 'job', ...jobData });
  scheduleSaveQueueState();
  await scheduleScrapeExecution(jobData, redisOk);

  return jobData;
}

async function restoreQueueState() {
  if (!fs.existsSync(QUEUE_STATE_FILE)) return;
  try {
    const raw = fs.readFileSync(QUEUE_STATE_FILE, 'utf8');
    const parsed = JSON.parse(raw);
    if (!parsed || !Array.isArray(parsed.jobs) || parsed.jobs.length === 0) return;

    const redisOk = await isRedisAlive();
    let restoredActive = 0;

    for (const saved of parsed.jobs) {
      if (!saved || !saved.id || !saved.url) continue;
      const wasActiveOrQueued = saved.status === 'queued' || saved.status === 'downloading';

      const jobData = {
        id: saved.id,
        type: saved.type || 'standard',
        url: saved.url,
        status: wasActiveOrQueued ? (saved.type === 'web_scrape' ? 'queued' : 'error') : saved.status,
        stage: wasActiveOrQueued ? (saved.type === 'web_scrape' ? 'queued' : 'error') : (saved.stage || saved.status),
        progress: wasActiveOrQueued ? 0 : (saved.progress || 0),
        title: saved.title || saved.url,
        error: wasActiveOrQueued && saved.type !== 'web_scrape' ? 'Server restarted while job was in progress.' : (saved.error || ''),
        log: wasActiveOrQueued
          ? (saved.type === 'web_scrape' ? 'Restored after restart — queued for 1-by-1 resume...' : 'Interrupted by server restart.')
          : (saved.log || ''),
        badge: saved.badge || 'Video Download',
        streamUrl: saved.streamUrl || '',
        queueIndex: saved.queueIndex || null,
        queueTotal: saved.queueTotal || null,
        mode: saved.mode || 'auto',
        useCookies: saved.useCookies !== false
      };

      jobs.set(jobData.id, jobData);

      if (jobData.type === 'web_scrape' && jobData.status === 'done') {
        const oid = extractOutputIdFromUrl(jobData.url);
        const diskFile = findExistingDownload(jobData.url, jobData.title);
        recordScrapedDownload({ pageUrl: jobData.url, outputId: oid, title: jobData.title, fileName: diskFile || '' });
      }

      if (wasActiveOrQueued && jobData.type === 'web_scrape') {
        restoredActive++;
        await scheduleScrapeExecution(jobData, redisOk);
      }
    }

    if (jobs.size > 0) {
      console.log(`  ♻️  Restored ${jobs.size} job(s) from queue-state.json (${restoredActive} pending scrape job(s) resumed)`);
      scheduleSaveQueueState();
    }
  } catch (e) {
    console.warn('  ⚠️ Could not restore queue state:', e.message);
  }
}

app.post('/scraper/download', async (req, res) => {
  const { items, mode = 'auto', useCookies = true, skipExisting = true } = req.body || {};
  const validItems = Array.isArray(items)
    ? items.filter(it => it && typeof it.url === 'string' && it.url.trim())
    : [];
  if (validItems.length === 0) {
    return res.status(400).json({ error: 'Select at least one video to queue.' });
  }

  const started = [];
  const createdJobs = [];
  let skippedCount = 0;
  const redisOk = await isRedisAlive();
  const queueTotal = validItems.length;

  for (let i = 0; i < validItems.length; i++) {
    const item = validItems[i];
    const pageUrl = item.url.trim();
    const title = (item.title && String(item.title).trim()) || pageUrl;
    const jobData = await enqueueScrapeJob({
      pageUrl,
      title,
      mode,
      useCookies,
      skipExisting,
      queueIndex: i + 1,
      queueTotal,
      redisOk
    });
    if (jobData.skipped) skippedCount++;
    started.push(jobData.id);
    createdJobs.push(jobData);
  }

  res.json({ ok: true, started, skippedCount, jobs: createdJobs });
});

app.post(['/jobs/retry/:id', '/scraper/retry/:id'], async (req, res) => {
  const old = jobs.get(req.params.id);
  if (!old) {
    return res.status(404).json({ error: 'Job not found.' });
  }
  const redisOk = await isRedisAlive();

  if (old.type === 'web_scrape') {
    const jobData = await enqueueScrapeJob({
      pageUrl: old.url,
      title: old.title || old.url,
      mode: old.mode || 'auto',
      useCookies: old.useCookies !== false,
      skipExisting: false,
      queueIndex: old.queueIndex || 1,
      queueTotal: old.queueTotal || 1,
      redisOk
    });
    return res.json({ ok: true, job: jobData });
  }

  if (old.type === 'page_media') {
    const jobData = await enqueuePageMediaJob({
      pageUrl: old.url,
      downloadImages: old.downloadImages !== false,
      downloadVideos: old.downloadVideos !== false,
      convertWebpToJpeg: old.convertWebpToJpeg !== false,
      queueIndex: old.queueIndex || 1,
      queueTotal: old.queueTotal || 1,
      redisOk
    });
    scheduleSaveQueueState();
    return res.json({ ok: true, job: jobData });
  }

  if (old.type === 'instagram_profile') {
    const id = `job_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
    const username = old.username || extractInstagramUsername(old.url) || 'unknown';
    const format = old.outputFormat || 'mp4_h264';
    const scope = old.mediaScope || 'all';
    const jobData = {
      id,
      type: 'instagram_profile',
      username,
      mediaScope: scope,
      outputFormat: format,
      url: old.url || `https://www.instagram.com/${username}/`,
      status: redisOk ? 'queued' : 'downloading',
      progress: 0,
      title: old.title || `Instagram Profile: @${username}`,
      log: redisOk ? 'Queued in BullMQ worker...' : 'Starting profile download...',
      error: '',
      badge: 'Instagram Profile Download'
    };
    jobs.set(id, jobData);
    broadcast({ type: 'job', ...jobData });
    scheduleSaveQueueState();

    if (redisOk) {
      try {
        await Promise.race([
          downloadQueue.add('instagram_profile', {
            type: 'instagram_profile',
            username,
            cookieSource: 'cookies.txt',
            mediaScope: scope,
            outputFormat: format,
            profileUrl: old.url
          }, { jobId: id }),
          new Promise((_, reject) => setTimeout(() => reject(new Error('BullMQ timeout')), 1500))
        ]);
      } catch (err) {
        console.warn('⚠️ BullMQ add error on retry for IG profile:', err.message);
      }
    }
    return res.json({ ok: true, job: jobData });
  }

  if (old.type === 'lulustream' || isLulustreamUrl(old.url)) {
    const id = `job_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
    const jobData = {
      id,
      type: 'lulustream',
      url: old.url,
      status: redisOk ? 'queued' : 'downloading',
      progress: 0,
      title: old.title || old.url,
      log: redisOk ? 'Queued in BullMQ worker...' : 'Connecting to host and extracting stream...',
      error: '',
      badge: 'Lulustream Video'
    };

    const runDirectLulu = () => {
      jobData.status = 'downloading';
      jobData.log = 'Connecting to host and extracting stream...';
      broadcast({ type: 'job', ...jobData });
      runLulustreamDownload({ id, data: { url: old.url } })
        .then((result) => {
          jobData.status = 'done';
          jobData.progress = 100;
          jobData.title = result.title || jobData.title;
          jobData.log = 'Download complete. File saved to Downloads/yt-dlp/';
          broadcast({ type: 'job', ...jobData });
          scheduleSaveQueueState();
        })
        .catch((e) => {
          jobData.status = 'error';
          jobData.error = e.message;
          jobData.log = 'Failed: ' + e.message;
          broadcast({ type: 'job', ...jobData });
          scheduleSaveQueueState();
        });
    };

    if (redisOk) {
      jobData.status = 'queued';
      jobData.log = 'Queued in BullMQ worker...';
      jobs.set(id, jobData);
      broadcast({ type: 'job', ...jobData });
      scheduleSaveQueueState();

      try {
        await Promise.race([
          downloadQueue.add('lulustream', { type: 'lulustream', url: old.url }, { jobId: id }),
          new Promise((_, reject) => setTimeout(() => reject(new Error('BullMQ timeout')), 1500))
        ]);
        setTimeout(() => {
          const current = jobs.get(id);
          if (current && current.status === 'queued') {
            console.warn(`⚠️ Watchdog: Retry Lulustream job ${id} stayed queued >3s, starting direct fallback...`);
            runDirectLulu();
          }
        }, 3000);
      } catch (err) {
        console.warn('⚠️ BullMQ add error on retry for Lulustream:', err.message);
        runDirectLulu();
      }
    } else {
      jobs.set(id, jobData);
      broadcast({ type: 'job', ...jobData });
      scheduleSaveQueueState();
      runDirectLulu();
    }
    return res.json({ ok: true, job: jobData });
  }

  if (old.type === 'vidara' || isVidaraUrl(old.url)) {
    const id = `job_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
    const jobData = {
      id,
      type: 'vidara',
      url: old.url,
      status: redisOk ? 'queued' : 'downloading',
      progress: 0,
      title: old.title || old.url,
      log: redisOk ? 'Queued in BullMQ worker...' : 'Connecting to Vidara host and resolving stream...',
      error: '',
      badge: 'Vidara Video'
    };

    const runDirectVidara = () => {
      jobData.status = 'downloading';
      jobData.log = 'Connecting to Vidara host and resolving stream...';
      broadcast({ type: 'job', ...jobData });
      runVidaraDownload({ id, data: { url: old.url } })
        .then((result) => {
          jobData.status = 'done';
          jobData.progress = 100;
          jobData.title = result.title || jobData.title;
          jobData.log = 'Download complete. File saved to Downloads/yt-dlp/';
          broadcast({ type: 'job', ...jobData });
          scheduleSaveQueueState();
        })
        .catch((e) => {
          jobData.status = 'error';
          jobData.error = e.message;
          jobData.log = 'Failed: ' + e.message;
          broadcast({ type: 'job', ...jobData });
          scheduleSaveQueueState();
        });
    };

    if (redisOk) {
      jobData.status = 'queued';
      jobData.log = 'Queued in BullMQ worker...';
      jobs.set(id, jobData);
      broadcast({ type: 'job', ...jobData });
      scheduleSaveQueueState();

      try {
        await Promise.race([
          downloadQueue.add('vidara', { type: 'vidara', url: old.url }, { jobId: id }),
          new Promise((_, reject) => setTimeout(() => reject(new Error('BullMQ timeout')), 1500))
        ]);
        setTimeout(() => {
          const current = jobs.get(id);
          if (current && current.status === 'queued') {
            console.warn(`⚠️ Watchdog: Retry Vidara job ${id} stayed queued >3s, starting direct fallback...`);
            runDirectVidara();
          }
        }, 3000);
      } catch (err) {
        console.warn('⚠️ BullMQ add error on retry for Vidara:', err.message);
        runDirectVidara();
      }
    } else {
      jobs.set(id, jobData);
      broadcast({ type: 'job', ...jobData });
      scheduleSaveQueueState();
      runDirectVidara();
    }
    return res.json({ ok: true, job: jobData });
  }

  // Standard Video Download
  const id = `job_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
  const jobData = {
    id,
    type: 'standard',
    url: old.url,
    status: redisOk ? 'queued' : 'downloading',
    progress: 0,
    title: old.title || old.url,
    log: redisOk ? 'Queued in BullMQ worker...' : 'Starting download directly...',
    error: '',
    badge: 'Video Download'
  };

  const runDirectStandard = () => {
    jobData.status = 'downloading';
    jobData.log = 'Starting download directly...';
    broadcast({ type: 'job', ...jobData });
    runSmartStandardDownload({ id, data: { url: old.url } })
      .then((result) => {
        jobData.status = 'done';
        jobData.progress = 100;
        jobData.title = result.title || jobData.title;
        jobData.log = 'Download complete. File saved to Downloads/yt-dlp/';
        broadcast({ type: 'job', ...jobData });
        scheduleSaveQueueState();
      })
      .catch((e) => {
        jobData.status = 'error';
        jobData.error = e.message;
        jobData.log = 'Failed: ' + e.message;
        broadcast({ type: 'job', ...jobData });
        scheduleSaveQueueState();
      });
  };

  if (redisOk) {
    jobData.status = 'queued';
    jobData.log = 'Queued in BullMQ worker...';
    jobs.set(id, jobData);
    broadcast({ type: 'job', ...jobData });
    scheduleSaveQueueState();

    try {
      await Promise.race([
        downloadQueue.add('standard', { type: 'standard', url: old.url }, { jobId: id }),
        new Promise((_, reject) => setTimeout(() => reject(new Error('BullMQ timeout')), 1500))
      ]);
      setTimeout(() => {
        const current = jobs.get(id);
        if (current && current.status === 'queued') {
          console.warn(`⚠️ Watchdog: Retry standard job ${id} stayed queued >3s, starting direct fallback...`);
          runDirectStandard();
        }
      }, 3000);
    } catch (err) {
      console.warn('⚠️ BullMQ add error on retry, running direct:', err.message);
      runDirectStandard();
    }
  } else {
    jobs.set(id, jobData);
    broadcast({ type: 'job', ...jobData });
    scheduleSaveQueueState();
    runDirectStandard();
  }

  return res.json({ ok: true, job: jobData });
});

app.post('/scraper/open-browser', async (req, res) => {
  const { url } = req.body || {};
  const targetUrl = (url && /^https?:\/\//i.test(url.trim())) ? url.trim() : 'about:blank';
  try {
    await ensureCdpBrowser({ visible: true, initialUrl: targetUrl });
    res.json({ ok: true });
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

app.get('/scraper/cookies-status', (req, res) => {
  const targetUrl = typeof req.query.url === 'string' ? req.query.url : '';
  res.json({
    ok: true,
    ...getCookiesSummary(COOKIES, targetUrl),
    cookiesFilePath: COOKIES
  });
});

app.post('/scraper/save-cookies', (req, res) => {
  const { cookieData, targetUrl } = req.body || {};
  try {
    const result = saveGenericCookies(cookieData, targetUrl, COOKIES);
    res.json({ ok: true, ...result });
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

app.post('/scraper/clear-cookies', (req, res) => {
  const { targetUrl } = req.body || {};
  const result = clearDomainCookies(COOKIES, targetUrl);
  res.json({ ok: true, ...result });
});

// ── Instagram Authentication Routes ──────────────────────────────────────────
app.get('/auth/instagram-status', (_req, res) => {
  const status = getInstagramSessionStatus(COOKIES);
  res.json({ ok: true, ...status, cookiesFilePath: COOKIES });
});

app.post('/auth/open-instagram-browser', (_req, res) => {
  openInstagramInBrowser();
  res.json({ ok: true });
});

app.post('/auth/clear-session', (_req, res) => {
  clearInstagramSession(COOKIES);
  broadcast({ type: 'instagram_auth_cleared' });
  res.json({ ok: true });
});

app.post('/auth/instagram-login', (_req, res) => {
  try {
    const result = startInstagramLoginPopup({
      cookiesFilePath: COOKIES,
      onBroadcast: (data) => broadcast(data),
      onCompleted: (data) => {
        broadcast({ type: 'instagram_auth_success', ...data });
      },
      onError: (err) => {
        broadcast({ type: 'instagram_auth_error', error: err.message });
      }
    });
    res.json({ ok: true, browser: result.browser });
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

app.post('/auth/cancel-login', (_req, res) => {
  cancelInstagramLoginPopup();
  res.json({ ok: true });
});

app.post('/auth/save-session', (req, res) => {
  const { sessionId, userId } = req.body;
  if (!sessionId) {
    return res.status(400).json({ error: 'Session ID or cookie content is required.' });
  }
  try {
    const result = saveManualSession(sessionId, userId, COOKIES);
    broadcast({ type: 'instagram_auth_success', userId: result.userId });
    res.json({ ok: true, ...result });
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

app.listen(PORT, () => {
  console.log(`\n  ======================================================`);
  console.log(`  🚀  yt-dlp + BullMQ Web UI running at http://localhost:${PORT}`);
  console.log(`  📁  Downloads → ${DOWNLOAD_DIR}`);
  console.log(`  📸  Instagram Profile Downloads → ${IG_DOWNLOAD_DIR}`);
  console.log(`  ======================================================\n`);
  restoreQueueState();
});
