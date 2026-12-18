const { spawn, execSync } = require('child_process');
const path = require('path');
const os = require('os');
const fs = require('fs');

const VIDEO_EXT_RE = /\.(mp4|webm|mov|mkv|m4v|avi)$/i;
const IMAGE_EXT_RE = /\.(jpg|jpeg|png|webp|avif|heic|bmp)$/i;

function probeVideoCodec(filePath) {
  return new Promise((resolve) => {
    const proc = spawn('ffprobe', [
      '-v', 'error',
      '-select_streams', 'v:0',
      '-show_entries', 'stream=codec_name',
      '-of', 'default=noprint_wrappers=1:nokey=1',
      filePath
    ], { windowsHide: true });
    let out = '';
    proc.stdout.on('data', d => out += d.toString());
    proc.on('close', () => resolve(out.trim().toLowerCase()));
    proc.on('error', () => resolve(''));
  });
}

function runFfmpegConvert(args, onProc) {
  return new Promise((resolve, reject) => {
    const proc = spawn('ffmpeg', args, { windowsHide: true });
    if (onProc) onProc(proc);
    let errBuf = '';
    proc.stderr.on('data', d => {
      errBuf += d.toString();
      if (errBuf.length > 4000) errBuf = errBuf.slice(-2000);
    });
    proc.on('close', (code) => {
      if (onProc) onProc(null);
      if (code === 0) resolve();
      else reject(new Error(errBuf.trim().split('\n').pop() || `ffmpeg exited with code ${code}`));
    });
    proc.on('error', (err) => {
      if (onProc) onProc(null);
      reject(err);
    });
  });
}

async function convertSingleMediaFile(filePath, outputFormat = 'mp4_h264', onProc = null) {
  if (!outputFormat || outputFormat === 'raw') return { converted: false, finalPath: filePath };
  if (!filePath || !fs.existsSync(filePath)) return { converted: false, finalPath: filePath };

  const ext = path.extname(filePath).toLowerCase();
  const parsed = path.parse(filePath);
  const baseNoExt = path.join(parsed.dir, parsed.name);

  if (VIDEO_EXT_RE.test(ext)) {
    const targetExt = outputFormat === 'mkv_h264' ? '.mkv' : '.mp4';
    const isLossless = outputFormat === 'mp4_lossless';
    const codec = await probeVideoCodec(filePath);

    // Already in desired container and H.264 codec (and not requesting lossless re-encode)
    if (!isLossless && codec === 'h264' && ext === targetExt) {
      return { converted: false, finalPath: filePath };
    }

    const tmpOut = `${baseNoExt}.converting${targetExt}`;
    const finalOut = `${baseNoExt}${targetExt}`;

    let ffArgs;
    if (!isLossless && codec === 'h264' && targetExt === '.mkv') {
      // Lossless stream remux to MKV
      ffArgs = ['-y', '-i', filePath, '-c', 'copy', tmpOut];
    } else if (isLossless) {
      ffArgs = [
        '-y', '-i', filePath,
        '-c:v', 'libx264', '-crf', '0', '-preset', 'fast',
        '-c:a', 'aac', '-b:a', '256k',
        '-movflags', '+faststart',
        tmpOut
      ];
    } else {
      ffArgs = [
        '-y', '-i', filePath,
        '-c:v', 'libx264', '-crf', '15', '-preset', 'fast', '-pix_fmt', 'yuv420p',
        '-c:a', 'aac', '-b:a', '192k',
        ...(targetExt === '.mp4' ? ['-movflags', '+faststart'] : []),
        tmpOut
      ];
    }

    await runFfmpegConvert(ffArgs, onProc);
    if (fs.existsSync(tmpOut) && fs.statSync(tmpOut).size > 0) {
      if (filePath.toLowerCase() !== finalOut.toLowerCase() || fs.existsSync(filePath)) {
        try { fs.unlinkSync(filePath); } catch (_) {}
      }
      fs.renameSync(tmpOut, finalOut);
      return { converted: true, finalPath: finalOut };
    }
    return { converted: false, finalPath: filePath };
  }

  if (IMAGE_EXT_RE.test(ext)) {
    const targetExt = outputFormat === 'mp4_png' ? '.png' : '.jpg';
    // If target is JPEG and file is already .jpg, keep as-is
    if (targetExt === '.jpg' && ext === '.jpg') {
      return { converted: false, finalPath: filePath };
    }
    // If target is PNG and file is already .png, keep as-is
    if (targetExt === '.png' && ext === '.png') {
      return { converted: false, finalPath: filePath };
    }
    // Rename .jpeg -> .jpg directly without re-encoding
    if (targetExt === '.jpg' && ext === '.jpeg') {
      const finalOut = `${baseNoExt}.jpg`;
      fs.renameSync(filePath, finalOut);
      return { converted: true, finalPath: finalOut };
    }

    const tmpOut = `${baseNoExt}.converting${targetExt}`;
    const finalOut = `${baseNoExt}${targetExt}`;
    const ffArgs = targetExt === '.jpg'
      ? ['-y', '-i', filePath, '-q:v', outputFormat === 'mp4_lossless' ? '1' : '2', tmpOut]
      : ['-y', '-i', filePath, tmpOut];

    await runFfmpegConvert(ffArgs, onProc);
    if (fs.existsSync(tmpOut) && fs.statSync(tmpOut).size > 0) {
      try { fs.unlinkSync(filePath); } catch (_) {}
      fs.renameSync(tmpOut, finalOut);
      return { converted: true, finalPath: finalOut };
    }
    return { converted: false, finalPath: filePath };
  }

  return { converted: false, finalPath: filePath };
}

/**
 * Extracts a clean Instagram username from various input formats:
 * - https://www.instagram.com/cristiano/
 * - https://instagram.com/cristiano/reels/
 * - https://instagram.com/cristiano/posts
 * - @cristiano
 * - cristiano
 */
function extractInstagramUsername(input) {
  if (!input || typeof input !== 'string') return null;
  let str = input.trim();
  str = str.replace(/\/+$/, ''); // trim trailing slashes

  const urlMatch = str.match(/(?:https?:\/\/)?(?:www\.)?instagram\.com\/([a-zA-Z0-9._]+)(?:\/(?:reels|posts|tagged|feed)?)?/i);
  if (urlMatch && urlMatch[1]) {
    const reserved = ['p', 'reel', 'stories', 'explore', 'direct', 'accounts', 'developer', 'about', 'legal'];
    if (!reserved.includes(urlMatch[1].toLowerCase())) {
      return urlMatch[1];
    }
  }

  if (str.startsWith('@')) {
    return str.slice(1).trim();
  }

  if (/^[a-zA-Z0-9._]+$/.test(str)) {
    return str;
  }

  return null;
}

/**
 * Checks whether Python + Instaloader is available
 */
function isInstaloaderAvailable() {
  try {
    execSync('python -m instaloader --version', { stdio: 'ignore' });
    return true;
  } catch (_) {
    return false;
  }
}

/**
 * Downloads media (photos, videos, reels, or all) from an Instagram profile.
 */
function downloadInstagramProfile({
  jobId,
  username,
  mediaScope = 'all', // 'all' (photos + videos), 'video' (videos only), 'image' (photos only)
  outputFormat = 'mp4_h264', // 'mp4_h264' (default), 'mp4_lossless', 'mkv_h264', 'mp4_png', 'raw'
  cookieSource = 'cookies.txt',
  downloadDir,
  cookiesFile,
  galleryDlExe,
  onProgress,
  activeProcesses
}) {
  return new Promise((resolve, reject) => {
    const targetDir = path.join(downloadDir, 'Instagram', username);
    if (!fs.existsSync(targetDir)) {
      fs.mkdirSync(targetDir, { recursive: true });
    }

    let tempCookiesPath = null;
    const cleanupTempCookies = () => {
      if (tempCookiesPath && fs.existsSync(tempCookiesPath)) {
        try { fs.unlinkSync(tempCookiesPath); } catch (_) {}
      }
    };

    const hasGalleryDl = fs.existsSync(galleryDlExe);
    const hasInstaloader = isInstaloaderAvailable();

    let cmd = '';
    let args = [];

    if (hasGalleryDl) {
      // Primary: Use gallery-dl.exe (most reliable for Instagram profiles and Netscape cookies)
      cmd = galleryDlExe;
      args = [
        '-D', targetDir,
        '--no-part'
      ];

      // Scope filter: 'video' = videos only, 'image'/'photo' = photos only, 'all' = both photos & videos
      if (mediaScope === 'video') {
        args.push('--filter', 'extension in exts_video');
      } else if (mediaScope === 'image' || mediaScope === 'photo') {
        args.push('--filter', 'extension in exts_image');
      }

      if (['chrome', 'edge', 'firefox', 'brave'].includes(cookieSource.toLowerCase())) {
        args.push('--cookies-from-browser', cookieSource.toLowerCase());
      } else if (fs.existsSync(cookiesFile)) {
        tempCookiesPath = path.join(os.tmpdir(), `ytdlp_ig_cookies_${jobId}.txt`);
        try {
          let rawCookies = fs.readFileSync(cookiesFile, 'utf8');
          // Normalize #HttpOnly_ prefixes so all HttpOnly cookies (like sessionid) are parsed as standard cookies
          rawCookies = rawCookies.replace(/#HttpOnly_/g, '');
          fs.writeFileSync(tempCookiesPath, rawCookies, 'utf8');
          args.push('--cookies', tempCookiesPath);
        } catch (_) {
          args.push('--cookies', cookiesFile);
        }
      }

      args.push(`https://www.instagram.com/${username}/`);
    } else if (hasInstaloader) {
      // Fallback: Use Python Instaloader
      cmd = 'python';
      args = [
        '--no-video-thumbnails',
        '--no-profile-pic',
        '--no-metadata-json',
        '--no-captions',
        '--abort-on', '429',       // CRITICAL: Do NOT sleep/freeze for 11 minutes on 429
        '--dirname-pattern', targetDir,
      ];

      if (mediaScope === 'video') {
        args.push('--no-pictures', '--reels');
      } else if (mediaScope === 'image' || mediaScope === 'photo') {
        args.push('--no-videos');
      } else {
        args.push('--reels');
      }

      if (['chrome', 'edge', 'firefox', 'brave'].includes(cookieSource.toLowerCase())) {
        args.push('--load-cookies', cookieSource.toLowerCase());
      } else if (fs.existsSync(cookiesFile)) {
        tempCookiesPath = path.join(os.tmpdir(), `ytdlp_ig_cookies_${jobId}.txt`);
        try {
          fs.copyFileSync(cookiesFile, tempCookiesPath);
          args.push('--cookiefile', tempCookiesPath);
        } catch (_) {
          args.push('--cookiefile', cookiesFile);
        }
      }

      args.push(username);
    } else {
      return reject(new Error('Neither gallery-dl.exe nor Instaloader (Python) was found to download Instagram profiles.'));
    }

    const proc = spawn(cmd, args, { windowsHide: true });
    if (activeProcesses && jobId) {
      activeProcesses.set(jobId, proc);
    }

    let downloadedCount = 0;
    let convertedCount = 0;
    let currentFile = 'Connecting to Instagram...';
    let stderrBuf = '';
    let stdoutBuf = '';
    let convertChain = Promise.resolve();
    let activeConvertProc = null;
    let aborted = false;

    if (onProgress) {
      onProgress({ downloadedCount: 0, currentFile, log: `Starting scraper for @${username}...` });
    }

    const enqueueFileConversion = (rawLine, fileNameOnly) => {
      if (!outputFormat || outputFormat === 'raw') return;
      if (rawLine.startsWith('#')) return; // skipped existing file
      let candidatePath = rawLine;
      if (!fs.existsSync(candidatePath)) {
        candidatePath = path.join(targetDir, fileNameOnly);
      }
      if (!fs.existsSync(candidatePath)) return;

      convertChain = convertChain.then(async () => {
        if (aborted) return;
        try {
          if (onProgress) {
            onProgress({
              downloadedCount,
              currentFile: fileNameOnly,
              log: `🔄 Converting ${fileNameOnly} (${outputFormat.toUpperCase().replace('_', ' ')})...`
            });
          }
          const res = await convertSingleMediaFile(candidatePath, outputFormat, (p) => {
            activeConvertProc = p;
          });
          if (res.converted) {
            convertedCount++;
            if (onProgress) {
              onProgress({
                downloadedCount,
                currentFile: path.basename(res.finalPath),
                log: `✅ Converted → ${path.basename(res.finalPath)}`
              });
            }
          }
        } catch (convErr) {
          if (onProgress) {
            onProgress({
              downloadedCount,
              currentFile: fileNameOnly,
              log: `⚠️ Convert skipped for ${fileNameOnly}: ${convErr.message}`
            });
          }
        }
      });
    };

    const handleOutputChunk = (chunk) => {
      const text = chunk.toString();
      stdoutBuf += text;
      const lines = text.split('\n');

      for (const rawLine of lines) {
        const line = rawLine.trim();
        if (!line) continue;

        // Detect downloaded media file patterns (photos and videos)
        const mediaMatch = line.match(/([a-zA-Z0-9_\-\.]+\.(?:mp4|webm|mov|mkv|jpg|jpeg|png|webp|avif|heic))/i);
        if (mediaMatch) {
          currentFile = mediaMatch[1];
          downloadedCount++;
          if (onProgress) {
            onProgress({ downloadedCount, currentFile, log: `Downloaded ${currentFile}` });
          }
          enqueueFileConversion(line, currentFile);
        } else if (line.includes('429') || line.includes('Too Many Requests')) {
          if (onProgress) {
            onProgress({ downloadedCount, currentFile: 'Rate Limit (429)', log: 'Instagram rate limit (429) hit. Switch to browser session!' });
          }
        } else if (line.includes('Retrieving posts') || line.includes('Scanning') || line.includes('JSON Query')) {
          if (onProgress) {
            onProgress({ downloadedCount, currentFile: 'Scanning profile media...', log: line });
          }
        } else {
          if (onProgress) {
            onProgress({ downloadedCount, currentFile: currentFile || 'Scanning profile...', log: line });
          }
        }
      }
    };

    proc.stdout.on('data', handleOutputChunk);
    proc.stderr.on('data', (chunk) => {
      const str = chunk.toString();
      stderrBuf += str;
      handleOutputChunk(chunk);
    });

    proc.on('close', async (code, signal) => {
      cleanupTempCookies();
      if (signal === 'SIGTERM' || signal === 'SIGKILL') {
        aborted = true;
        if (activeConvertProc) {
          try { activeConvertProc.kill('SIGKILL'); } catch (_) {}
        }
      }
      if (activeProcesses && jobId) {
        activeProcesses.delete(jobId);
      }

      if (!aborted) {
        await convertChain;
      }

      // Check if files actually exist in targetDir
      let totalFiles = 0;
      try {
        const files = fs.readdirSync(targetDir);
        totalFiles = files.filter(f => /\.(mp4|webm|mov|mkv|jpg|jpeg|png|webp|avif|heic)$/i.test(f)).length;
      } catch (_) {}

      if (code === 0 || totalFiles > 0) {
        resolve({
          success: true,
          downloadedCount: Math.max(downloadedCount, totalFiles),
          convertedCount,
          folder: targetDir
        });
      } else {
        // Parse error message
        let errMsg = 'Failed to download Instagram profile.';
        if (stderrBuf.includes('HTTP redirect to home page') || stdoutBuf.includes('HTTP redirect to home page')) {
          errMsg = 'Instagram session expired or rejected (redirected to home page). Click "🔑 Login Popup / Sync" to refresh your cookies.txt session.';
        } else if (stderrBuf.includes('429') || stdoutBuf.includes('429') || stderrBuf.includes('Too Many Requests')) {
          errMsg = 'Instagram rate-limit (429): Instagram blocked profile scraping without an active login. Fix: Export cookies from your logged-in browser session into cookies.txt (ensure "sessionid" is included).';
        } else if (stderrBuf.includes('login') || stderrBuf.includes('Login') || stdoutBuf.includes('Login') || stderrBuf.includes('checkpoint_required')) {
          errMsg = 'Instagram login session required. Please export cookies from your logged-in browser into cookies.txt (ensure "sessionid" is included).';
        } else if (stderrBuf.includes('BrowserCookieError') || stderrBuf.includes('Permission denied') || stderrBuf.includes('DPAPI') || stderrBuf.includes('browser_cookie3')) {
          errMsg = 'Browser cookies could not be read directly (browser database locked or encrypted). Please export your cookies using the browser extension into cookies.txt and select "cookies.txt" as Cookie Source.';
        } else if (stderrBuf.includes('not found') || stdoutBuf.includes('not found') || stderrBuf.includes('ProfileNotExists') || stderrBuf.includes('NotFoundError')) {
          errMsg = `Instagram profile '@${username}' not found, is private, or requires authentication to view.`;
        } else {
          const errLines = (stderrBuf || stdoutBuf).split('\n').map(l => l.trim()).filter(Boolean);
          errMsg = errLines.reverse().find(l => l.toLowerCase().includes('error')) || errLines[0] || `Exit code ${code}`;
        }
        reject(new Error(errMsg));
      }
    });

    proc.on('error', (err) => {
      cleanupTempCookies();
      if (activeProcesses && jobId) {
        activeProcesses.delete(jobId);
      }
      reject(err);
    });
  });
}

module.exports = {
  extractInstagramUsername,
  isInstaloaderAvailable,
  downloadInstagramProfile,
  convertSingleMediaFile,
  probeVideoCodec
};
