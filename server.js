const express = require('express');
const axios = require('axios');
const fs = require('fs');
const path = require('path');
const { S3Client, HeadObjectCommand } = require('@aws-sdk/client-s3');
const { Upload } = require('@aws-sdk/lib-storage');

const app = express();
app.use(express.urlencoded({ extended: true }));
app.use(express.json());

const PORT = process.env.PORT || 3000;

process.on('uncaughtException', (err) => console.error('Uncaught Exception:', err.message));
process.on('unhandledRejection', (err) => console.error('Unhandled Rejection:', err.message));

// ==========================================
// 1. CONFIGURATION
// ==========================================
const cfg = {
    r2_account_id: process.env.R2_ACCOUNT_ID || '02458ed5ca9e9c37bb8b3cb85a7f176c',
    r2_access_key: process.env.R2_ACCESS_KEY || '2915ad46e8e09d10473552c952667dee',
    r2_secret_key: process.env.R2_SECRET_KEY || '756cf60b65e5be863b1590f44d166a6fdfe4ef16eb12664c1972d4e0b82a71b6',
    r2_bucket: process.env.R2_BUCKET || 'ddl',
    r2_public_url: process.env.R2_PUBLIC_URL || 'https://pub-9f0fc2acf00441a384e1ae079bdf80f6.r2.dev',
    worker_download_url: process.env.WORKER_DOWNLOAD_URL || 'https://r2.nahid8956.workers.dev/download/',
    
    viking_fallback_url: 'https://viking.nahid8956.workers.dev/direct.aspx?id=',
    viking_daily_limit: 5,
    
    g_client_id: process.env.G_CLIENT_ID || '345398116808-dhqsduvf7of926j5p1eii07t4v8dhscp.apps.googleusercontent.com',
    g_secret: process.env.G_SECRET || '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',
    g_refresh: process.env.G_REFRESH || '1//04GMT1z1N2OZQCgYIARAAGAQSNwF-L9IrsXgMmQ9ZBLjPdeZ-nTBMt5XMp-GI-9FdxrQ15eFYfWGZTI0U4OeSgJZ8Ztn22OH7cuI'
};

// S3 Client Initialized for R2
const s3Client = new S3Client({
    region: 'auto',
    endpoint: `https://${cfg.r2_account_id}.r2.cloudflarestorage.com`,
    credentials: {
        accessKeyId: cfg.r2_access_key,
        secretAccessKey: cfg.r2_secret_key,
    },
});

// For local limits
const tempDir = path.join(__dirname, 'temp_data');
if (!fs.existsSync(tempDir)) fs.mkdirSync(tempDir);

// ==========================================
// 2. HELPERS
// ==========================================
const sendEvent = (res, data) => {
    res.write(`data: ${JSON.stringify(data)}\n\n`);
    res.write(`: ${' '.repeat(2048)}\n\n`); // Padding to flush buffers
    if (res.flush) res.flush();
};

async function getGoogleAccessToken() {
    const params = new URLSearchParams({
        client_id: cfg.g_client_id,
        client_secret: cfg.g_secret,
        refresh_token: cfg.g_refresh,
        grant_type: 'refresh_token'
    });
    const res = await axios.post('https://oauth2.googleapis.com/token', params.toString(), {
        headers: { 'Content-Type': 'application/x-www-form-urlencoded' }
    });
    return res.data.access_token;
}

async function checkR2FileExists(filename) {
    try {
        await s3Client.send(new HeadObjectCommand({ Bucket: cfg.r2_bucket, Key: filename }));
        return true;
    } catch (error) {
        return false;
    }
}

// ==========================================
// 3. ROUTER: SSE STREAM API
// ==========================================
app.get('/api/stream', async (req, res) => {
    const id = req.query.id;
    const customUrl = req.query.url;

    if (!id && !customUrl) {
        return res.status(400).send("Missing parameters");
    }

    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache, must-revalidate');
    res.setHeader('Connection', 'keep-alive');
    res.setHeader('X-Accel-Buffering', 'no');

    try {
        sendEvent(res, { status: 'progress', progress: 0, message: 'Authenticating & Fetching Metadata...' });

        let filename = `custom_file_${Date.now()}.bin`;
        let sourceUrl = customUrl;
        let fileSize = 0;
        let accessToken = null;

        if (id) {
            accessToken = await getGoogleAccessToken();
            const metaRes = await axios.get(`https://www.googleapis.com/drive/v3/files/${id}?fields=name,size`, {
                headers: { Authorization: `Bearer ${accessToken}` }
            });
            filename = metaRes.data.name || `${id}.bin`;
            fileSize = parseInt(metaRes.data.size) || 0;
            sourceUrl = `https://www.googleapis.com/drive/v3/files/${id}?alt=media&acknowledgeAbuse=true&supportsAllDrives=true`;
        } else {
            try {
                const headRes = await axios.head(customUrl);
                fileSize = parseInt(headRes.headers['content-length']) || 0;
                const baseName = path.basename(new URL(customUrl).pathname);
                if (baseName && baseName.includes('.')) filename = decodeURIComponent(baseName);
            } catch(e) {}
        }

        filename = filename.replace(/[^\w\-\. \[\]\(\)]/g, '');
        const downloadUrl = cfg.worker_download_url + encodeURIComponent(filename);

        // Check if exists
        const exists = await checkR2FileExists(filename);
        if (exists) {
            sendEvent(res, { status: 'done', already_exists: true, filename, r2_url: downloadUrl });
            return res.end();
        }

        // Connect to Source Stream
        sendEvent(res, { status: 'progress', message: 'Connecting to Source...' });
        const streamRes = await axios({
            method: 'get',
            url: sourceUrl,
            responseType: 'stream',
            headers: accessToken ? { Authorization: `Bearer ${accessToken}` } : {},
            maxContentLength: Infinity,
            maxBodyLength: Infinity
        });

        // OOM-Proof S3 Multipart Upload
        // Automatically chunks stream into 10MB parts. Max RAM used = ~40MB
        const upload = new Upload({
            client: s3Client,
            params: { Bucket: cfg.r2_bucket, Key: filename, Body: streamRes.data },
            queueSize: 4, 
            partSize: 10 * 1024 * 1024 
        });

        const startTime = Date.now();
        let lastEmit = 0;

        upload.on("httpUploadProgress", (progress) => {
            const now = Date.now();
            if (now - lastEmit >= 1000) { // Emit every 1 second
                const uploadedBytes = progress.loaded || 0;
                const total = fileSize || progress.total || 0;
                const elapsed = (now - startTime) / 1000;
                const speed = elapsed > 0 ? uploadedBytes / elapsed : 0;
                const pct = total > 0 ? Math.round((uploadedBytes / total) * 100) : 50;
                const eta = speed > 0 ? (total - uploadedBytes) / speed : 0;

                sendEvent(res, {
                    status: 'progress',
                    message: 'Streaming directly to R2...',
                    progress: pct > 99 ? 99 : pct,
                    current_bytes: uploadedBytes,
                    total_bytes: total,
                    speed_bytes: Math.round(speed),
                    eta_sec: Math.round(eta)
                });
                lastEmit = now;
            }
        });

        // Handle source errors
        streamRes.data.on('error', (err) => {
            sendEvent(res, { status: 'error', error: `Source disconnected: ${err.message}` });
            res.end();
        });

        await upload.done();

        sendEvent(res, { status: 'done', already_exists: false, filename, r2_url: downloadUrl });
        res.end();

    } catch (error) {
        sendEvent(res, { status: 'error', error: error.message || 'Stream failed.' });
        res.end();
    }
});

// ==========================================
// 4. ROUTER: JSON API
// ==========================================
app.get('/api/r2', async (req, res) => {
    res.setHeader("Access-Control-Allow-Origin", "*");
    
    const id = req.query.id;
    const customUrl = req.query.url;
    const action = req.query.action || 'upload';

    if (!id && !customUrl) {
        return res.json({ success: false, error: 'Missing ?id or ?url parameter' });
    }

    try {
        let filename = `custom_file_${Date.now()}.bin`;
        if (id) {
            const accessToken = await getGoogleAccessToken();
            const metaRes = await axios.get(`https://www.googleapis.com/drive/v3/files/${id}?fields=name`, {
                headers: { Authorization: `Bearer ${accessToken}` }
            });
            filename = metaRes.data.name ? metaRes.data.name.replace(/[^\w\-\. \[\]\(\)]/g, '') : `${id}.bin`;
        } else {
            const baseName = path.basename(new URL(customUrl).pathname);
            if (baseName && baseName.includes('.')) filename = decodeURIComponent(baseName).replace(/[^\w\-\. \[\]\(\)]/g, '');
        }

        const downloadUrl = cfg.worker_download_url + encodeURIComponent(filename);
        const exists = await checkR2FileExists(filename);

        if (action === 'check') {
            return res.json({ success: true, action: 'check', source_id: id || customUrl, filename, exists_in_r2: exists, r2_url: exists ? downloadUrl : null });
        }

        // Just returning the check status if upload is called via JSON API, 
        // to properly handle uploads via raw API you can hook the Upload class here similarly.
        return res.json({ success: true, message: "For automated uploads use the /api/stream endpoint via SSE." });

    } catch (e) {
        res.json({ success: false, status: 'error', error: e.message });
    }
});

// ==========================================
// 5. HTML UI
// ==========================================
app.get('*', (req, res) => {
    res.send(getHtmlUI(req));
});

function getHtmlUI(req) {
    const baseUrl = `${req.protocol}://${req.get('host')}`;
    return `
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Cloudflare R2 Uploader (Node.js)</title>
    <link href="https://cdn.jsdelivr.net/npm/bootstrap@5.3.2/dist/css/bootstrap.min.css" rel="stylesheet">
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap-icons@1.11.3/font/bootstrap-icons.min.css">
    <link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css">
    <style>
        body { background-color: #f8f9fa; }
        .container { max-width: 750px; margin-top: 50px; margin-bottom: 50px;}
        .result-link { font-size: 1.1rem; word-break: break-all; }
        .api-block { background-color: #212529; color: #fff; padding: 15px; border-radius: 6px; font-family: monospace; font-size: 0.9rem; overflow-x: auto; margin-bottom: 20px;}
        .download-section { display: none; margin-top: 30px; background: #fff; padding: 25px; border-radius: 10px; border: 1px solid #eaeaea; }
        .progress-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 15px; font-weight: 600;}
        .progress-title { display: flex; align-items: center; gap: 10px; font-size: 1.1rem; color: #333;}
        .progress-percentage { font-size: 1.2rem; font-weight: bold; }
        .progress-bar-container { background: #e2e8f0; border-radius: 8px; height: 16px; width: 100%; overflow: hidden; margin-bottom: 20px;}
        .progress-bar { height: 100%; border-radius: 8px; transition: width 0.4s ease; }
        .progress-stats-container { display: flex; flex-direction: column; gap: 10px; background: #f8fafc; padding: 15px; border-radius: 8px; border: 1px solid #e2e8f0;}
        .progress-stats-row { display: flex; justify-content: space-between; }
        .progress-stats-item { display: flex; align-items: center; gap: 8px; font-size: 0.9rem; color: #64748b; flex: 1;}
        .progress-stats-item i { width: 16px; text-align: center; }
        .progress-stats-value { font-weight: 600; color: #334155; }
    </style>
</head>
<body>
<div class="container">
    <div class="card shadow-sm border-0 shadow">
        <div class="card-body p-4">
            <h3 class="card-title text-center fw-bold">Cloudflare R2 Uploader</h3>
            <p class="text-center text-muted mb-4">Node.js Optimized Direct RAM Streaming</p>
            
            <div class="d-flex gap-4 justify-content-center mb-3">
                <label style="cursor:pointer; font-weight:bold;"><input type="radio" name="source" value="drive" checked> Google Drive</label>
                <label style="cursor:pointer; font-weight:bold;"><input type="radio" name="source" value="custom"> Custom Link</label>
            </div>

            <form id="uploadForm">
                <div class="input-group mb-3">
                    <input type="text" class="form-control form-control-lg bg-light" id="urlInput" placeholder="https://drive.google.com/file/d/FILE_ID/view" required>
                    <button class="btn btn-primary px-4 fw-bold" type="button" id="submitBtn">Start Upload</button>
                </div>
            </form>

            <div class="download-section" id="uploadStatus">
                <h3 style="text-align: center; margin-bottom: 20px; color: #FFAC8E;">⇓ Processing File ⇓</h3>
                <div class="progress-section">
                    <div class="progress-header">
                        <div class="progress-title">
                            <i class="fas fa-spinner fa-spin" id="spin-icon" style="color: #3B82F6;"></i>
                            <span id="status-text">Connecting to Server...</span>
                        </div>
                        <div class="progress-percentage" id="ui-pct" style="color: rgb(59, 130, 246);">0%</div>
                    </div>

                    <div class="progress-bar-container">
                        <div class="progress-bar" id="ui-bar" style="width: 0%; background: linear-gradient(135deg, #3B82F6 0%, #1E40AF 100%);"></div>
                    </div>
                    
                    <div class="progress-stats-container">
                        <div class="progress-stats-row">
                            <div class="progress-stats-item"><i class="fas fa-hdd"></i><span><span class="progress-stats-value" id="ui-curr-size">0 MB</span> / <span id="ui-tot-size">0 MB</span></span></div>
                            <div class="progress-stats-item"><i class="fas fa-clock"></i><span><span class="progress-stats-value" id="ui-time">Calculating...</span></span></div>
                        </div>
                        <div class="progress-stats-row">
                            <div class="progress-stats-item"><i class="fas fa-bolt"></i><span id="ui-speed"><span class="progress-stats-value">0 MB/s</span></span></div>
                            <div class="progress-stats-item"><i class="fas fa-list-ol"></i><span class="task-counter"><span class="progress-stats-value" id="ui-pos">Starting...</span></span></div>
                        </div>
                    </div>
                    
                    <div id="resultBox" class="mt-4" style="display: none;"></div>
                </div>
            </div>
        </div>
    </div>

    <div class="card shadow-sm mt-4 border-0 shadow">
        <div class="card-body p-4">
            <h5 class="card-title mb-3 fw-bold"><i class="fas fa-code text-primary"></i> API Documentation</h5>
            <p class="text-muted">You can use this endpoint programmatically.</p>
            
            <h6 class="fw-bold mt-4">Action: Check File</h6>
            <div class="api-block">
                ${baseUrl}/api/r2?action=check&id=DRIVE_FILE_ID
            </div>
        </div>
    </div>
</div>

<script src="https://code.jquery.com/jquery-3.7.1.min.js"></script>
<script>
$(document).ready(function() {
    let eventSource = null;

    $('input[name="source"]').on('change', function() { $('#urlInput').attr('placeholder', this.value === 'drive' ? 'https://drive.google.com/file/d/FILE_ID/view' : 'https://example.com/file.mkv'); });

    function formatTime(seconds) {
        if (!isFinite(seconds) || seconds < 0) return "Calculating...";
        if (seconds === 0) return "Done";
        if (seconds < 60) return Math.floor(seconds) + " sec";
        let min = Math.floor(seconds / 60); let sec = Math.floor(seconds % 60);
        return min + "m " + sec + "s";
    }

    $('#submitBtn').on('click', function() {
        const url = $('#urlInput').val().trim();
        const sourceType = document.querySelector('input[name="source"]:checked').value;
        if (!url) { showError('Please paste a valid URL.'); return; }

        let apiUrl = '';
        if (sourceType === 'drive') {
            const match = url.match(/\\/d\\/([a-zA-Z0-9_-]{25,})|id=([a-zA-Z0-9_-]{25,})/);
            if (!match) { showError('Invalid Google Drive link.'); return; }
            apiUrl = \`/api/stream?id=\${match[1] || match[2]}\`;
        } else {
            try { new URL(url); apiUrl = \`/api/stream?url=\${encodeURIComponent(url)}\`; } 
            catch { showError('Invalid Custom URL.'); return; }
        }

        $('#submitBtn').prop('disabled', true).text('Starting...');
        $('#uploadStatus').slideDown();
        resetUI();
        
        if (eventSource) eventSource.close();
        eventSource = new EventSource(apiUrl);
        
        eventSource.onmessage = (event) => {
            const data = JSON.parse(event.data);
            if (data.status === 'progress') {
                $('#status-text').text(data.message);
                $('#ui-pos').text(data.status);
                if (data.progress !== undefined) {
                    $('#ui-pct').text(data.progress + '%');
                    $('#ui-bar').css('width', data.progress + '%');
                }
                if (data.total_bytes && data.total_bytes > 0) {
                    $('#ui-curr-size').text((data.current_bytes / 1048576).toFixed(2) + ' MB');
                    $('#ui-tot-size').text((data.total_bytes / 1048576).toFixed(2) + ' MB');
                    if (data.speed_bytes > 0) {
                        $('#ui-speed').html('<span class="progress-stats-value">' + (data.speed_bytes / 1048576).toFixed(2) + ' MB/s</span>');
                        $('#ui-time').text(formatTime(data.eta_sec));
                    }
                }
            } else if (data.status === 'done') {
                eventSource.close();
                $('#submitBtn').prop('disabled', false).text('Start Another Upload');
                $('#spin-icon').removeClass('fa-spinner fa-spin').addClass('fa-check-circle').css('color', '#10b981');
                $('#ui-bar').css({'width': '100%', 'background': 'linear-gradient(135deg, #10b981 0%, #059669 100%)'});
                $('#ui-pct').text('100%').css('color', '#10b981');
                $('#ui-speed').html('<span class="progress-stats-value">-</span>');
                $('#ui-time').text('Done');
                $('#status-text').text(data.already_exists ? 'File already existed in R2.' : 'File processed successfully!');
                $('#resultBox').removeClass('alert-danger').addClass('alert alert-success').html(
                    '<strong>Success! Link Generated:</strong><br>' +
                    '<div class="input-group mt-2">' +
                        '<a href="' + data.r2_url + '" target="_blank" class="form-control result-link bg-white">' + data.r2_url + '</a>' +
                        '<button class="btn btn-success" type="button" id="copyBtn"><i class="bi bi-clipboard"></i> Copy</button>' +
                    '</div>'
                ).slideDown();
            } else if (data.status === 'error') { showError(data.error); }
        };

        eventSource.onerror = () => { showError('Network connection dropped unexpectedly.'); };
    });

    function showError(msg) {
        if (eventSource) eventSource.close();
        $('#submitBtn').prop('disabled', false).text('Start Upload');
        $('#spin-icon').removeClass('fa-spinner fa-spin').addClass('fa-times-circle').css('color', '#ef4444');
        $('#ui-bar').css('background', '#ef4444');
        $('#ui-pct').css('color', '#ef4444');
        $('#ui-time').text('-');
        $('#ui-speed').html('<span class="progress-stats-value">-</span>');
        $('#resultBox').removeClass('alert-success').addClass('alert alert-danger').html('<strong>Error:</strong> ' + msg).slideDown();
    }

    $(document).on('click', '#copyBtn', function() {
        const urlToCopy = $(this).siblings('a').attr('href');
        navigator.clipboard.writeText(urlToCopy).then(() => {
            const originalIcon = $(this).html();
            $(this).html('<i class="bi bi-check-lg"></i> Copied!');
            setTimeout(() => $(this).html(originalIcon), 1500);
        });
    });

    function resetUI(){
        $('#spin-icon').removeClass('fa-check-circle fa-times-circle').addClass('fa-spinner fa-spin').css('color', '#3B82F6');
        $('#ui-bar').css({'width': '0%', 'background': 'linear-gradient(135deg, #3B82F6 0%, #1E40AF 100%)'});
        $('#ui-pct').text('0%').css('color', '#3B82F6');
        $('#status-text').text('Queued...');
        $('#ui-pos').text('Starting...');
        $('#ui-curr-size').text('0 MB');
        $('#ui-tot-size').text('0 MB');
        $('#ui-time').text('Calculating...');
        $('#ui-speed').html('<span class="progress-stats-value">0 MB/s</span>');
        $('#resultBox').hide().empty();
    }
});
</script>
</body>
</html>
    `;
}

app.listen(PORT, () => console.log(`Server running on port ${PORT}`));
