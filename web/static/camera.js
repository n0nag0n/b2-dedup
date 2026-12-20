(() => {
    "use strict";

    const root = document.getElementById("capture-root");
    if (!root) return;

    const album = root.dataset.album || "";
    const searchUrl = root.dataset.searchUrl || "/camera";
    const httpsUrl = root.dataset.httpsUrl || "/camera";
    const stage = document.getElementById("capture-stage");
    const video = document.getElementById("capture-video");
    const guide = document.getElementById("capture-guide");
    const denied = document.getElementById("capture-denied");
    const reviewWrap = document.getElementById("capture-review-wrap");
    const reviewImg = document.getElementById("capture-review-img");
    const quadPoly = document.getElementById("capture-quad-poly");
    const corners = Array.prototype.slice.call(document.querySelectorAll(".capture-corner"));
    const shutter = document.getElementById("capture-shutter");
    const doneBtn = document.getElementById("capture-done");
    const keepBtn = document.getElementById("capture-keep");
    const retakeBtn = document.getElementById("capture-retake");
    const fullFrameBtn = document.getElementById("capture-full-frame");
    const liveToolbar = document.getElementById("capture-live-toolbar");
    const reviewToolbar = document.getElementById("capture-review-toolbar");
    const statusEl = document.getElementById("capture-status");
    const countEl = document.getElementById("capture-count");
    const filmstrip = document.getElementById("capture-filmstrip");
    const detectBox = document.getElementById("capture-detect");
    const skewBox = document.getElementById("capture-skew");
    const guideToggle = document.getElementById("capture-guide-toggle");
    const libraryInput = document.getElementById("capture-library");
    const httpWarn = document.getElementById("capture-http-warn");
    const idbWarn = document.getElementById("capture-idb-warn");
    const httpsLink = document.getElementById("capture-https-link");

    const DETECT_KEY = "storageinsights.camera.detect";
    const GUIDE_KEY = "storageinsights.camera.guide";
    const SKEW_KEY = "storageinsights.camera.skew";
    const BATCH_KEY = "storageinsights.camera.batch." + album;
    const DOC_ASPECT = 8.5 / 11;
    const GUIDE_PAD_X = 0.10;
    const GUIDE_PAD_Y = 0.08;
    const MAX_EDGE = 2560;
    const UPLOAD_CONCURRENCY = 2;

    let stream = null;
    let guideEnabled = true;
    let detectEnabled = true;
    let skewEnabled = false;
    let batchId = "";
    let nextPage = Number(root.dataset.nextPage) || 1;
    let savedCount = 0;
    let pendingCount = 0;
    let finishing = false;
    let rawCanvas = null;
    let idbOk = true;
    let dbPromise = null;
    let GUIDE = { x0: 0.10, y0: 0.08, x1: 0.90, y1: 0.92 };
    let cornerFrac = guideCorners();
    let reviewUrl = "";
    let reviewBox = { left: 0, top: 0, width: 1, height: 1 };
    let capturing = false;
    let startingCamera = false;
    let recoveringLive = false;
    let captureSnap = null;
    const uploadQueue = [];
    let uploadsActive = 0;
    const thumbUrls = [];

    function setStatus(text, isError) {
        if (!statusEl) return;
        statusEl.textContent = text;
        statusEl.classList.toggle("error", Boolean(isError));
    }

    function setCount() {
        if (!countEl) return;
        let text = savedCount + (savedCount === 1 ? " saved" : " saved");
        if (pendingCount) text += " · " + pendingCount + " uploading";
        countEl.textContent = text;
        if (doneBtn) doneBtn.disabled = savedCount === 0 || finishing || pendingCount > 0;
    }

    function padName(n) {
        const value = Math.max(1, n);
        return String(value).padStart(4, "0") + ".jpg";
    }

    function newBatchId() {
        const d = new Date();
        const pad = (n) => String(n).padStart(2, "0");
        const stamp = `${d.getFullYear()}${pad(d.getMonth() + 1)}${pad(d.getDate())}`
            + `-${pad(d.getHours())}${pad(d.getMinutes())}${pad(d.getSeconds())}`;
        const bytes = new Uint8Array(4);
        window.crypto.getRandomValues(bytes);
        const rand = Array.from(bytes).map((b) => b.toString(16).padStart(2, "0")).join("");
        return `${stamp}-${rand}`;
    }

    function guideCorners() {
        return [
            { x: GUIDE.x0, y: GUIDE.y0 },
            { x: GUIDE.x1, y: GUIDE.y0 },
            { x: GUIDE.x1, y: GUIDE.y1 },
            { x: GUIDE.x0, y: GUIDE.y1 },
        ];
    }

    function fullCorners() {
        return [
            { x: 0, y: 0 },
            { x: 1, y: 0 },
            { x: 1, y: 1 },
            { x: 0, y: 1 },
        ];
    }

    function clampFrac(v, lo, hi) {
        return Math.min(hi, Math.max(lo, v));
    }

    function axisAlignedCorners(list) {
        const xs = list.map(function (c) { return c.x; });
        const ys = list.map(function (c) { return c.y; });
        const x0 = clampFrac(Math.min.apply(null, xs), 0.01, 0.95);
        const y0 = clampFrac(Math.min.apply(null, ys), 0.01, 0.95);
        const x1 = clampFrac(Math.max.apply(null, xs), x0 + 0.04, 0.99);
        const y1 = clampFrac(Math.max.apply(null, ys), y0 + 0.04, 0.99);
        return [
            { x: x0, y: y0 },
            { x: x1, y: y0 },
            { x: x1, y: y1 },
            { x: x0, y: y1 },
        ];
    }

    function snapshotCaptureView() {
        const view = video.getBoundingClientRect();
        const guideBox = (guide && !guide.classList.contains("capture-hidden"))
            ? guide.getBoundingClientRect()
            : null;
        return {
            view: { left: view.left, top: view.top, width: view.width, height: view.height },
            guide: guideBox ? {
                left: guideBox.left,
                top: guideBox.top,
                right: guideBox.right,
                bottom: guideBox.bottom,
            } : null,
        };
    }

    function guideCornersFromView(snap) {
        const view = snap && snap.view ? snap.view : video.getBoundingClientRect();
        const box = snap && snap.guide ? snap.guide : (
            guide && !guide.classList.contains("capture-hidden") ? guide.getBoundingClientRect() : null
        );
        if (!box || view.width < 2 || view.height < 2 || (box.right - box.left) < 2 || (box.bottom - box.top) < 2) {
            return guideCorners();
        }
        const x0 = clampFrac((box.left - view.left) / view.width, 0.01, 0.99);
        const y0 = clampFrac((box.top - view.top) / view.height, 0.01, 0.99);
        const x1 = clampFrac((box.right - view.left) / view.width, 0.01, 0.99);
        const y1 = clampFrac((box.bottom - view.top) / view.height, 0.01, 0.99);
        return [
            { x: x0, y: y0 },
            { x: x1, y: y0 },
            { x: x1, y: y1 },
            { x: x0, y: y1 },
        ];
    }

    function loadFlag(key, fallback) {
        try {
            const raw = localStorage.getItem(key);
            if (raw === "0") return false;
            if (raw === "1") return true;
        } catch (err) {}
        return fallback;
    }

    function saveFlag(key, value) {
        try {
            localStorage.setItem(key, value ? "1" : "0");
        } catch (err) {}
    }

    function syncGuideLayout() {
        if (!stage || !guide) return;
        const sw = stage.clientWidth;
        const sh = stage.clientHeight;
        if (sw < 2 || sh < 2) return;
        const maxW = sw * (1 - 2 * GUIDE_PAD_X);
        const maxH = sh * (1 - 2 * GUIDE_PAD_Y);
        let gw;
        let gh;
        if (maxW / maxH > DOC_ASPECT) {
            gh = maxH;
            gw = gh * DOC_ASPECT;
        } else {
            gw = maxW;
            gh = gw / DOC_ASPECT;
        }
        const x0 = (sw - gw) / 2 / sw;
        const y0 = (sh - gh) / 2 / sh;
        GUIDE = { x0: x0, y0: y0, x1: x0 + gw / sw, y1: y0 + gh / sh };
        // CSS centers the frame with translate(-50%, -50%). Once this
        // layout sets the real top-left, that transform would shove it
        // into the corner of the viewfinder.
        guide.style.transform = "none";
        guide.style.aspectRatio = "auto";
        guide.style.left = (x0 * 100) + "%";
        guide.style.top = (y0 * 100) + "%";
        guide.style.width = ((GUIDE.x1 - x0) * 100) + "%";
        guide.style.height = ((GUIDE.y1 - y0) * 100) + "%";
    }

    function showGuideIfLive() {
        const reviewing = reviewWrap && !reviewWrap.classList.contains("capture-hidden");
        const deniedOpen = denied && !denied.classList.contains("capture-hidden");
        if (!guideEnabled || reviewing || deniedOpen || video.classList.contains("capture-hidden")) {
            guide.classList.add("capture-hidden");
            return;
        }
        guide.classList.remove("capture-hidden");
    }

    function syncGuideToggle() {
        if (!guideToggle) return;
        guideToggle.textContent = guideEnabled ? "Hide frame" : "Show frame";
        guideToggle.setAttribute("aria-pressed", guideEnabled ? "true" : "false");
    }

    function screenIsPortrait() {
        if (window.screen && screen.orientation && typeof screen.orientation.type === "string") {
            return screen.orientation.type.indexOf("portrait") === 0;
        }
        return window.innerHeight >= window.innerWidth;
    }

    function syncCaptureFit() {
        const vh = (window.visualViewport && window.visualViewport.height)
            ? window.visualViewport.height
            : window.innerHeight;
        root.style.setProperty("--capture-fit", Math.max(240, Math.floor(vh)) + "px");
        syncGuideLayout();
    }

    function viewAspect(snap) {
        const rect = snap && snap.view ? snap.view : video.getBoundingClientRect();
        if (rect.width > 1 && rect.height > 1) return rect.width / rect.height;
        const w = stage ? stage.clientWidth : 0;
        const h = stage ? stage.clientHeight : 0;
        if (w > 0 && h > 0) return w / h;
        return screenIsPortrait() ? 3 / 4 : 4 / 3;
    }

    function coverSourceRect(snap) {
        const vw = video.videoWidth;
        const vh = video.videoHeight;
        const aspect = viewAspect(snap);
        const videoAspect = vw / vh;
        let sx = 0;
        let sy = 0;
        let sw = vw;
        let sh = vh;
        if (videoAspect > aspect) {
            sh = vh;
            sw = vh * aspect;
            sx = (vw - sw) / 2;
        } else if (videoAspect < aspect) {
            sw = vw;
            sh = vw / aspect;
            sy = (vh - sh) / 2;
        }
        sx = Math.max(0, Math.min(vw - 2, Math.round(sx)));
        sy = Math.max(0, Math.min(vh - 2, Math.round(sy)));
        sw = Math.max(2, Math.min(vw - sx, Math.round(sw)));
        sh = Math.max(2, Math.min(vh - sy, Math.round(sh)));
        return { sx: sx, sy: sy, sw: sw, sh: sh };
    }

    function captureOrientedFrame(snap) {
        const src = coverSourceRect(snap);
        const canvas = document.createElement("canvas");
        canvas.width = src.sw;
        canvas.height = src.sh;
        const ctx = canvas.getContext("2d");
        // Safari sometimes paints a black frame on the first drawImage from video.
        ctx.drawImage(video, src.sx, src.sy, src.sw, src.sh, 0, 0, canvas.width, canvas.height);
        ctx.drawImage(video, src.sx, src.sy, src.sw, src.sh, 0, 0, canvas.width, canvas.height);
        return canvas;
    }

    function sampleLooksBlank(data) {
        return data[0] + data[1] + data[2] < 12;
    }

    function canvasLooksBlank(canvas) {
        if (!canvas || canvas.width < 2 || canvas.height < 2) return true;
        const ctx = canvas.getContext("2d", { willReadFrequently: true });
        if (!ctx) return true;
        const w = canvas.width;
        const h = canvas.height;
        const spots = [
            [0.5, 0.5],
            [0.25, 0.25],
            [0.75, 0.25],
            [0.25, 0.75],
            [0.75, 0.75],
        ];
        for (let i = 0; i < spots.length; i += 1) {
            const x = Math.min(w - 1, Math.max(0, Math.floor(w * spots[i][0])));
            const y = Math.min(h - 1, Math.max(0, Math.floor(h * spots[i][1])));
            if (!sampleLooksBlank(ctx.getImageData(x, y, 1, 1).data)) return false;
        }
        return true;
    }

    function waitForVideoFrame() {
        return new Promise(function (resolve) {
            let done = false;
            function finish() {
                if (done) return;
                done = true;
                resolve();
            }
            if (typeof video.requestVideoFrameCallback === "function") {
                video.requestVideoFrameCallback(function () { finish(); });
            } else {
                window.requestAnimationFrame(function () {
                    window.requestAnimationFrame(finish);
                });
            }
            window.setTimeout(finish, 180);
        });
    }

    function resumeLiveVideo() {
        if (stream && video.srcObject !== stream) video.srcObject = stream;
        if (!video.srcObject) return;
        if (video.paused) video.play().catch(function () {});
        else video.play().catch(function () {});
        video.style.transform = "translateZ(0)";
        window.requestAnimationFrame(function () {
            video.style.transform = "";
        });
    }

    async function ensureLivePicture(forceReattach) {
        resumeLiveVideo();
        if (startingCamera || recoveringLive || !stream) return;
        const stuck = forceReattach || video.paused || video.readyState < 2 || !video.videoWidth;
        if (!stuck) return;
        recoveringLive = true;
        try {
            // Reattaching the stream can make a phone camera renegotiate and
            // zoom the preview, so only do it when the picture is actually stuck.
            video.srcObject = null;
            video.srcObject = stream;
            try { await video.play(); } catch (err) {}
            await waitForVideoFrame();
            if (!video.paused && video.readyState >= 2 && video.videoWidth) return;
            await startCamera();
        } finally {
            recoveringLive = false;
        }
    }

    function clearReviewImage() {
        if (reviewUrl) {
            URL.revokeObjectURL(reviewUrl);
            reviewUrl = "";
        }
        reviewImg.removeAttribute("src");
        reviewImg.style.left = "";
        reviewImg.style.top = "";
        reviewImg.style.width = "";
        reviewImg.style.height = "";
    }

    function showLive() {
        reviewWrap.classList.add("capture-hidden");
        reviewToolbar.classList.add("capture-hidden");
        liveToolbar.classList.remove("capture-hidden");
        if (stream) video.classList.remove("capture-hidden");
        showGuideIfLive();
        syncCaptureFit();
        ensureLivePicture(false);
    }

    function showReview() {
        guide.classList.add("capture-hidden");
        reviewWrap.classList.remove("capture-hidden");
        liveToolbar.classList.add("capture-hidden");
        reviewToolbar.classList.remove("capture-hidden");
    }

    function syncReviewLayout() {
        if (!reviewWrap || reviewWrap.classList.contains("capture-hidden")) return;
        const wrap = reviewWrap.getBoundingClientRect();
        const iw = reviewImg.naturalWidth || (rawCanvas && rawCanvas.width) || 0;
        const ih = reviewImg.naturalHeight || (rawCanvas && rawCanvas.height) || 0;
        if (wrap.width < 2 || wrap.height < 2 || iw < 2 || ih < 2) {
            reviewBox = { left: 0, top: 0, width: wrap.width || 1, height: wrap.height || 1 };
            syncCornersUi();
            return;
        }
        const scale = Math.min(wrap.width / iw, wrap.height / ih);
        const dw = iw * scale;
        const dh = ih * scale;
        reviewBox = {
            left: (wrap.width - dw) / 2,
            top: (wrap.height - dh) / 2,
            width: dw,
            height: dh,
        };
        // Size the photo to the same rectangle as the crop handles. Leaving the
        // image stretched over the stage lets object-fit zoom the picture while
        // the box stays put.
        reviewImg.style.left = reviewBox.left + "px";
        reviewImg.style.top = reviewBox.top + "px";
        reviewImg.style.width = reviewBox.width + "px";
        reviewImg.style.height = reviewBox.height + "px";
        reviewImg.style.right = "auto";
        reviewImg.style.bottom = "auto";
        syncCornersUi();
    }

    function syncCornersUi() {
        const wrap = reviewWrap ? reviewWrap.getBoundingClientRect() : { width: 1, height: 1 };
        const box = reviewBox.width > 1 ? reviewBox : { left: 0, top: 0, width: wrap.width || 1, height: wrap.height || 1 };
        corners.forEach(function (el, i) {
            const c = cornerFrac[i];
            el.style.left = (box.left + c.x * box.width) + "px";
            el.style.top = (box.top + c.y * box.height) + "px";
        });
        const ww = wrap.width || 1;
        const wh = wrap.height || 1;
        quadPoly.setAttribute("points", cornerFrac.map(function (c) {
            const x = ((box.left + c.x * box.width) / ww) * 100;
            const y = ((box.top + c.y * box.height) / wh) * 100;
            return x + "," + y;
        }).join(" "));
    }

    async function startCamera() {
        if (!window.isSecureContext) {
            if (httpWarn) httpWarn.hidden = false;
            denied.classList.remove("capture-hidden");
            setStatus("Live camera needs HTTPS.");
            return;
        }
        if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) {
            denied.classList.remove("capture-hidden");
            setStatus("Camera is not supported in this browser.");
            return;
        }
        startingCamera = true;
        try {
            if (stream) {
                stream.getTracks().forEach(function (track) { track.stop(); });
                stream = null;
            }
            stream = await navigator.mediaDevices.getUserMedia({
                audio: false,
                video: {
                    facingMode: { ideal: "environment" },
                    width: { ideal: 3840 },
                    height: { ideal: 2160 },
                    aspectRatio: { ideal: 16 / 9 },
                },
            });
            video.srcObject = stream;
            await video.play();
            denied.classList.add("capture-hidden");
            showLive();
            shutter.disabled = false;
            setStatus(guideEnabled ? "Line up the page, then tap the shutter." : "Tap the shutter when ready.");
        } catch (err) {
            denied.classList.remove("capture-hidden");
            video.classList.add("capture-hidden");
            guide.classList.add("capture-hidden");
            shutter.disabled = true;
            setStatus("Camera permission denied. You can still choose photos.");
        } finally {
            startingCamera = false;
        }
    }

    function stopCamera() {
        if (!stream) return;
        stream.getTracks().forEach(function (track) { track.stop(); });
        stream = null;
    }

    function detectDocumentCorners(srcCanvas) {
        const maxSide = 360;
        const scale = Math.min(1, maxSide / Math.max(srcCanvas.width, srcCanvas.height));
        const w = Math.max(8, Math.round(srcCanvas.width * scale));
        const h = Math.max(8, Math.round(srcCanvas.height * scale));
        const small = document.createElement("canvas");
        small.width = w;
        small.height = h;
        const ctx = small.getContext("2d", { willReadFrequently: true });
        ctx.drawImage(srcCanvas, 0, 0, w, h);
        const data = ctx.getImageData(0, 0, w, h).data;
        const gray = new Uint8Array(w * h);
        for (let i = 0, p = 0; i < gray.length; i += 1, p += 4) {
            gray[i] = (data[p] * 0.299 + data[p + 1] * 0.587 + data[p + 2] * 0.114) | 0;
        }
        let borderSum = 0;
        let borderN = 0;
        for (let x = 0; x < w; x += 1) {
            borderSum += gray[x] + gray[(h - 1) * w + x];
            borderN += 2;
        }
        for (let y = 1; y < h - 1; y += 1) {
            borderSum += gray[y * w] + gray[y * w + w - 1];
            borderN += 2;
        }
        const borderAvg = borderN ? borderSum / borderN : 128;
        let sum = 0;
        for (let i = 0; i < gray.length; i += 1) sum += gray[i];
        const avg = sum / gray.length;
        const paperBright = avg >= borderAvg;
        const thresh = (avg + borderAvg) / 2;
        const mask = new Uint8Array(w * h);
        for (let i = 0; i < gray.length; i += 1) {
            const on = paperBright ? gray[i] >= thresh : gray[i] <= thresh;
            mask[i] = on ? 1 : 0;
        }
        const seen = new Uint8Array(w * h);
        let best = null;
        const stack = [];
        for (let i = 0; i < mask.length; i += 1) {
            if (!mask[i] || seen[i]) continue;
            let area = 0;
            let minX = w;
            let minY = h;
            let maxX = 0;
            let maxY = 0;
            let tl = { x: 0, y: 0, s: Infinity };
            let tr = { x: 0, y: 0, s: -Infinity };
            let br = { x: 0, y: 0, s: -Infinity };
            let bl = { x: 0, y: 0, s: Infinity };
            stack.length = 0;
            stack.push(i);
            seen[i] = 1;
            while (stack.length) {
                const idx = stack.pop();
                const x = idx % w;
                const y = (idx / w) | 0;
                area += 1;
                if (x < minX) minX = x;
                if (y < minY) minY = y;
                if (x > maxX) maxX = x;
                if (y > maxY) maxY = y;
                const sumXY = x + y;
                const diff = x - y;
                if (sumXY < tl.s) tl = { x: x, y: y, s: sumXY };
                if (diff > tr.s) tr = { x: x, y: y, s: diff };
                if (sumXY > br.s) br = { x: x, y: y, s: sumXY };
                if (diff < bl.s) bl = { x: x, y: y, s: diff };
                const neigh = [idx - 1, idx + 1, idx - w, idx + w];
                for (let n = 0; n < 4; n += 1) {
                    const ni = neigh[n];
                    if (ni < 0 || ni >= mask.length || seen[ni] || !mask[ni]) continue;
                    const nx = ni % w;
                    if (Math.abs(nx - x) + Math.abs(((ni / w) | 0) - y) !== 1) continue;
                    seen[ni] = 1;
                    stack.push(ni);
                }
            }
            if (!best || area > best.area) {
                best = { area: area, minX: minX, minY: minY, maxX: maxX, maxY: maxY, tl: tl, tr: tr, br: br, bl: bl };
            }
        }
        if (!best) return null;
        const frac = best.area / (w * h);
        if (frac < 0.18 || frac > 0.96) return null;
        const bw = (best.maxX - best.minX + 1) / w;
        const bh = (best.maxY - best.minY + 1) / h;
        if (bw < 0.25 || bh < 0.25) return null;
        const pad = 0.01;
        function clamp(v) {
            return Math.min(0.99, Math.max(0.01, v));
        }
        return [
            { x: clamp(best.tl.x / w - pad), y: clamp(best.tl.y / h - pad) },
            { x: clamp(best.tr.x / w + pad), y: clamp(best.tr.y / h - pad) },
            { x: clamp(best.br.x / w + pad), y: clamp(best.br.y / h + pad) },
            { x: clamp(best.bl.x / w - pad), y: clamp(best.bl.y / h + pad) },
        ];
    }

    function cropCanvas(src, fracs) {
        const xs = fracs.map(function (c) { return c.x * src.width; });
        const ys = fracs.map(function (c) { return c.y * src.height; });
        let x0 = Math.max(0, Math.floor(Math.min.apply(null, xs)));
        let y0 = Math.max(0, Math.floor(Math.min.apply(null, ys)));
        let x1 = Math.min(src.width, Math.ceil(Math.max.apply(null, xs)));
        let y1 = Math.min(src.height, Math.ceil(Math.max.apply(null, ys)));
        let dw = Math.max(2, x1 - x0);
        let dh = Math.max(2, y1 - y0);
        const long = Math.max(dw, dh);
        let outW = dw;
        let outH = dh;
        if (long > MAX_EDGE) {
            const scale = MAX_EDGE / long;
            outW = Math.max(2, Math.round(dw * scale));
            outH = Math.max(2, Math.round(dh * scale));
        }
        const out = document.createElement("canvas");
        out.width = outW;
        out.height = outH;
        out.getContext("2d").drawImage(src, x0, y0, dw, dh, 0, 0, outW, outH);
        return out;
    }

    function canvasToBlob(canvas, quality) {
        return new Promise(function (resolve, reject) {
            canvas.toBlob(function (blob) {
                if (blob) resolve(blob);
                else reject(new Error("Could not encode that photo."));
            }, "image/jpeg", quality);
        });
    }

    function makeThumb(canvas) {
        const thumb = document.createElement("canvas");
        const scale = 96 / Math.max(canvas.width, canvas.height);
        thumb.width = Math.max(2, Math.round(canvas.width * scale));
        thumb.height = Math.max(2, Math.round(canvas.height * scale));
        thumb.getContext("2d").drawImage(canvas, 0, 0, thumb.width, thumb.height);
        return canvasToBlob(thumb, 0.7);
    }

    function openDb() {
        if (dbPromise) return dbPromise;
        dbPromise = new Promise(function (resolve, reject) {
            if (!window.indexedDB) {
                reject(new Error("no idb"));
                return;
            }
            const req = indexedDB.open("storageinsights-camera", 1);
            req.onupgradeneeded = function () {
                const db = req.result;
                if (!db.objectStoreNames.contains("shots")) {
                    const store = db.createObjectStore("shots", { keyPath: "id" });
                    store.createIndex("album", "album", { unique: false });
                }
            };
            req.onsuccess = function () { resolve(req.result); };
            req.onerror = function () { reject(req.error); };
        }).catch(function (err) {
            idbOk = false;
            if (idbWarn) idbWarn.hidden = false;
            throw err;
        });
        return dbPromise;
    }

    function idbReq(storeName, mode, fn) {
        return openDb().then(function (db) {
            return new Promise(function (resolve, reject) {
                const tx = db.transaction(storeName, mode);
                const store = tx.objectStore(storeName);
                const req = fn(store);
                tx.oncomplete = function () { resolve(req ? req.result : undefined); };
                tx.onerror = function () { reject(tx.error); };
                if (req) {
                    req.onerror = function () { reject(req.error); };
                }
            });
        });
    }

    function shotId(name) {
        return album + "/" + name;
    }

    function saveShot(record) {
        return idbReq("shots", "readwrite", function (store) {
            return store.put(record);
        });
    }

    function deleteShot(id) {
        return idbReq("shots", "readwrite", function (store) {
            return store.delete(id);
        });
    }

    function listAlbumShots() {
        return openDb().then(function (db) {
            return new Promise(function (resolve, reject) {
                const tx = db.transaction("shots", "readonly");
                const index = tx.objectStore("shots").index("album");
                const req = index.getAll(album);
                req.onsuccess = function () { resolve(req.result || []); };
                req.onerror = function () { reject(req.error); };
            });
        });
    }

    function addFilmThumb(blob, name, pending) {
        const url = URL.createObjectURL(blob);
        thumbUrls.push(url);
        const img = document.createElement("img");
        img.src = url;
        img.alt = name;
        if (pending) img.classList.add("is-pending");
        img.dataset.name = name;
        filmstrip.appendChild(img);
        filmstrip.scrollLeft = filmstrip.scrollWidth;
        return img;
    }

    function markThumbSaved(name) {
        const img = filmstrip.querySelector('img[data-name="' + name + '"]');
        if (img) img.classList.remove("is-pending");
    }

    function parseJson(text) {
        try { return JSON.parse(text); } catch (err) { return {}; }
    }

    function postForm(url, body) {
        return new Promise(function (resolve, reject) {
            const xhr = new XMLHttpRequest();
            xhr.open("POST", url);
            xhr.setRequestHeader("Accept", "application/json");
            xhr.addEventListener("load", function () {
                const data = parseJson(xhr.responseText);
                if (xhr.status >= 200 && xhr.status < 300 && data.ok) {
                    resolve(data);
                    return;
                }
                const error = new Error(data.error || ("upload failed (" + xhr.status + ")"));
                error.status = xhr.status;
                error.fatal = xhr.status === 507 && data.fatal !== false;
                reject(error);
            });
            xhr.addEventListener("error", function () {
                reject(Object.assign(new Error("the connection dropped"), { status: 0 }));
            });
            xhr.send(body);
        });
    }

    function sleep(ms) {
        return new Promise(function (resolve) { setTimeout(resolve, ms); });
    }

    async function withRetry(send) {
        let last;
        for (let attempt = 0; attempt < 3; attempt += 1) {
            try {
                return await send();
            } catch (err) {
                last = err;
                if (err.fatal || err.status === 400 || err.status === 409 || err.status === 413 || err.status === 507) {
                    throw err;
                }
                await sleep(400 * (attempt + 1));
            }
        }
        throw last;
    }

    async function uploadShot(shot) {
        const body = new FormData();
        body.append("batch", batchId);
        body.append("path", shot.name);
        body.append("prefix", album);
        body.append("modified", String(shot.modified || Date.now()));
        body.append("file", shot.blob, shot.name);
        await withRetry(function () { return postForm("/scratch/upload", body); });
        if (idbOk) {
            try { await deleteShot(shot.id); } catch (err) {}
        }
        markThumbSaved(shot.name);
    }

    function pumpUploads() {
        while (uploadsActive < UPLOAD_CONCURRENCY && uploadQueue.length) {
            const shot = uploadQueue.shift();
            uploadsActive += 1;
            uploadShot(shot).then(function () {
                pendingCount = Math.max(0, pendingCount - 1);
            }).catch(function (err) {
                if (err.fatal || err.status === 400) {
                    pendingCount = Math.max(0, pendingCount - 1);
                    setStatus(err.message || "That page could not be uploaded.", true);
                    return;
                }
                uploadQueue.unshift(shot);
                setStatus(err.message || "Upload failed. Retrying…", true);
                setTimeout(pumpUploads, 1200);
            }).finally(function () {
                uploadsActive -= 1;
                if (uploadQueue.length) pumpUploads();
                else if (!finishing && pendingCount === 0) {
                    setStatus(guideEnabled ? "Saved. Next page when ready." : "Saved. Next shot when ready.");
                }
                setCount();
            });
        }
    }

    function queueUpload(shot) {
        pendingCount += 1;
        uploadQueue.push(shot);
        setCount();
        pumpUploads();
    }

    async function persistAndQueue(blob, thumb, name) {
        const shot = {
            id: shotId(name),
            album: album,
            batch: batchId,
            name: name,
            blob: blob,
            modified: Date.now(),
        };
        if (idbOk) {
            try {
                await saveShot(shot);
            } catch (err) {
                idbOk = false;
                if (idbWarn) idbWarn.hidden = false;
                setStatus("Could not keep that page on the phone. Free some space and try Keep again.", true);
                throw err;
            }
        } else {
            setStatus("Uploading before the next page…");
            pendingCount += 1;
            setCount();
            try {
                await uploadShot(shot);
            } finally {
                pendingCount = Math.max(0, pendingCount - 1);
            }
        }
        savedCount += 1;
        addFilmThumb(thumb || blob, name, idbOk);
        if (idbOk) queueUpload(shot);
        else markThumbSaved(name);
        setCount();
    }

    async function showCapturedCanvas(canvas, fromViewfinder) {
        rawCanvas = canvas;
        let nextCorners = fullCorners();
        if (fromViewfinder && guideEnabled) nextCorners = guideCornersFromView(captureSnap);
        if (detectEnabled) {
            const found = detectDocumentCorners(canvas);
            if (found) nextCorners = found;
        }
        if (!skewEnabled) nextCorners = axisAlignedCorners(nextCorners);
        cornerFrac = nextCorners;
        const blob = await canvasToBlob(canvas, 0.86);
        if (reviewUrl) URL.revokeObjectURL(reviewUrl);
        reviewUrl = URL.createObjectURL(blob);
        reviewImg.src = reviewUrl;
        showReview();
        try {
            if (reviewImg.decode) await reviewImg.decode();
        } catch (err) {}
        if (!reviewImg.naturalWidth) {
            await new Promise(function (resolve) {
                reviewImg.onload = function () { resolve(); };
                reviewImg.onerror = function () { resolve(); };
            });
        }
        syncReviewLayout();
        setStatus(skewEnabled ? "Drag corners, then Keep." : "Adjust the box, then Keep.");
    }

    async function takeShotFromCanvas(canvas, fromViewfinder) {
        await showCapturedCanvas(canvas, Boolean(fromViewfinder));
    }

    async function takeShot() {
        if (capturing || !video.videoWidth || video.readyState < 2) return;
        capturing = true;
        shutter.disabled = true;
        try {
            syncGuideLayout();
            captureSnap = snapshotCaptureView();
            let canvas = null;
            for (let attempt = 0; attempt < 4; attempt += 1) {
                await waitForVideoFrame();
                canvas = captureOrientedFrame(captureSnap);
                if (!canvasLooksBlank(canvas)) break;
                await sleep(70);
            }
            if (!canvas || canvasLooksBlank(canvas)) {
                setStatus("The camera frame was blank. Tap the shutter again.", true);
                await ensureLivePicture(true);
                return;
            }
            await takeShotFromCanvas(canvas, true);
        } catch (err) {
            setStatus(err.message || "Could not take that picture.", true);
        } finally {
            capturing = false;
            shutter.disabled = !stream;
        }
    }

    async function keepShot(useFullFrame) {
        if (!rawCanvas || finishing) return;
        keepBtn.disabled = true;
        fullFrameBtn.disabled = true;
        retakeBtn.disabled = true;
        try {
            const cropped = cropCanvas(rawCanvas, useFullFrame ? fullCorners() : cornerFrac);
            const blob = await canvasToBlob(cropped, 0.92);
            const thumb = await makeThumb(cropped);
            const name = padName(nextPage);
            nextPage += 1;
            await persistAndQueue(blob, thumb, name);
            rawCanvas = null;
            showLive();
            if (idbOk) setStatus("Kept. Next page when ready.");
        } catch (err) {
            setStatus(err.message || "Could not keep that page.", true);
        } finally {
            keepBtn.disabled = false;
            fullFrameBtn.disabled = false;
            retakeBtn.disabled = false;
        }
    }

    async function refreshNextPage() {
        try {
            const url = "/camera/status?album=" + encodeURIComponent(album)
                + "&batch=" + encodeURIComponent(batchId);
            const res = await fetch(url, { headers: { Accept: "application/json" } });
            const data = await res.json();
            if (data && data.ok && data.next_page) {
                nextPage = Math.max(nextPage, Number(data.next_page) || 1);
            }
        } catch (err) {}
    }

    async function restoreSession() {
        try {
            batchId = localStorage.getItem(BATCH_KEY) || "";
        } catch (err) {
            batchId = "";
        }
        if (!batchId) batchId = newBatchId();
        try { localStorage.setItem(BATCH_KEY, batchId); } catch (err) {}
        await refreshNextPage();
        if (!idbOk) return;
        try {
            const shots = await listAlbumShots();
            shots.sort(function (a, b) { return String(a.name).localeCompare(String(b.name)); });
            for (let i = 0; i < shots.length; i += 1) {
                const shot = shots[i];
                savedCount += 1;
                addFilmThumb(shot.blob, shot.name, true);
                const number = parseInt(String(shot.name), 10);
                if (number >= nextPage) nextPage = number + 1;
                queueUpload(shot);
            }
            if (shots.length) {
                setStatus("Resumed " + shots.length + " page(s) still uploading.");
            }
        } catch (err) {
            idbOk = false;
            if (idbWarn) idbWarn.hidden = false;
        }
        setCount();
    }

    async function waitForUploads() {
        while (pendingCount > 0 || uploadsActive > 0 || uploadQueue.length) {
            setStatus("Waiting for " + pendingCount + " page(s) to finish uploading…");
            await sleep(200);
        }
    }

    async function finishAlbum() {
        if (savedCount === 0 || finishing) return;
        finishing = true;
        setCount();
        shutter.disabled = true;
        try {
            await waitForUploads();
            const body = new FormData();
            body.append("batch", batchId);
            body.append("album", album);
            const data = await postForm("/camera/finish", body);
            try { localStorage.removeItem(BATCH_KEY); } catch (err) {}
            stopCamera();
            root.innerHTML = "";
            const done = document.createElement("div");
            done.className = "capture-done";
            done.innerHTML = "<h1>Album saved</h1><p></p><p class=\"actions\"></p>";
            done.querySelector("p").textContent = data.message || "Ingest queued.";
            const actions = done.querySelector(".actions");
            const job = document.createElement("a");
            job.href = data.redirect || "/jobs";
            job.className = "button";
            job.textContent = "Watch ingest";
            const folder = document.createElement("a");
            folder.href = data.search_url || searchUrl;
            folder.className = "button secondary";
            folder.textContent = "Open album folder";
            const again = document.createElement("a");
            again.href = "/camera";
            again.className = "button secondary";
            again.textContent = "Another album";
            actions.appendChild(job);
            actions.appendChild(folder);
            actions.appendChild(again);
            root.appendChild(done);
        } catch (err) {
            finishing = false;
            shutter.disabled = false;
            setCount();
            setStatus(err.message || "Could not finish. Try Done again.", true);
        }
    }

    let dragIdx = -1;
    function pointerToFrac(ev) {
        const rect = reviewWrap.getBoundingClientRect();
        const box = reviewBox.width > 1 ? reviewBox : { left: 0, top: 0, width: rect.width, height: rect.height };
        return {
            x: clampFrac((ev.clientX - rect.left - box.left) / box.width, 0.01, 0.99),
            y: clampFrac((ev.clientY - rect.top - box.top) / box.height, 0.01, 0.99),
        };
    }
    function moveCorner(idx, pt) {
        if (skewEnabled) {
            cornerFrac[idx] = pt;
            return;
        }
        const minSpan = 0.04;
        const next = cornerFrac.map(function (c) { return { x: c.x, y: c.y }; });
        if (idx === 0) {
            next[0].x = Math.min(pt.x, next[1].x - minSpan);
            next[0].y = Math.min(pt.y, next[3].y - minSpan);
            next[1].y = next[0].y;
            next[3].x = next[0].x;
        } else if (idx === 1) {
            next[1].x = Math.max(pt.x, next[0].x + minSpan);
            next[1].y = Math.min(pt.y, next[2].y - minSpan);
            next[0].y = next[1].y;
            next[2].x = next[1].x;
        } else if (idx === 2) {
            next[2].x = Math.max(pt.x, next[3].x + minSpan);
            next[2].y = Math.max(pt.y, next[1].y + minSpan);
            next[1].x = next[2].x;
            next[3].y = next[2].y;
        } else {
            next[3].x = Math.min(pt.x, next[2].x - minSpan);
            next[3].y = Math.max(pt.y, next[0].y + minSpan);
            next[0].x = next[3].x;
            next[2].y = next[3].y;
        }
        cornerFrac = axisAlignedCorners(next);
    }
    corners.forEach(function (el) {
        el.addEventListener("pointerdown", function (ev) {
            dragIdx = parseInt(el.getAttribute("data-corner"), 10);
            el.setPointerCapture(ev.pointerId);
            ev.preventDefault();
        });
        el.addEventListener("pointermove", function (ev) {
            if (dragIdx < 0) return;
            moveCorner(dragIdx, pointerToFrac(ev));
            syncCornersUi();
        });
        el.addEventListener("pointerup", function () { dragIdx = -1; });
        el.addEventListener("pointercancel", function () { dragIdx = -1; });
    });

    if (detectBox) {
        detectEnabled = loadFlag(DETECT_KEY, true);
        detectBox.checked = detectEnabled;
        detectBox.addEventListener("change", function () {
            detectEnabled = detectBox.checked;
            saveFlag(DETECT_KEY, detectEnabled);
        });
    }
    if (skewBox) {
        skewEnabled = loadFlag(SKEW_KEY, false);
        skewBox.checked = skewEnabled;
        skewBox.addEventListener("change", function () {
            skewEnabled = skewBox.checked;
            saveFlag(SKEW_KEY, skewEnabled);
            if (!skewEnabled) {
                cornerFrac = axisAlignedCorners(cornerFrac);
                syncCornersUi();
            }
        });
    }
    guideEnabled = loadFlag(GUIDE_KEY, true);
    syncGuideToggle();
    if (guideToggle) {
        guideToggle.addEventListener("click", function () {
            guideEnabled = !guideEnabled;
            saveFlag(GUIDE_KEY, guideEnabled);
            syncGuideToggle();
            showGuideIfLive();
        });
    }
    shutter.addEventListener("click", function () { takeShot(); });
    retakeBtn.addEventListener("click", function () {
        rawCanvas = null;
        clearReviewImage();
        showLive();
        setStatus("Retake when ready.");
    });
    keepBtn.addEventListener("click", function () { keepShot(false); });
    fullFrameBtn.addEventListener("click", function () { keepShot(true); });
    // A delayed click from Keep can land on Done after the review toolbar
    // swaps away and finish the album. Honor Done only after a real press.
    let donePressAt = 0;
    doneBtn.addEventListener("pointerdown", function () {
        donePressAt = Date.now();
    });
    doneBtn.addEventListener("click", function (ev) {
        const pressed = Date.now() - donePressAt < 1000;
        donePressAt = 0;
        if (!pressed && ev.detail !== 0) return;
        finishAlbum();
    });
    if (libraryInput) {
        libraryInput.addEventListener("change", function () {
            const files = Array.prototype.slice.call(libraryInput.files || []);
            libraryInput.value = "";
            if (!files.length) return;
            const file = files[0];
            const img = new Image();
            img.onload = function () {
                const canvas = document.createElement("canvas");
                canvas.width = img.naturalWidth;
                canvas.height = img.naturalHeight;
                canvas.getContext("2d").drawImage(img, 0, 0);
                URL.revokeObjectURL(img.src);
                takeShotFromCanvas(canvas, false);
            };
            img.src = URL.createObjectURL(file);
        });
    }

    window.addEventListener("beforeunload", function (ev) {
        if (pendingCount > 0 || uploadQueue.length || rawCanvas) {
            ev.preventDefault();
            ev.returnValue = "";
        }
    });
    window.addEventListener("pagehide", function () {
        stopCamera();
        clearReviewImage();
    });
    function onViewportChange() {
        syncCaptureFit();
        syncReviewLayout();
    }
    window.addEventListener("resize", onViewportChange);
    if (window.visualViewport) window.visualViewport.addEventListener("resize", onViewportChange);
    if (video) video.addEventListener("loadedmetadata", syncCaptureFit);
    if (stage && window.ResizeObserver) {
        new ResizeObserver(onViewportChange).observe(stage);
    }

    if (httpsLink) httpsLink.href = httpsUrl;
    if (!window.isSecureContext && httpWarn) httpWarn.hidden = false;

    syncCornersUi();
    syncCaptureFit();
    openDb().catch(function () {});
    restoreSession().then(startCamera);
})();
