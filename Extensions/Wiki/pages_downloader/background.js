// ─── Начальное состояние ──────────────────────────────────────────────────────

const INITIAL_STATE = {
  isRunning: false,
  currentIndex: 0,
  totalLinks: 0,
  pagesCount: 0,
  pagesCountTotal: 0,
  failedCount: 0,
  tabId: null,
  baseUrl: '',
  quotaExceeded: false,
  batchIndex: 0,
  globalPagesChunkIndex: 0,
  globalFailedChunkIndex: 0,
};

let backupState = { ...INITIAL_STATE };
let pagesBuffer = [];
let failedBuffer = [];
let failedHrefsSet = new Set();

// ─── Флаги состояния ─────────────────────────────────────────────────────────
let downloadInProgress = false;
let processPagesRunning = false;

// ─── Конфигурация ─────────────────────────────────────────────────────────────

const RETRY_CONFIG = {
  maxRetries: 3,
  retryDelay: 3000,
  pageLoadWait: 2500,
  pageLoadWaitMax: 20000,
  pingTimeout: 2000,
  pingRetries: 15,
  pingInterval: 500,
  extractTimeout: 30000,
  globalPageTimeout: 120000,
  saveChunkSize: 3,
  keepAliveInterval: 20000,
  storageThresholdMB: 3,
};

// ─── Keepalive ────────────────────────────────────────────────────────────────

let keepAliveTimer = null;

function startKeepAlive() {
  if (keepAliveTimer) return;
  console.log('[Wiki Exporter] Keepalive запущен');
  keepAliveTimer = setInterval(() => {
    if (!backupState.isRunning) {
      stopKeepAlive();
      return;
    }
    chrome.storage.local.get('keepalive_ping').catch(() => {});
    console.log('[Wiki Exporter] Keepalive ping, страница:', backupState.currentIndex);
  }, RETRY_CONFIG.keepAliveInterval);
}

function stopKeepAlive() {
  if (keepAliveTimer) {
    clearInterval(keepAliveTimer);
    keepAliveTimer = null;
    console.log('[Wiki Exporter] Keepalive остановлен');
  }
}

// ─── Проверка места в storage ─────────────────────────────────────────────────

function getStorageUsageBytes() {
  return new Promise(resolve => {
    chrome.storage.local.getBytesInUse(null, bytes => resolve(bytes));
  });
}

async function isStorageLow() {
  const usedBytes = await getStorageUsageBytes();
  const limitBytes = 10 * 1024 * 1024;
  const freeBytes = limitBytes - usedBytes;
  const freeMB = freeBytes / 1024 / 1024;
  console.log(
    `[Wiki Exporter] Storage: ${(usedBytes / 1024 / 1024).toFixed(2)}MB / 10MB,` +
    ` свободно: ${freeMB.toFixed(2)}MB`
  );
  return freeMB < RETRY_CONFIG.storageThresholdMB;
}

// ─── Уведомления ─────────────────────────────────────────────────────────────

function createNotification(id, title, message) {
  const iconUrl = chrome.runtime.getURL('icon.png');
  chrome.notifications.create(id, {
    type: 'basic',
    iconUrl,
    title,
    message,
    priority: 2
  }, () => {
    if (chrome.runtime.lastError) {
      console.warn('[Wiki Exporter] Уведомление:', chrome.runtime.lastError.message);
    }
  });
}

// ─── Обёртки storage с проверкой lastError ────────────────────────────────────

function setStorageItem(key, value) {
  return new Promise((resolve, reject) => {
    chrome.storage.local.set({ [key]: value }, () => {
      if (chrome.runtime.lastError) {
        reject(new Error(chrome.runtime.lastError.message));
      } else {
        resolve();
      }
    });
  });
}

function removeStorageItems(keys) {
  return new Promise((resolve) => {
    chrome.storage.local.remove(keys, () => resolve());
  });
}

// ─── Хранение состояния ───────────────────────────────────────────────────────

async function saveState() {
  try {
    await setStorageItem('backupState', { ...backupState, links: [] });
  } catch (err) {
    console.error('[Wiki Exporter] Ошибка сохранения состояния:', err.message);
  }
}

async function saveLinks(links) {
  try {
    const chunkSize = 1000;
    const totalChunks = Math.ceil(links.length / chunkSize);
    for (let i = 0; i < totalChunks; i++) {
      await setStorageItem(
        `links_chunk_${i}`,
        links.slice(i * chunkSize, (i + 1) * chunkSize)
      );
    }
    await setStorageItem('links_total_chunks', totalChunks);
    console.log(`[Wiki Exporter] Сохранено ${links.length} ссылок в ${totalChunks} чанках`);
  } catch (err) {
    console.error('[Wiki Exporter] Ошибка сохранения ссылок:', err.message);
  }
}

async function loadLinks() {
  try {
    const result = await chrome.storage.local.get('links_total_chunks');
    const totalChunks = result.links_total_chunks || 0;
    const links = [];
    for (let i = 0; i < totalChunks; i++) {
      const chunk = await chrome.storage.local.get(`links_chunk_${i}`);
      if (chunk[`links_chunk_${i}`]) links.push(...chunk[`links_chunk_${i}`]);
    }
    return links;
  } catch (err) {
    console.error('[Wiki Exporter] Ошибка загрузки ссылок:', err.message);
    return [];
  }
}

async function loadFailedHrefs() {
  failedHrefsSet = new Set();
  let i = 0;
  while (true) {
    const result = await chrome.storage.local.get(`failed_chunk_${i}`);
    if (!result[`failed_chunk_${i}`]) break;
    result[`failed_chunk_${i}`].forEach(item => {
      if (item.href) failedHrefsSet.add(item.href);
    });
    i++;
  }
  console.log('[Wiki Exporter] Загружено failed href:', failedHrefsSet.size);
}

async function loadState() {
  try {
    const result = await chrome.storage.local.get('backupState');
    if (result.backupState) {
      backupState = { ...INITIAL_STATE, ...result.backupState };

      if (backupState.globalPagesChunkIndex === undefined) {
        const all = await chrome.storage.local.get(null);
        backupState.globalPagesChunkIndex = Object.keys(all)
          .filter(k => k.startsWith('pages_chunk_')).length;
      }

      if (backupState.globalFailedChunkIndex === undefined) {
        const all = await chrome.storage.local.get(null);
        backupState.globalFailedChunkIndex = Object.keys(all)
          .filter(k => k.startsWith('failed_chunk_')).length;
      }

      if (backupState.totalLinks > 0) {
        backupState.links = await loadLinks();
        console.log('[Wiki Exporter] Ссылки восстановлены:', backupState.links.length);
      }

      await loadFailedHrefs();
      console.log('[Wiki Exporter] Состояние восстановлено');
    }
  } catch (err) {
    console.error('[Wiki Exporter] Ошибка загрузки состояния:', err);
  }
}

// ─── Чанки ────────────────────────────────────────────────────────────────────

async function savePageChunk(pages, chunkIndex) {
  try {
    await setStorageItem(`pages_chunk_${chunkIndex}`, pages);
    console.log(`[Wiki Exporter] Сохранён pages_chunk_${chunkIndex}: ${pages.length} стр.`);
  } catch (err) {
    console.error(`[Wiki Exporter] Ошибка сохранения pages чанка ${chunkIndex}:`, err.message);

    const isQuota =
      err.message.includes('QUOTA_BYTES') ||
      err.message.includes('quota') ||
      err.message.includes('QuotaExceeded') ||
      err.message.includes('exceeded');

    if (isQuota) {
      console.warn('[Wiki Exporter] Квота превышена — аварийное автоскачивание');
      await autoDownloadAndContinue();

      try {
        await setStorageItem(`pages_chunk_${chunkIndex}`, pages);
        console.log(`[Wiki Exporter] Чанк ${chunkIndex} сохранён после освобождения места`);
        backupState.batchIndex = (backupState.batchIndex ?? 0) + 1;
        backupState.pagesCount = 0;
        backupState.quotaExceeded = false;
        await saveState();
        updateBadge();
      } catch (retryErr) {
        console.error('[Wiki Exporter] Не удалось сохранить после очистки:', retryErr.message);

        backupState.isRunning = false;
        backupState.quotaExceeded = true;
        stopKeepAlive();
        await saveState();
        updateBadge();

        createNotification(
          'wikiCriticalError',
          'Wiki Backup — критическая ошибка',
          'Не удалось освободить место. Проверьте папку загрузок.'
        );

        throw new Error('QUOTA_EXCEEDED_CRITICAL');
      }
    } else {
      throw err;
    }
  }
}

async function saveFailedChunk(failed, chunkIndex) {
  try {
    await setStorageItem(`failed_chunk_${chunkIndex}`, failed);
    console.log(`[Wiki Exporter] Сохранён failed_chunk_${chunkIndex}: ${failed.length} зап.`);
  } catch (err) {
    console.error('[Wiki Exporter] Ошибка сохранения failed чанка:', err.message);
  }
}

async function loadAllPages() {
  const pages = [];
  let i = 0;
  while (true) {
    const result = await chrome.storage.local.get(`pages_chunk_${i}`);
    if (!result[`pages_chunk_${i}`]) break;
    pages.push(...result[`pages_chunk_${i}`]);
    i++;
  }
  return pages;
}

async function loadAllFailed() {
  const failed = [];
  let i = 0;
  while (true) {
    const result = await chrome.storage.local.get(`failed_chunk_${i}`);
    if (!result[`failed_chunk_${i}`]) break;
    failed.push(...result[`failed_chunk_${i}`]);
    i++;
  }
  return failed;
}

async function clearAllChunks() {
  const all = await chrome.storage.local.get(null);
  const keys = Object.keys(all).filter(k =>
    k.startsWith('pages_chunk_') ||
    k.startsWith('failed_chunk_') ||
    k.startsWith('links_chunk_') ||
    k === 'links_total_chunks'
  );
  if (keys.length > 0) {
    await removeStorageItems(keys);
    console.log('[Wiki Exporter] Очищено чанков:', keys.length);
  }
}

async function clearPageChunks() {
  const all = await chrome.storage.local.get(null);
  const keys = Object.keys(all).filter(k => k.startsWith('pages_chunk_'));
  if (keys.length > 0) {
    await removeStorageItems(keys);
    console.log('[Wiki Exporter] Очищены page чанки:', keys.length);
  }
}

async function clearFailedChunks() {
  const all = await chrome.storage.local.get(null);
  const keys = Object.keys(all).filter(k => k.startsWith('failed_chunk_'));
  if (keys.length > 0) {
    await removeStorageItems(keys);
    console.log('[Wiki Exporter] Очищены failed чанки:', keys.length);
  }
}

// ─── Автоматическое скачивание при переполнении ───────────────────────────────

let downloadQueue = Promise.resolve();

async function autoDownloadAndContinue() {
  if (downloadInProgress) {
    console.log('[Wiki Exporter] Скачивание уже выполняется — пропускаем');
    return;
  }

  downloadInProgress = true;
  updateBadge();

  return downloadQueue = downloadQueue.then(async () => {
    const batchNumber = (backupState.batchIndex ?? 0) + 1;
    console.log(`[Wiki Exporter] Автоскачивание батча ${batchNumber}`);

    try {
      const allData = await chrome.storage.local.get(null);
      const pageChunkKeys = Object.keys(allData)
        .filter(k => k.startsWith('pages_chunk_'))
        .sort((a, b) =>
          parseInt(a.replace('pages_chunk_', '')) -
          parseInt(b.replace('pages_chunk_', ''))
        );

      if (pageChunkKeys.length === 0) {
        console.warn('[Wiki Exporter] Нет данных для скачивания');
        downloadInProgress = false;
        updateBadge();
        return;
      }

      const timestamp = new Date().toISOString();
      const filename = `wiki-выгруженные-часть${batchNumber}-${timestamp.replace(/[:.]/g, '-')}.json`;

      const pages = [];
      for (const key of pageChunkKeys) {
        pages.push(...(allData[key] || []));
      }
      const pagesCount = pages.length;

      console.log(`[Wiki Exporter] Прочитано страниц: ${pagesCount}`);

      const jsonData = {
        timestamp,
        baseUrl: backupState.baseUrl,
        batch: batchNumber,
        pagesInBatch: pagesCount,
        totalPagesDownloadedSoFar: backupState.pagesCountTotal,
        pages,
      };

      const dataStr = JSON.stringify(jsonData, null, 2);
      const dataUri = 'data:application/json;charset=utf-8,' + encodeURIComponent(dataStr);

      console.log(`[Wiki Exporter] Скачиваем: ${filename}`);

      chrome.downloads.download({
        url: dataUri,
        filename,
        saveAs: false
      }, async (downloadId) => {
        if (chrome.runtime.lastError) {
          console.error('[Wiki Exporter] Ошибка скачивания:', chrome.runtime.lastError.message);
          downloadInProgress = false;
          updateBadge();
          return;
        }

        console.log('[Wiki Exporter] Скачивание начато, id:', downloadId);

        await clearPageChunks();
        backupState.pagesCount = 0;
        backupState.quotaExceeded = false;
        await saveState();
        downloadInProgress = false;
        updateBadge();
        console.log(`[Wiki Exporter] Батч ${batchNumber} завершён`);
      });

      createNotification(
        `wikiAutoDownload_${batchNumber}`,
        'Wiki Backup — партия скачана',
        `Партия ${batchNumber}: ${pagesCount} страниц сохранена.`
      );

    } catch (err) {
      console.error('[Wiki Exporter] Ошибка автоскачивания:', err.message);
      downloadInProgress = false;
      updateBadge();
    }
  });
}

// ─── Автоматическое скачивание невыгруженных страниц ─────────────────────────
async function downloadFailedAutomatically() {
  const failedData = await loadAllFailed();
  if (failedData.length === 0) return;

  const timestamp = new Date().toISOString().replace(/[:.]/g, '-');
  const filename = `wiki-не-выгруженные-${timestamp}.json`;

  const jsonData = {
    timestamp,
    baseUrl: backupState.baseUrl,
    totalFailed: failedData.length,
    failed: failedData,
  };

  const dataStr = JSON.stringify(jsonData, null, 2);
  const dataUri = 'data:application/json;charset=utf-8,' + encodeURIComponent(dataStr);

  chrome.downloads.download({
    url: dataUri,
    filename,
    saveAs: false
  }, (downloadId) => {
    if (chrome.runtime.lastError) {
      console.error('[Wiki Exporter] Ошибка скачивания failed:', chrome.runtime.lastError.message);
      return;
    }
    console.log('[Wiki Exporter] Скачивание failed начато, id:', downloadId);
    setTimeout(() => {
      clearFailedChunks();
    }, 3000);
  });

  createNotification(
    'wikiFailedDownload',
    'Wiki Backup — невыгруженные страницы',
    `Скачано ${failedData.length} невыгруженных страниц.`
  );
}

loadState();

// ─── Бейдж ────────────────────────────────────────────────────────────────────

function updateBadge() {
  if (downloadInProgress) {
    chrome.action.setBadgeText({ text: '↓' });
    chrome.action.setBadgeBackgroundColor({ color: '#ed8936' });
  } else if (backupState.isRunning) {
    if (backupState.totalLinks > 0) {
      const percent = Math.round(
        (backupState.currentIndex / backupState.totalLinks) * 100
      );
      chrome.action.setBadgeText({ text: `${percent}%` });
      chrome.action.setBadgeBackgroundColor({ color: '#4299e1' });
    } else {
      chrome.action.setBadgeText({ text: '...' });
      chrome.action.setBadgeBackgroundColor({ color: '#4299e1' });
    }
  } else if (
    backupState.totalLinks > 0 &&
    backupState.currentIndex === backupState.totalLinks
  ) {
    chrome.action.setBadgeText({ text: '✓' });
    chrome.action.setBadgeBackgroundColor({ color: '#38b2ac' });
  } else if (backupState.quotaExceeded) {
    chrome.action.setBadgeText({ text: '!' });
    chrome.action.setBadgeBackgroundColor({ color: '#e53e3e' });
  } else {
    chrome.action.setBadgeText({ text: '' });
  }
}

// ─── Обработчик сообщений ─────────────────────────────────────────────────────

chrome.runtime.onMessage.addListener((request, sender, sendResponse) => {
  console.log('[Wiki Exporter] Сообщение:', request.action);

  if (request.action === 'getState') {
    chrome.storage.local.get('backupState').then(result => {
      if (result.backupState) {
        const savedLinks = backupState.links;
        backupState = { ...INITIAL_STATE, ...result.backupState };
        if (savedLinks?.length > 0) backupState.links = savedLinks;
      }
      sendResponse(backupState);
    }).catch(() => sendResponse(backupState));
    return true;
  }

  if (request.action === 'startBackup') {
    startBackup(request.tabId, request.baseUrl);
    sendResponse({ success: true });
    return true;
  }

  if (request.action === 'linksCollected') {
    console.log('[Wiki Exporter] Получено ссылок:', request.links?.length);

    backupState.links = request.links;
    backupState.totalLinks = request.links.length;
    backupState.isRunning = true;
    backupState.pagesCount = 0;
    backupState.pagesCountTotal = 0;
    backupState.failedCount = 0;
    backupState.quotaExceeded = false;
    backupState.batchIndex = 0;
    backupState.globalPagesChunkIndex = 0;
    backupState.globalFailedChunkIndex = 0;
    downloadInProgress = false;
    processPagesRunning = false;

    Promise.all([saveState(), saveLinks(request.links)]).then(() => {
      updateBadge();
      startKeepAlive();
      processPages().catch(err => {
        console.error('[Wiki Exporter] Критическая ошибка processPages:', err);
        if (!backupState.quotaExceeded) {
          backupState.isRunning = false;
          stopKeepAlive();
          saveState();
          updateBadge();
        }
      });
    });

    sendResponse({ success: true });
    return true;
  }

  if (request.action === 'clearChunksAfterDownload') {
    const doWork = async () => {
      if (request.chunkType === 'pages') {
        await clearPageChunks();
      } else if (request.chunkType === 'failed') {
        if (backupState.currentIndex >= backupState.totalLinks && !backupState.isRunning) {
          await clearFailedChunks();
          failedHrefsSet = new Set();
        } else {
          console.log('[Wiki Exporter] Failed чанки не удаляем — выгрузка ещё идёт');
        }
      }
    };
    doWork()
      .then(() => sendResponse({ success: true }))
      .catch(() => sendResponse({ success: false }));
    return true;
  }

  if (request.action === 'getDownloadData') {
    Promise.all([loadAllPages(), loadAllFailed()]).then(([pages, failed]) => {
      sendResponse({ pages, failed, baseUrl: backupState.baseUrl });
    }).catch(err => {
      console.error('[Wiki Exporter] Ошибка сборки данных:', err);
      sendResponse({ pages: [], failed: [], baseUrl: backupState.baseUrl });
    });
    return true;
  }

  if (request.action === 'getChunkInfo') {
    chrome.storage.local.get(null).then(allData => {
      const pageChunks = Object.keys(allData)
        .filter(k => k.startsWith('pages_chunk_'))
        .sort((a, b) =>
          parseInt(a.replace('pages_chunk_', '')) -
          parseInt(b.replace('pages_chunk_', ''))
        );
      const failedChunks = Object.keys(allData)
        .filter(k => k.startsWith('failed_chunk_'))
        .sort((a, b) =>
          parseInt(a.replace('failed_chunk_', '')) -
          parseInt(b.replace('failed_chunk_', ''))
        );
      sendResponse({
        pageChunks,
        failedChunks,
        baseUrl: backupState.baseUrl,
        pagesCount: backupState.pagesCount,
        failedCount: backupState.failedCount,
      });
    });
    return true;
  }

  if (request.action === 'getChunk') {
    chrome.storage.local.get(request.key).then(result => {
      sendResponse({ data: result[request.key] || [] });
    }).catch(() => sendResponse({ data: [] }));
    return true;
  }

  if (request.action === 'resumeIfNeeded') {
    if (processPagesRunning) {
      console.log('[Wiki Exporter] processPages уже выполняется — пропускаем resumeIfNeeded');
      sendResponse({ resumed: false, alreadyRunning: true });
      return true;
    }
    if (backupState.isRunning && backupState.currentIndex < backupState.totalLinks) {
      console.log('[Wiki Exporter] Возобновляем с индекса:', backupState.currentIndex);
      startKeepAlive();
      processPages();
      sendResponse({ resumed: true });
    } else {
      sendResponse({ resumed: false });
    }
    return true;
  }

  return true;
});

// ─── Запуск ───────────────────────────────────────────────────────────────────

async function startBackup(tabId, baseUrl) {
  console.log('[Wiki Exporter] startBackup, tabId:', tabId, 'baseUrl:', baseUrl);

  try {
    const url = new URL(baseUrl);
    if (!url.hostname.includes('wiki.yandex.ru')) {
      console.error('[Wiki Exporter] Некорректный baseUrl:', baseUrl);
      return;
    }
  } catch (err) {
    console.error('[Wiki Exporter] baseUrl не валиден:', baseUrl);
    return;
  }

  stopKeepAlive();
  await clearAllChunks();
  failedHrefsSet = new Set();
  downloadInProgress = false;
  processPagesRunning = false;

  backupState = {
    ...INITIAL_STATE,
    isRunning: true,
    tabId,
    baseUrl: baseUrl.replace(/\/$/, ''),
    links: [],
  };

  pagesBuffer = [];
  failedBuffer = [];

  await saveState();
  updateBadge();

  try {
    await injectContentScript(tabId);
    const isReady = await waitForContentScript(tabId);
    if (!isReady) throw new Error('Content script не инициализирован');
    await chrome.tabs.sendMessage(tabId, { action: 'getLinks' });
  } catch (error) {
    console.error('[Wiki Exporter] Ошибка запуска:', error.message);
    backupState.isRunning = false;
    await saveState();
    updateBadge();
  }
}

// ─── Построение URL ───────────────────────────────────────────────────────────

function buildFullUrl(baseUrl, link) {
  try {
    if (link.startsWith('http')) {
      const url = new URL(link);
      if (url.hostname.includes('wiki.yandex.ru')) return url.href;
      return null;
    }
    const base = baseUrl.replace(/\/$/, '');
    const path = link.startsWith('/') ? link : '/' + link;
    const url = new URL(base + path);
    if (!url.hostname.includes('wiki.yandex.ru')) return null;
    return url.href;
  } catch (err) {
    console.error('[Wiki Exporter] Ошибка buildFullUrl:', err.message);
    return null;
  }
}

// ─── Глобальный таймаут ───────────────────────────────────────────────────────

function withTimeout(promise, ms, label) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`Таймаут ${ms}мс: ${label}`)), ms);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

// ─── Обработка всех страниц ───────────────────────────────────────────────────

async function processPages() {
  if (processPagesRunning) return;
  processPagesRunning = true;
  console.log('[Wiki Exporter] processPages начат с индекса:', backupState.currentIndex);

  let pagesChunkIndex = backupState.globalPagesChunkIndex;
  let failedChunkIndex = backupState.globalFailedChunkIndex;
  let lastProcessedIndex = -1;
  let autoDownloadTriggered = false;
  let retryCounts = {};
  const MAX_RETRIES_PER_INDEX = 3;

  pagesBuffer = [];
  failedBuffer = [];

  try {
    while (backupState.currentIndex < backupState.totalLinks) {
      // Защита от зацикливания с повторными попытками
      if (backupState.currentIndex === lastProcessedIndex) {
        const retries = (retryCounts[backupState.currentIndex] || 0) + 1;
        retryCounts[backupState.currentIndex] = retries;
        if (retries > MAX_RETRIES_PER_INDEX) {
          console.warn('[Wiki Exporter] Превышено число попыток для индекса', backupState.currentIndex, '— пропускаем в failed');
          const link = backupState.links[backupState.currentIndex];
          if (link && !failedHrefsSet.has(link)) {
            failedBuffer.push({ href: link, title: link, reason: 'Зацикливание' });
            failedHrefsSet.add(link);
            backupState.failedCount++;
          }
          backupState.currentIndex++;
          await saveState();
          continue;
        }
        console.warn('[Wiki Exporter] Зацикливание на индексе', backupState.currentIndex, '— повторная попытка', retries);
        await sleep(500);
        continue;
      }
      lastProcessedIndex = backupState.currentIndex;
      retryCounts = {}; // сбрасываем счётчик для нового индекса

      const link = backupState.links[backupState.currentIndex];
      if (!link) {
        backupState.currentIndex++;
        await saveState();
        continue;
      }

      const fullUrl = buildFullUrl(backupState.baseUrl, link);
      if (!fullUrl) {
        if (!failedHrefsSet.has(link)) {
          failedBuffer.push({ href: link, title: link, reason: 'Невалидный URL' });
          failedHrefsSet.add(link);
          backupState.failedCount++;
        }
      } else {
        console.log(`[${backupState.currentIndex + 1}/${backupState.totalLinks}] ${fullUrl}`);
        const pageData = await withTimeout(
          processPageWithRetry(fullUrl, backupState.tabId),
          RETRY_CONFIG.globalPageTimeout, fullUrl
        ).catch(err => ({
          failed: true, title: 'Без названия', reason: `Таймаут: ${err.message}`
        }));

        if (pageData.failed) {
          if (!failedHrefsSet.has(fullUrl)) {
            failedBuffer.push({ href: fullUrl, title: pageData.title || link, reason: pageData.reason || 'Неизвестная ошибка' });
            failedHrefsSet.add(fullUrl);
            backupState.failedCount++;
          }
        } else {
          pagesBuffer.push(pageData);
          backupState.pagesCount++;
          backupState.pagesCountTotal++;
        }
      }

      backupState.currentIndex++;
      await saveState();

      // ── Проверка storage после каждой страницы (с защитой от дублирования) ──
      const storageLow = await isStorageLow();
      if (storageLow && pagesBuffer.length > 0 && !autoDownloadTriggered) {
        console.warn('[Wiki Exporter] Место заканчивается — экстренное автоскачивание');
        autoDownloadTriggered = true;
        await savePageChunk([...pagesBuffer], pagesChunkIndex);
        pagesChunkIndex++;
        backupState.globalPagesChunkIndex = pagesChunkIndex;
        pagesBuffer = [];
        await autoDownloadAndContinue();
        await sleep(100);
        backupState.batchIndex = (backupState.batchIndex ?? 0) + 1;
        backupState.pagesCount = 0;
        backupState.quotaExceeded = false;
        await saveState();
      } else if (!storageLow) {
        autoDownloadTriggered = false;
      }

      // ── Проверка при заполнении буфера ──────────────────────────────────
      if (pagesBuffer.length >= RETRY_CONFIG.saveChunkSize) {
        console.log(`[Wiki Exporter] Буфер заполнен (${pagesBuffer.length}), сохраняем...`);
        const low = await isStorageLow();

        if (low) {
          console.warn('[Wiki Exporter] Место заканчивается — автоскачивание');
          await autoDownloadAndContinue();
          await sleep(100);
          autoDownloadTriggered = true;
          backupState.batchIndex = (backupState.batchIndex ?? 0) + 1;
          backupState.pagesCount = 0;
          backupState.quotaExceeded = false;
        }

        try {
          await savePageChunk([...pagesBuffer], pagesChunkIndex);
          pagesChunkIndex++;
          backupState.globalPagesChunkIndex = pagesChunkIndex;
          pagesBuffer = [];
          await saveState();
        } catch (err) {
          if (err.message === 'QUOTA_EXCEEDED_CRITICAL') return;
          console.error('[Wiki Exporter] Ошибка сохранения чанка:', err.message);
        }
      }

      if (failedBuffer.length >= RETRY_CONFIG.saveChunkSize) {
        await saveFailedChunk([...failedBuffer], failedChunkIndex);
        failedChunkIndex++;
        backupState.globalFailedChunkIndex = failedChunkIndex;
        failedBuffer = [];
        await saveState();
      }

      updateBadge();
    }

    // ── Сохранение последнего неполного буфера страниц ─────────────────────
    if (pagesBuffer.length > 0) {
      await savePageChunk([...pagesBuffer], pagesChunkIndex);
      pagesChunkIndex++;
      backupState.globalPagesChunkIndex = pagesChunkIndex;
      pagesBuffer = [];
    }

    // ── Скачиваем последнюю партию, если есть нескачанные чанки ────────────
    const remainingData = await chrome.storage.local.get(null);
    const hasPageChunks = Object.keys(remainingData).some(k => k.startsWith('pages_chunk_'));
    if (hasPageChunks) {
      console.log('[Wiki Exporter] Скачиваем последнюю партию');
      await downloadQueue;
      if (!downloadInProgress) {
        await autoDownloadAndContinue();
        await sleep(100);
        backupState.batchIndex = (backupState.batchIndex ?? 0) + 1;
        backupState.pagesCount = 0;
        await saveState();
      }
    }

    // ── Автоматическое скачивание невыгруженных страниц ─────────────────────
    if (failedBuffer.length > 0) {
      await saveFailedChunk([...failedBuffer], failedChunkIndex);
      failedChunkIndex++;
      backupState.globalFailedChunkIndex = failedChunkIndex;
      failedBuffer = [];
    }
    await downloadFailedAutomatically();

    backupState.isRunning = false;
    stopKeepAlive();
    await saveState();
    updateBadge();

    console.log('[Wiki Exporter] Завершено. Выгружено:', backupState.pagesCountTotal);

    createNotification(
      'wikiBackupDone',
      'Wiki Backup завершён',
      `Выгружено: ${backupState.pagesCountTotal} | Не выгружено: ${backupState.failedCount}`
    );

  } catch (err) {
    console.error('[Wiki Exporter] Критическая ошибка в processPages:', err);
    backupState.isRunning = false;
    stopKeepAlive();
    await saveState();
    updateBadge();
  } finally {
    processPagesRunning = false;
    console.log('[Wiki Exporter] processPages завершён');
  }
}

// ─── Обработка одной страницы с retry ────────────────────────────────────────

async function processPageWithRetry(url, tabId) {
  for (let attempt = 1; attempt <= RETRY_CONFIG.maxRetries; attempt++) {
    try {
      console.log(`[Wiki Exporter] Попытка ${attempt}/${RETRY_CONFIG.maxRetries}: ${url}`);

      await navigateTab(tabId, url);
      await waitForPageLoad(tabId);
      await injectIfNeeded(tabId);

      const isReady = await waitForContentScript(tabId);
      if (!isReady) {
        if (attempt < RETRY_CONFIG.maxRetries) {
          await sleep(RETRY_CONFIG.retryDelay);
          continue;
        }
        return { failed: true, title: 'Без названия', reason: 'Content script не готов' };
      }

      const pageData = await sendMessageToTab(
        tabId,
        { action: 'extractPageData', url },
        RETRY_CONFIG.extractTimeout
      );

      if (!pageData) throw new Error('Пустой ответ');

      if (
        pageData.failed &&
        pageData.reason === 'Не удалось загрузить страницу' &&
        attempt < RETRY_CONFIG.maxRetries
      ) {
        await sleep(RETRY_CONFIG.retryDelay);
        continue;
      }

      return pageData;

    } catch (error) {
      console.error(`[Wiki Exporter] Попытка ${attempt} ошибка:`, error.message);
      if (attempt < RETRY_CONFIG.maxRetries) {
        await sleep(RETRY_CONFIG.retryDelay);
      } else {
        return { failed: true, title: 'Без названия', reason: `Ошибка: ${error.message}` };
      }
    }
  }

  return { failed: true, title: 'Без названия', reason: 'Неизвестная ошибка' };
}

// ─── Инъекция ─────────────────────────────────────────────────────────────────

async function injectIfNeeded(tabId) {
  await sleep(500);
  try {
    const r = await sendMessageToTab(tabId, { action: 'ping' }, 2000);
    if (r?.alive) return;
  } catch {}
  await chrome.scripting.executeScript({ target: { tabId }, files: ['content.js'] });
  await sleep(500);
}

async function injectContentScript(tabId) {
  try {
    const r = await sendMessageToTab(tabId, { action: 'ping' }, 1000).catch(() => null);
    if (r?.alive) return;
  } catch {}
  await chrome.scripting.executeScript({ target: { tabId }, files: ['content.js'] });
  await sleep(300);
}

// ─── Навигация ────────────────────────────────────────────────────────────────

function navigateTab(tabId, url) {
  return new Promise((resolve, reject) => {
    chrome.tabs.update(tabId, { url }, () => {
      if (chrome.runtime.lastError) {
        reject(new Error(chrome.runtime.lastError.message));
      } else {
        resolve();
      }
    });
  });
}

// ─── Ожидание загрузки вкладки ────────────────────────────────────────────────

function waitForPageLoad(tabId) {
  return new Promise((resolve) => {
    let resolved = false;

    const hardTimeout = setTimeout(() => {
      if (resolved) return;
      resolved = true;
      chrome.tabs.onUpdated.removeListener(listener);
      resolve();
    }, RETRY_CONFIG.pageLoadWaitMax);

    function listener(updatedTabId, changeInfo) {
      if (updatedTabId !== tabId) return;
      if (changeInfo.status === 'complete') {
        if (resolved) return;
        resolved = true;
        clearTimeout(hardTimeout);
        chrome.tabs.onUpdated.removeListener(listener);
        setTimeout(resolve, RETRY_CONFIG.pageLoadWait);
      }
    }

    chrome.tabs.onUpdated.addListener(listener);
  });
}

// ─── Ping ─────────────────────────────────────────────────────────────────────

async function waitForContentScript(tabId) {
  for (let i = 0; i < RETRY_CONFIG.pingRetries; i++) {
    try {
      const r = await sendMessageToTab(tabId, { action: 'ping' }, RETRY_CONFIG.pingTimeout);
      if (r?.alive) return true;
    } catch {}
    await sleep(RETRY_CONFIG.pingInterval);
  }
  return false;
}

// ─── Отправка сообщения ───────────────────────────────────────────────────────

function sendMessageToTab(tabId, message, timeout = RETRY_CONFIG.pingTimeout) {
  return new Promise((resolve, reject) => {
    let settled = false;

    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      reject(new Error(`Таймаут ${timeout}мс для "${message.action}"`));
    }, timeout);

    chrome.tabs.sendMessage(tabId, message, (response) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (chrome.runtime.lastError) {
        reject(new Error(chrome.runtime.lastError.message));
        return;
      }
      resolve(response);
    });
  });
}

// ─── Утилиты ──────────────────────────────────────────────────────────────────

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

// ─── Инициализация ────────────────────────────────────────────────────────────

chrome.runtime.onInstalled.addListener(() => {
  chrome.action.setBadgeText({ text: '' });
  chrome.storage.local.clear();
});
