let updateInterval = null;

document.addEventListener('DOMContentLoaded', async () => {
  updateStatus();
  updateInterval = setInterval(updateStatus, 1000);
});

window.addEventListener('unload', () => {
  if (updateInterval) clearInterval(updateInterval);
});

async function updateStatus() {
  const state = await chrome.runtime.sendMessage({ action: 'getState' });

  const button = document.getElementById('startBackup');
  const statusDiv = document.getElementById('status');
  const progressDiv = document.querySelector('.progress');

  if (state.quotaExceeded) {
    button.disabled = false;
    button.innerHTML = '<span class="icon">🚀</span> Начать заново';
    progressDiv.style.display = 'block';
    updateProgress(state.currentIndex, state.totalLinks);

    statusDiv.className = 'error';
    statusDiv.innerHTML = `
      ❌ <strong>Критическая ошибка!</strong><br><br>
      Недостаточно места даже после автоочистки.<br>
      Проверьте папку загрузок — часть файлов уже сохранена.<br><br>
      Выгружено: <strong>${state.pagesCountTotal}</strong><br>
      Не выгружено: <strong>${state.failedCount}</strong><br>
      Прогресс: <strong>${state.currentIndex}</strong>
      из <strong>${state.totalLinks}</strong>
    `;
    return;
  }

  if (state.isRunning) {
    button.disabled = true;
    button.innerHTML = '<span class="icon">⏸️</span> Выгрузка выполняется...';
    progressDiv.style.display = 'block';

    if (state.totalLinks > 0) {
      updateProgress(state.currentIndex, state.totalLinks);
      statusDiv.className = 'info';
      statusDiv.innerHTML = `
        Обрабатываем страницы:<br>
        <strong>${state.currentIndex} / ${state.totalLinks}</strong>
        ${state.batchIndex > 0
          ? `<br><small>Партий скачано: ${state.batchIndex}</small>`
          : ''
        }
      `;
    } else {
      statusDiv.className = 'info';
      statusDiv.innerHTML = '🔄 Раскрываем разделы и собираем ссылки...';
    }

  } else if (state.totalLinks > 0 && state.currentIndex === state.totalLinks) {
    button.disabled = false;
    button.innerHTML = '<span class="icon">🚀</span> Начать выгрузку';
    progressDiv.style.display = 'block';

    const totalPages = state.pagesCountTotal ?? 0;
    const failedCount = state.failedCount ?? 0;
    const batchIndex = state.batchIndex ?? 0;

    updateProgress(state.totalLinks, state.totalLinks);

    statusDiv.className = 'success';
    statusDiv.innerHTML = `
      ✅ <strong>Выгрузка завершена!</strong><br><br>
      📄 Всего выгружено: <strong>${totalPages}</strong><br>
      ⚠️ Не выгружено (всего): <strong>${failedCount}</strong><br>
      ${batchIndex > 0
        ? `📦 Всего партий скачано: <strong>${batchIndex}</strong>`
        : ''
      }
    `;

  } else {
    button.disabled = false;
    button.innerHTML = '<span class="icon">🚀</span> Начать выгрузку';
    if (state.totalLinks === 0) {
      progressDiv.style.display = 'none';
    }
  }
}

document.getElementById('startBackup').addEventListener('click', async () => {
  const [tab] = await chrome.tabs.query({ active: true, currentWindow: true });

  if (!tab.url.includes('wiki.yandex.ru')) {
    alert('Откройте страницу Wiki');
    return;
  }

  const baseUrl = new URL(tab.url).origin;

  await chrome.runtime.sendMessage({
    action: 'startBackup',
    tabId: tab.id,
    baseUrl: baseUrl
  });

  updateStatus();
});

function updateProgress(current, total) {
  const percent = Math.round((current / total) * 100);
  document.getElementById('progressFill').style.width = percent + '%';
  document.getElementById('progressText').textContent =
    `${current} / ${total} (${percent}%)`;
}
