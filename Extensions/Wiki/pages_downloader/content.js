// ─── Константы ────────────────────────────────────────────────────────────────

const CONFIG = {
  scrollDelay: 400,
  expandDelay: 200,
  expandRoundDelay: 700,
  loaderClickDelay: 1500,
  maxScrollIterations: 5000,  
  maxExpandRounds: 500,       
  maxLoaderClicks: 2000,      
  apiTimeout: 10000,
  pageLoadTimeout: 15000,
  pageLoadCheckInterval: 200,
  pageReadyDelay: 500,
  defaultScrollStep: 32,

  // После скольких итераций без новых ссылок считаем сбор завершённым
  stableIterationsLimit: 1,
};

// ─── Флаг готовности ──────────────────────────────────────────────────────────

chrome.runtime.sendMessage({ action: 'contentScriptReady' }).catch(() => {});

// ─── Обработчик сообщений ─────────────────────────────────────────────────────

chrome.runtime.onMessage.addListener((request, sender, sendResponse) => {
  if (request.action === 'ping') {
    sendResponse({ alive: true });
    return true;
  }

  if (request.action === 'getLinks') {
    collectAllLinksRecursively()
      .then((links) => {
        chrome.runtime.sendMessage({ action: 'linksCollected', links });
        sendResponse({ success: true, count: links.length });
      })
      .catch(err => {
        console.error('[Wiki Exporter] Ошибка сбора ссылок:', err);
        sendResponse({ success: false, error: err.message });
      });
    return true;
  }

  if (request.action === 'extractPageData') {
    waitForPageReady()
      .then(() => {
        const pageData = extractPageData(request.url);
        sendResponse(pageData);
      })
      .catch(err => {
        console.error('[Wiki Exporter] Ошибка извлечения данных:', err);
        sendResponse({
          failed: true,
          title: 'Без названия',
          reason: `Ошибка загрузки: ${err.message}`,
        });
      });
    return true;
  }

  return true;
});

// ─── Ожидание готовности страницы ─────────────────────────────────────────────

async function waitForPageReady() {
  const startTime = Date.now();

  while (Date.now() - startTime < CONFIG.pageLoadTimeout) {
    const state = getPageState();
    if (state === 'ready' || state === 'error') {
      await sleep(CONFIG.pageReadyDelay);
      return;
    }
    await sleep(CONFIG.pageLoadCheckInterval);
  }

  console.warn('[Wiki Exporter] Таймаут ожидания загрузки страницы');
}

function getPageState() {
  if (document.readyState === 'loading') return 'loading';

  const loaders = document.querySelectorAll([
    '.PageLoader', '.Spin', '.Spin2',
    '[class*="spin_progress"]',
    '[class*="Loader_loading"]',
    '.wiki-loader',
    '[class*="skeleton"]',
    '[class*="Skeleton"]',
  ].join(','));

  const hasActiveLoader = Array.from(loaders).some(el => {
    const rect = el.getBoundingClientRect();
    return rect.width > 0 && rect.height > 0;
  });

  if (hasActiveLoader) return 'loading';

  if (document.querySelector('.WikiPage-Content .PageError')) return 'error';
  if (document.querySelector('.AccessRequest')) return 'error';
  if (document.querySelector('.PageDoc-Main')) return 'ready';
  if (document.querySelector('.ClusterHomePage')) return 'ready';
  if (document.querySelector('.TransformedHtml')) return 'ready';
  if (document.querySelector('.WikiFormatter')) return 'ready';

  return 'loading';
}

// ─── Точка входа сбора ссылок ─────────────────────────────────────────────────

async function collectAllLinksRecursively() {
  const allLinks = new Set();

  const domLinks = await collectLinksFromDOM();
  domLinks.forEach(link => allLinks.add(link));

  console.log(`[Wiki Exporter] Итого уникальных ссылок: ${allLinks.size}`);
  return Array.from(allLinks).sort();
}

// ─── DOM-метод ────────────────────────────────────────────────────────────────

async function collectLinksFromDOM() {
  const allLinks = new Set();
  const scrollable = document.querySelector('.NavigationTreeScrollable');

  if (!scrollable) {
    console.warn('[Wiki Exporter] .NavigationTreeScrollable не найден');
    collectAllDOMLinks(allLinks);
    return Array.from(allLinks);
  }

  const originalScrollTop = scrollable.scrollTop;

  scrollable.scrollTop = 0;
  await sleep(500);

  // Проход 1: сверху вниз
  console.log('[Wiki Exporter] Проход 1: сверху вниз...');
  await scrollAndCollect(scrollable, allLinks);

  // Проход 2: снова сверху — раскрываем всё что появилось
  console.log('[Wiki Exporter] Проход 2: повторное раскрытие сверху...');
  scrollable.scrollTop = 0;
  await sleep(500);
  const scrollStep = getScrollStep(scrollable);
  await expandAndLoadAll(scrollable, allLinks, scrollStep);

  // Проход 3: снизу вверх
  console.log('[Wiki Exporter] Проход 3: снизу вверх...');
  await scrollBottomToTop(scrollable, allLinks, scrollStep);

  scrollable.scrollTop = originalScrollTop;

  console.log(`[Wiki Exporter] DOM сбор завершён: ${allLinks.size} ссылок`);
  return Array.from(allLinks);
}

// ─── Полное раскрытие всего дерева ───────────────────────────────────────────

async function expandAndLoadAll(scrollable, allLinks, scrollStep) {
  let lastCount = 0;
  let stableIterations = 0;

  while (stableIterations < CONFIG.stableIterationsLimit) {
    // Раскрываем все видимые стрелки
    await expandAllVisibleSections();

    // Кликаем все кнопки "Показать ещё"
    const clicked = await clickAllLoaderButtons(scrollable);

    // Собираем ссылки
    collectAllDOMLinks(allLinks);

    console.log(`[Wiki Exporter] Ссылок собрано: ${allLinks.size}, кликов "Показать ещё": ${clicked}`);

    if (allLinks.size === lastCount && clicked === 0) {
      stableIterations++;
    } else {
      stableIterations = 0;
      lastCount = allLinks.size;
    }

    // Прокручиваем немного чтобы виртуальный список подгрузил новые элементы
    await scrollSlowly(scrollable, scrollStep);
  }
}

// ─── Медленный скролл для подгрузки виртуального списка ──────────────────────

async function scrollSlowly(scrollable, scrollStep) {
  const startTop = scrollable.scrollTop;
  const endTop = scrollable.scrollHeight;

  let current = startTop;

  while (current < endTop) {
    current += scrollStep;
    scrollable.scrollTop = current;
    await sleep(100); // Короткая пауза для рендера

    if (scrollable.scrollTop === current - scrollStep) break; // Достигли конца
  }

  // Возвращаемся наверх
  scrollable.scrollTop = 0;
  await sleep(300);
}

// ─── Скролл сверху вниз ───────────────────────────────────────────────────────

async function scrollAndCollect(scrollable, allLinks) {
  let iteration = 0;
  let lastCount = 0;
  let stableIterations = 0;

  scrollable.scrollTop = 0;
  await sleep(300);

  const scrollStep = getScrollStep(scrollable);
  console.log(`[Wiki Exporter] Шаг скролла: ${scrollStep}px`);

  while (iteration < CONFIG.maxScrollIterations) {
    iteration++;

    await expandAllVisibleSections();
    const loadMoreClicked = await clickAllLoaderButtons(scrollable);

    if (loadMoreClicked > 0) {
      await expandAllVisibleSections();
    }

    collectAllDOMLinks(allLinks);

    // Логируем прогресс каждые 50 итераций
    if (iteration % 50 === 0) {
      console.log(`[Wiki Exporter] Итерация ${iteration}, ссылок: ${allLinks.size}`);
    }

    // Проверяем стабилизацию
    if (allLinks.size === lastCount) {
      stableIterations++;
    } else {
      stableIterations = 0;
      lastCount = allLinks.size;
    }

    const oldScrollTop = scrollable.scrollTop;
    scrollable.scrollTop += scrollStep;
    await sleep(CONFIG.scrollDelay);

    if (scrollable.scrollTop === oldScrollTop) {
      console.log(`[Wiki Exporter] Конец скролла ↓ итерация ${iteration}, ссылок: ${allLinks.size}`);
      await expandAllVisibleSections();
      await clickAllLoaderButtons(scrollable);
      await expandAllVisibleSections();
      collectAllDOMLinks(allLinks);
      break;
    }
  }

  if (iteration >= CONFIG.maxScrollIterations) {
    console.warn('[Wiki Exporter] Достигнут лимит итераций скролла');
  }
}

// ─── Скролл снизу вверх ───────────────────────────────────────────────────────

async function scrollBottomToTop(scrollable, allLinks, scrollStep) {
  scrollable.scrollTop = scrollable.scrollHeight;
  await sleep(500);

  while (true) {
    await expandAllVisibleSections();
    await clickAllLoaderButtons(scrollable);
    collectAllDOMLinks(allLinks);

    const oldScrollTop = scrollable.scrollTop;
    scrollable.scrollTop -= scrollStep;
    await sleep(CONFIG.scrollDelay);

    if (scrollable.scrollTop === oldScrollTop || scrollable.scrollTop <= 0) {
      await expandAllVisibleSections();
      collectAllDOMLinks(allLinks);
      break;
    }
  }
}

// ─── Вычисление шага скролла ──────────────────────────────────────────────────

function getScrollStep(scrollable) {
  try {
    const items = scrollable.querySelectorAll('.NavigationTree-Item');

    if (items.length >= 2) {
      const tops = Array.from(items)
        .map(el => parseInt(el.style.top))
        .filter(n => !isNaN(n))
        .sort((a, b) => a - b);

      if (tops.length >= 2) {
        const steps = [];
        for (let i = 1; i < Math.min(tops.length, 10); i++) {
          const step = tops[i] - tops[i - 1];
          if (step > 0) steps.push(step);
        }

        if (steps.length > 0) {
          const minStep = Math.min(...steps);
          console.log(`[Wiki Exporter] Шаг скролла из top: ${minStep}px`);
          return minStep;
        }
      }
    }

    if (items.length > 0) {
      const height = parseInt(items[0].style.height);
      if (height > 0) return height;
    }

    if (items.length > 0) {
      const rect = items[0].getBoundingClientRect();
      if (rect.height > 0) return rect.height;
    }

  } catch (err) {
    console.warn('[Wiki Exporter] Ошибка вычисления шага:', err.message);
  }

  return CONFIG.defaultScrollStep;
}

// ─── Раскрытие секций (SVG-safe) ──────────────────────────────────────────────

async function expandAllVisibleSections() {
  let round = 0;

  while (round < CONFIG.maxExpandRounds) {
    round++;

    const closedArrows = getClosedArrows();
    if (closedArrows.length === 0) break;

    console.log(`[Wiki Exporter] Раунд ${round}: закрытых стрелок: ${closedArrows.length}`);

    let expandedThisRound = 0;

    for (const arrow of closedArrows) {
      if (!document.body.contains(arrow)) continue;
      if (!isArrowClosed(arrow)) continue;

      const clickTarget = findHtmlParent(arrow);
      if (!clickTarget) continue;

      try {
        clickTarget.scrollIntoView({ block: 'nearest', behavior: 'instant' });
        clickTarget.click();
        expandedThisRound++;
        await sleep(CONFIG.expandDelay);
      } catch (err) {
        console.warn('[Wiki Exporter] Ошибка клика:', err.message);
      }
    }

    if (expandedThisRound === 0) break;
    await sleep(CONFIG.expandRoundDelay);
  }
}

function getClosedArrows() {
  const htmlArrows = Array.from(
    document.querySelectorAll('.NavigationTree-ItemIconArrow_closed')
  ).filter(el => !(el instanceof SVGElement));

  const svgArrows = Array.from(
    document.querySelectorAll('svg')
  ).filter(el => getSvgClass(el).includes('NavigationTree-ItemIconArrow_closed'));

  const allByQuery = Array.from(
    document.querySelectorAll('[class*="NavigationTree-ItemIconArrow_closed"]')
  );

  const all = new Set([...htmlArrows, ...svgArrows, ...allByQuery]);
  return Array.from(all).filter(el => document.body.contains(el));
}

function getSvgClass(el) {
  if (!el) return '';
  if (el.className && typeof el.className === 'object' && 'baseVal' in el.className) {
    return el.className.baseVal || '';
  }
  if (typeof el.className === 'string') return el.className;
  return el.getAttribute('class') || '';
}

function isArrowClosed(el) {
  const cls = getSvgClass(el);
  if (cls) return cls.includes('NavigationTree-ItemIconArrow_closed');
  return (el.getAttribute('class') || '').includes('NavigationTree-ItemIconArrow_closed');
}

function findHtmlParent(el) {
  let current = el;

  while (current && current instanceof SVGElement) {
    current = current.parentElement;
  }

  if (!current || !(current instanceof HTMLElement)) return null;

  if (current.classList?.contains('NavigationTree-ItemIcon')) return current;

  const iconContainer = current.closest('.NavigationTree-ItemIcon');
  if (iconContainer instanceof HTMLElement) return iconContainer;

  return current;
}

// ─── Кнопки "Показать ещё" ────────────────────────────────────────────────────

async function clickAllLoaderButtons(scrollable) {
  let totalClicked = 0;
  let loaderClickCount = 0;

  while (loaderClickCount < CONFIG.maxLoaderClicks) {
    const loaderItems = findLoaderButtons();
    if (loaderItems.length === 0) break;

    let clickedThisRound = 0;

    for (const loader of loaderItems) {
      if (!document.body.contains(loader)) continue;

      loader.scrollIntoView({ block: 'center', behavior: 'instant' });
      await sleep(100);

      const clickTarget = findLoaderClickTarget(loader);
      if (!clickTarget) continue;

      console.log('[Wiki Exporter] Клик "Показать ещё"');
      clickTarget.click();
      clickedThisRound++;
      loaderClickCount++;

      await sleep(CONFIG.loaderClickDelay);
    }

    if (clickedThisRound === 0) break;
    totalClicked += clickedThisRound;
    await sleep(500);
  }

  if (totalClicked > 0) {
    console.log(`[Wiki Exporter] Кликнуто "Показать ещё": ${totalClicked} раз`);
  }

  return totalClicked;
}

function findLoaderButtons() {
  const byClass = Array.from(
    document.querySelectorAll('.NavigationTree-Item_loader')
  );
  const byTitle = Array.from(
    document.querySelectorAll('[title="Показать ещё"]')
  );
  const byText = Array.from(
    document.querySelectorAll('.NavigationTree-ItemTitle')
  )
    .filter(el => el.textContent.trim() === 'Показать ещё')
    .map(el => el.closest('.NavigationTree-Item') || el);

  const all = new Set([...byClass, ...byTitle, ...byText]);
  return Array.from(all).filter(
    el => document.body.contains(el) && el instanceof HTMLElement
  );
}

function findLoaderClickTarget(loaderElement) {
  if (!loaderElement || !(loaderElement instanceof HTMLElement)) return null;
  if (loaderElement.classList.contains('NavigationTree-Item_loader')) return loaderElement;

  const parent = loaderElement.closest('.NavigationTree-Item_loader');
  if (parent instanceof HTMLElement) return parent;

  const titleEl = loaderElement.querySelector('.NavigationTree-ItemTitle');
  if (titleEl instanceof HTMLElement) return titleEl;

  return loaderElement;
}

// ─── Сбор ссылок из DOM ───────────────────────────────────────────────────────

function collectAllDOMLinks(allLinks) {
  const selectors = [
    'a.NavigationTree-ItemTitle',
    'a[class*="NavigationTree"][href]',
    '.NavigationTree a[href]',
  ];

  selectors.forEach(selector => {
    document.querySelectorAll(selector).forEach(link => {
      const href = link.getAttribute('href');
      if (!href || !isValidWikiLink(href)) return;

      const normalized = normalizeHref(href);
      if (!normalized) return;

      allLinks.add(normalized);
    });
  });
}

// ─── Извлечение данных страницы ───────────────────────────────────────────────

function extractPageData(url) {
  const pageError = document.querySelector('.WikiPage-Content .PageError');
  if (pageError) return handlePageError(pageError);

  const pageDocMain = document.querySelector('.PageDoc-Main');
  if (!pageDocMain) return handleMissingContent(url);

  return extractMainPageData(url, pageDocMain);
}

function handlePageError(pageError) {
  const title = document.querySelector('h1')?.textContent.trim() ?? 'Без названия';
  const accessRequest = pageError.querySelector('.AccessRequest');

  if (accessRequest) {
    const reason = accessRequest.querySelector('.AccessRequest-Title')
      ?.textContent.trim() ?? 'Нет доступа к странице';
    return { failed: true, title, reason };
  }

  return { failed: true, title, reason: 'Ошибка на странице' };
}

function handleMissingContent(url) {
  const clusterHomePage = document.querySelector('.ClusterHomePage');

  if (clusterHomePage) {
    const titleEl = document.querySelector('.ClusterHomePage-Title, h1');
    return {
      href: url,
      title: titleEl?.textContent.trim() ?? 'Главная',
      date: '',
      content: '',
    };
  }

  const title = document.querySelector('h1')?.textContent.trim() ?? 'Без названия';
  return { failed: true, title, reason: 'Не удалось загрузить страницу' };
}

function extractMainPageData(url, pageDocMain) {
  const title = pageDocMain.querySelector('h1.DocTitle')
    ?.textContent.trim() ?? 'Без названия';

  const dateRaw = pageDocMain.querySelector('.PageDoc-Updated')
    ?.textContent.trim() ?? '';
  const date = dateRaw.replace(/^Обновлено\s+/i, '');
  const content = extractContent();

  return { href: url, title, date, content };
}

function extractContent() {
  const transformedHtml = document.querySelector('.TransformedHtml');
  if (transformedHtml) {
    const yfm = transformedHtml.querySelector('.yfm');
    if (yfm) return yfm.innerHTML.trim();
    const children = Array.from(transformedHtml.children);
    if (children.length > 0) return children.map(c => c.outerHTML).join('\n');
  }

  const wikiFormatter = document.querySelector('.WikiFormatter .wiki-doc');
  if (wikiFormatter) return wikiFormatter.innerHTML.trim();

  const fallback = document.querySelector('.PageDoc-Content, .wiki-content, article');
  if (fallback) return fallback.innerHTML.trim();

  return '';
}

// ─── Утилиты ──────────────────────────────────────────────────────────────────

function isValidWikiLink(href) {
  if (!href || href === '/' || href === '' || href === '#') return false;
  if (href.startsWith('chrome-extension://')) return false;
  if (href.startsWith('chrome://')) return false;
  if (href.startsWith('http') && !href.includes('wiki.yandex.ru')) return false;
  if (href.startsWith('mailto:') || href.startsWith('javascript:')) return false;
  return true;
}

function normalizeHref(href) {
  if (!href) return null;

  const BASE = 'https://wiki.yandex.ru';

  if (href.startsWith('http')) {
    try {
      const url = new URL(href);
      if (url.hostname.includes('wiki.yandex.ru')) {
        const path = url.pathname.replace(/\/$/, '');
        if (!path || path === '/') return null;
        return BASE + path;
      }
      return null;
    } catch {
      return null;
    }
  }

  let path = href.split('#')[0].split('?')[0];
  if (!path || path === '/') return null;
  if (!path.startsWith('/')) path = '/' + path;
  path = path.replace(/\/$/, '');

  return BASE + path;
}

async function fetchWithTimeout(url, options = {}) {
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), CONFIG.apiTimeout);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(timeoutId);
  }
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}
