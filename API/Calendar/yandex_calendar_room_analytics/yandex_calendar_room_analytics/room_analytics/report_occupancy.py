"""Occupancy-only API report with its own markup and table structure."""
from .report_shared import SCRIPT, STYLE


HTML_OCCUPANCY = r'''<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Загрузка переговорных — занятость</title><style>__STYLE__</style></head>
<body><main class="report-occupancy">
<header><div class="eyebrow">Аналитика Яндекс Календарь</div><h1>Загрузка переговорных</h1><p class="muted" id="period"></p></header>
<div class="filters"><div><label for="office">Офис</label><select id="office"></select></div><div><label for="room">Переговорная</label><select id="room"></select></div></div>
<section class="panel"><h2>Сравнение переговорных</h2><p class="office-summary" id="ranking-note"></p><div class="ranking-wrap"><table><thead><tr><th>Переговорная</th><th>Офис</th><th>Загрузка</th><th>Занято, ч</th><th>Бронирований</th></tr></thead><tbody id="room-ranking"></tbody></table></div></section>
<h2 class="section-title" id="room-title"></h2><div class="cards" id="cards"></div>
<section class="panel"><div class="panel-head"><h2>График занятости</h2><select aria-label="Дата" id="day"></select></div><div class="timeline-wrap"><div class="timeline-inner"><div class="axis" id="axis"></div><div class="timeline" id="timeline"></div></div></div><div class="legend" id="legend"><span><i class="dot"></i>Бронирование</span><span><i class="dot work"></i>Рабочее время</span></div></section>
<section class="panel occupancy-days"><h2>Загрузка по дням</h2><div class="bars" id="bars"></div></section>
<section class="panel"><h2>Интервалы бронирований</h2><div class="table-wrap"><table><thead id="event-head"><tr><th>Время</th><th>Длительность</th></tr></thead><tbody id="events"></tbody></table></div></section>
</main><script id="report-data" type="application/json">__REPORT_DATA__</script><script>__SCRIPT__
function renderDetails(){}
function renderEvents(){$('events').innerHTML=room.events.map(e=>`<tr><td class="time-cell">${esc(fmt(e.start))}<br>– ${esc(fmt(e.end))}</td><td>${num((new Date(e.end)-new Date(e.start))/3600000)} ч</td></tr>`).join('')||'<tr class="empty-table"><td colspan="2">Нет бронирований</td></tr>';}
function initializeDetails(){}
initializeReport();
</script></body></html>'''.replace('__STYLE__', STYLE).replace('__SCRIPT__', SCRIPT)
