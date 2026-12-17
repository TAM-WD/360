"""Full API report: booking occupancy, meeting details and organizers."""
from .report_shared import SCRIPT, STYLE


HTML_FULL = r'''<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Загрузка переговорных — встречи</title><style>__STYLE__</style></head>
<body><main class="report-full">
<header><div class="eyebrow">Аналитика Яндекс Календарь</div><h1>Загрузка переговорных</h1><p class="muted" id="period"></p></header>
<div class="filters"><div><label for="office">Офис</label><select id="office"></select></div><div><label for="room">Переговорная</label><select id="room"></select></div></div>
<section class="panel"><h2>Сравнение переговорных</h2><p class="office-summary" id="ranking-note"></p><div class="ranking-wrap"><table><thead><tr><th>Переговорная</th><th>Офис</th><th>Загрузка</th><th>Занято, ч</th><th>Бронирований</th></tr></thead><tbody id="room-ranking"></tbody></table></div></section>
<h2 class="section-title" id="room-title"></h2><div class="cards" id="cards"></div>
<section class="panel"><div class="panel-head"><h2>График занятости</h2><select aria-label="Дата" id="day"></select></div><div class="timeline-wrap"><div class="timeline-inner"><div class="axis" id="axis"></div><div class="timeline" id="timeline"></div></div></div><div class="legend" id="legend"><span><i class="dot"></i>Бронирование</span><span><i class="dot work"></i>Рабочее время</span></div></section>
<div class="details-grid"><section class="panel"><h2>Загрузка по дням</h2><div class="bars" id="bars"></div></section><section class="panel"><h2>Кто организует чаще</h2><div id="organizers"></div><p class="peak" id="peak"></p></section></div>
<section class="panel"><div class="panel-head"><h2>Встречи и приглашённые</h2><input id="search" type="search" aria-label="Поиск встреч" placeholder="Название или организатор"></div><div class="table-wrap"><table><thead id="event-head"><tr><th>Время</th><th>Встреча</th><th>Организатор</th><th>Люди<small>Ожидаемые / приглашённые</small></th></tr></thead><tbody id="events"></tbody></table></div></section>
</main><script id="report-data" type="application/json">__REPORT_DATA__</script><script>__SCRIPT__
const organizer=e=>e.organizer&&e.organizer!=='(не указан)'?e.organizer:'Неизвестен';
function renderDetails(){$('organizers').innerHTML=(room.organizers||[]).slice(0,10).map(o=>`<div class="rank"><span>${esc(o.email)}</span><b>${num(o.meetings)}</b></div>`).join('')||'<div class="empty">Известных организаторов нет</div>';
if(room.unknown_organizer_count)$('organizers').innerHTML+=`<p class="organizer-note">Организатор неизвестен: ${num(room.unknown_organizer_count)} бронирований</p>`;
$('peak').textContent=room.busiest_dates.length?'Больше всего занятых часов: '+room.busiest_dates.map(dateLabel).join(', '):'';}
function renderEvents(){const q=$('search').value.toLocaleLowerCase();$('events').innerHTML=room.events.filter(e=>((e.summary||'')+' '+organizer(e)).toLocaleLowerCase().includes(q)).map(e=>`<tr><td class="time-cell">${esc(fmt(e.start))}<br>– ${esc(fmt(e.end))}</td><td>${esc(e.summary||'Название недоступно')}${e.all_day?'<small>Весь день</small>':''}${e.copy_conflict?'<small>Копии различаются</small>':''}${e.has_group_attendees?'<small>Есть группа: число людей неполное</small>':''}</td><td>${esc(organizer(e))}</td><td>${num(e.people_expected)} / ${num(e.people_invited)}<small>Подтвердили: ${num(e.people_accepted)}</small>${e.participants_complete===false||e.participation_complete===false?'<small>Состав неполный</small>':''}</td></tr>`).join('')||'<tr class="empty-table"><td colspan="4">Встреч не найдено</td></tr>';}
function initializeDetails(){$('search').addEventListener('input',renderEvents)}
initializeReport();
</script></body></html>'''.replace('__STYLE__', STYLE).replace('__SCRIPT__', SCRIPT)
