"""Shared styles and behaviour for two standalone report layouts."""

STYLE = r'''
:root{color-scheme:light;--ink:#17243b;--muted:#65748b;--line:#e1e7ef;--accent:#236bd6;--bg:#f4f6fa;--surface:#fff}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:15px/1.5 system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif}
main{max-width:1320px;margin:auto;padding:44px 32px 64px}header{margin-bottom:30px}.eyebrow{font-size:12px;letter-spacing:.13em;text-transform:uppercase;color:var(--accent);font-weight:750}h1{font-size:38px;line-height:1.15;letter-spacing:-.045em;margin:10px 0 12px}h2{font-size:19px;line-height:1.35;letter-spacing:-.02em;margin:0 0 16px}p{margin:6px 0}.muted{color:var(--muted)}
.filters{display:grid;grid-template-columns:1fr 1.5fr;gap:16px;margin-bottom:24px;padding:20px;background:#eaf0f8;border:1px solid #dfe7f1;border-radius:16px}.filters label{display:block;font-size:12px;font-weight:650;color:var(--muted);margin-bottom:7px}.filters select{width:100%}select,input{border:1px solid #cbd6e5;background:#fff;border-radius:9px;padding:11px 12px;color:var(--ink);font:inherit;max-width:100%;outline-offset:3px}select:focus-visible,input:focus-visible{outline:2px solid var(--accent)}
.section-title{font-size:25px;margin:30px 0 0}.panel,.card{background:var(--surface);border:1px solid var(--line);border-radius:16px}.panel{padding:24px;margin-bottom:20px}.panel-head{display:flex;align-items:center;justify-content:space-between;gap:18px;margin-bottom:16px}.panel-head h2{margin:0}.panel-head input{width:290px;font-size:13px}.office-summary{font-size:13px;color:var(--muted);margin:0 0 14px}.ranking-wrap{max-height:270px;overflow:auto}.ranking-current{background:#edf4ff}.ranking-current td:first-child{box-shadow:inset 3px 0 var(--accent)}
.cards{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:18px;margin:18px 0 22px}.card{padding:22px 24px}.card:first-child{border-top:3px solid var(--accent);padding-top:20px}.card .label{font-size:13px;font-weight:600;color:var(--muted)}.card .value{font-size:38px;line-height:1.2;font-weight:750;letter-spacing:-.045em;margin:9px 0}.card .sub{font-size:12px;color:var(--muted)}
.details-grid{display:grid;grid-template-columns:minmax(0,1.65fr) minmax(280px,1fr);gap:20px}.details-grid .panel{min-width:0}.occupancy-days{padding-bottom:26px}.bars{display:flex;gap:10px;overflow-x:auto;min-height:218px;align-items:flex-end;padding:16px 2px 0}.bar-col{min-width:54px;flex:1;max-width:110px;text-align:center}.bar-track{height:142px;position:relative;overflow:hidden;border-radius:7px;background:#f0f3f8}.bar-fill{position:absolute;bottom:0;left:0;right:0;background:var(--accent);border-radius:6px 6px 0 0}.bar-uncertain{position:absolute;left:0;right:0;background:repeating-linear-gradient(45deg,#c8d8ee 0,#c8d8ee 5px,#e6eef8 5px,#e6eef8 10px)}.bar-value{font-size:12px;font-weight:650;margin-bottom:8px}.bar-label{font-size:11px;color:var(--muted);margin-top:9px;white-space:nowrap}
.timeline-wrap{overflow-x:auto}.timeline-inner{min-width:720px}.axis{position:relative;height:17px;color:var(--muted);font-size:11px;margin-bottom:9px}.axis span{position:absolute;transform:translateX(-50%)}.axis span:first-child{transform:none}.axis span:last-child{transform:translateX(-100%)}.timeline{position:relative;min-height:112px;border:1px solid var(--line);border-radius:10px;background:repeating-linear-gradient(90deg,#fff 0,#fff calc(100% / var(--day-hours,24) - 1px),#e9eef5 calc(100% / var(--day-hours,24) - 1px),#e9eef5 calc(100% / var(--day-hours,24)));overflow:hidden}.workband{position:absolute;top:0;bottom:0;background:#edf4ff}.meeting{position:absolute;background:var(--accent);border:1px solid #fff;border-radius:6px;min-width:3px;color:white;font-size:11px;font-variant-numeric:tabular-nums;padding:7px;white-space:nowrap;overflow:hidden;height:34px;text-overflow:ellipsis}.meeting.unknown{background:repeating-linear-gradient(45deg,#b8944c 0,#b8944c 5px,#c9ab72 5px,#c9ab72 10px)}.legend{display:flex;flex-wrap:wrap;gap:18px;font-size:11px;color:var(--muted);margin-top:12px}.dot{display:inline-block;width:9px;height:9px;border-radius:3px;background:var(--accent);margin-right:5px}.dot.work{background:#edf4ff;border:1px solid #d5e4fa}
.table-wrap{overflow:auto;max-height:480px}table{border-collapse:collapse;width:100%;font-size:13px}th{text-align:left;color:var(--muted);font-size:12px;font-weight:600;background:#f7f9fc;position:sticky;top:0;z-index:1}th,td{padding:12px 13px;border-bottom:1px solid var(--line);vertical-align:top}td small,th small{display:block;color:var(--muted);font-size:11px;font-weight:400;margin-top:3px}.time-cell{white-space:nowrap;font-variant-numeric:tabular-nums}.rank{display:flex;justify-content:space-between;gap:16px;padding:12px 0;border-bottom:1px solid var(--line);font-size:13px;overflow-wrap:anywhere}.rank b{font-variant-numeric:tabular-nums}.organizer-note{font-size:12px;color:var(--muted);margin-top:14px}.peak{font-size:13px;color:var(--muted);margin-top:18px}.empty{padding:24px;color:var(--muted);font-size:13px}.timeline-empty{position:relative;display:flex;align-items:center;justify-content:center;min-height:110px}.empty-table td{padding:24px 13px;color:var(--muted)}
@media(max-width:900px){main{padding:28px 18px 44px}.details-grid{grid-template-columns:1fr}.filters{padding:16px}.panel{padding:20px}h1{font-size:32px}}
@media(max-width:560px){main{padding:24px 14px 36px}.filters{grid-template-columns:1fr;gap:12px}.cards{gap:12px}.card{padding:17px}.card:first-child{padding-top:15px}.card .value{font-size:29px}.panel-head{align-items:flex-start;flex-wrap:wrap}.panel-head input{width:100%}h1{font-size:29px}.eyebrow{font-size:10px;letter-spacing:.1em}}
@media print{body{background:#fff}main{padding:0}.filters{background:#fff}.cards{break-inside:avoid}.panel{break-inside:avoid}.table-wrap,.ranking-wrap{max-height:none}.timeline-inner{min-width:0}input{display:none}}
'''


SCRIPT = r'''
'use strict';
const data=JSON.parse(document.getElementById('report-data').textContent),snap=data.snapshot,settings=snap.settings;
const $=id=>document.getElementById(id),esc=x=>String(x??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const num=x=>x==null?'—':new Intl.NumberFormat('ru-RU',{maximumFractionDigits:1}).format(x);
const fmt=x=>new Intl.DateTimeFormat('ru-RU',{timeZone:settings.timezone,day:'2-digit',month:'2-digit',hour:'2-digit',minute:'2-digit'}).format(new Date(x));
const fmtPeriod=x=>new Intl.DateTimeFormat('ru-RU',{timeZone:settings.timezone,year:'numeric',day:'2-digit',month:'2-digit',hour:'2-digit',minute:'2-digit'}).format(new Date(x));
const dateLabel=x=>x.slice(8,10)+'.'+x.slice(5,7);
const timeFormat=new Intl.DateTimeFormat('en-GB',{timeZone:settings.timezone,hour:'2-digit',minute:'2-digit',hourCycle:'h23'});
const timeLabel=instant=>timeFormat.format(new Date(instant));
const percent=d=>d.usage_percent!=null?num(d.usage_percent)+'%':d.usage_percent_lower_bound==null?'—':num(d.usage_percent_lower_bound)+'–'+num(d.usage_percent_upper_bound)+'%';
let room=data.rooms[0];
const officeKey=r=>r.office_id?'id:'+r.office_id:r.office_name?'name:'+r.office_name:'unknown';
const officeLabel=r=>r.office_name||(r.office_id?'Офис '+r.office_id:'Офис не определён');
const offices=Array.from(new Map(data.rooms.map(r=>[officeKey(r),officeLabel(r)])).entries()).sort((a,b)=>a[1].localeCompare(b[1],'ru'));
const officeRooms=()=>data.rooms.map((r,i)=>({r,i})).filter(({r})=>$('office').value==='all'||officeKey(r)===offices[+$('office').value]?.[0]);
function refreshRooms(){const rows=officeRooms();$('room').innerHTML=rows.map(({r,i})=>`<option value="${i}">${esc(r.name)} · ${esc(r.room)}</option>`).join('');const selected=rows.find(({r})=>r===room)||rows[0];if(selected){$('room').value=String(selected.i);room=selected.r;render()}}
function renderRanking(){const rows=officeRooms().map(({r})=>r).sort((a,b)=>(b.usage_percent??b.usage_percent_lower_bound??-1)-(a.usage_percent??a.usage_percent_lower_bound??-1)||a.name.localeCompare(b.name,'ru'));
const noCapacity=rows.length>0&&rows.every(r=>r.capacity_hours===0),exact=rows.filter(r=>r.capacity_hours!==0).every(r=>r.usage_percent!=null),top=rows[0];
$('ranking-note').textContent=noCapacity?'В выбранном периоде нет рабочих часов.':!exact?'Рейтинг предварительный: данные получены не полностью.':top?.usage_percent>0?'Самая высокая загрузка: '+rows.filter(r=>r.usage_percent===top.usage_percent).map(r=>r.name).join(', ')+'.':'Бронирований в рабочее время нет.';
$('room-ranking').innerHTML=rows.map(r=>`<tr class="${r===room?'ranking-current':''}"><td>${esc(r.name)}<small>${esc(r.room)}</small></td><td>${esc(officeLabel(r))}</td><td><b>${percent(r)}</b></td><td>${num(r.busy_hours)}</td><td>${num(r.meeting_count)}</td></tr>`).join('');}
function card(label,value,sub){return `<div class="card"><div class="label">${esc(label)}</div><div class="value">${esc(value)}</div><div class="sub">${esc(sub)}</div></div>`}
function render(){const previousDay=$('day').value;renderRanking();$('room-title').textContent=room.name;
$('cards').innerHTML=card('Загрузка',percent(room),`${num(room.busy_hours)} ч занято из ${num(room.capacity_hours)} рабочих часов`)+card('Бронирования',num(room.meeting_count),'За выбранный период');
$('day').innerHTML=room.daily.map(d=>`<option value="${d.date}">${d.date}</option>`).join('');if(room.daily.some(d=>d.date===previousDay))$('day').value=previousDay;
$('bars').innerHTML=room.daily.map(d=>{const lo=d.usage_percent_lower_bound??d.usage_percent??0,hi=d.usage_percent_upper_bound??lo;return `<div class="bar-col"><div class="bar-value">${percent(d)}</div><div class="bar-track" title="${esc(d.date)}: ${num(d.busy_hours)} ч из ${num(d.capacity_hours)} ч; ${esc(percent(d))}"><div class="bar-fill" style="height:${Math.max(0,Math.min(100,lo))}%"></div><div class="bar-uncertain" style="bottom:${Math.max(0,Math.min(100,lo))}%;height:${Math.max(0,Math.min(100,hi)-Math.max(0,lo))}%"></div></div><div class="bar-label">${dateLabel(d.date)}</div></div>`}).join('');
renderDetails();renderDay();renderEvents();}
function renderDay(){const day=$('day').value,d=room.daily.find(x=>x.date===day);if(!d){$('timeline').innerHTML='<div class="empty timeline-empty">Нет бронирований</div>';return}
const dayStart=Date.parse(d.day_start),dayEnd=Date.parse(d.day_end),dayLength=dayEnd-dayStart;
const ws=Date.parse(d.work_start),we=Date.parse(d.work_end),ticks=[];
for(let instant=dayStart;instant<dayEnd;instant+=7200000)ticks.push(`<span style="left:${(instant-dayStart)/dayLength*100}%">${timeLabel(instant)}</span>`);
ticks.push('<span style="left:100%">24:00</span>');$('axis').innerHTML=ticks.join('');
$('timeline').style.setProperty?.('--day-hours',String(dayLength/3600000));
let html=d.capacity_hours&&dayLength>0?`<div class="workband" style="left:${(ws-dayStart)/dayLength*100}%;width:${(we-ws)/dayLength*100}%"></div>`:'';
const lanes=[];let count=0;
for(const e of [...room.events].sort((a,b)=>new Date(a.start)-new Date(b.start))){
const a=Math.max(dayStart,Date.parse(e.start)),b=Math.min(dayEnd,Date.parse(e.end));if(b<=a)continue;
let lane=lanes.findIndex(end=>end<=a);if(lane<0)lane=lanes.length;lanes[lane]=b;count++;
const label=timeLabel(a)+'–'+(b===dayEnd?'24:00':timeLabel(b)),unknown=e.accounting_unknown===true;
html+=`<div class="meeting${unknown?' unknown':''}" style="left:${(a-dayStart)/dayLength*100}%;width:${(b-a)/dayLength*100}%;top:${14+lane*42}px" title="${label}">${label}</div>`;}
$('timeline').style.height=Math.max(112,lanes.length*42+28)+'px';$('timeline').innerHTML=html+(count?'':'<div class="empty timeline-empty">Нет бронирований</div>');}
function initializeReport(){$('office').innerHTML='<option value="all">Все офисы</option>'+offices.map(([key,label],i)=>`<option value="${i}">${esc(label)}</option>`).join('');$('office').value='all';
$('period').textContent=`${fmtPeriod(settings.start)} — ${fmtPeriod(settings.end)} · ${settings.timezone}`;
$('office').addEventListener('change',refreshRooms);$('room').addEventListener('change',()=>{room=data.rooms[+$('room').value];render()});$('day').addEventListener('change',renderDay);initializeDetails();refreshRooms();}
'''
