// Execute report JavaScript against a small in-memory DOM. This verifies
// rendering and interactions; it is not a browser screenshot/layout check.
const fs = require('node:fs');
const vm = require('node:vm');
const assert = require('node:assert/strict');

function loadReport(path) {
  const html = fs.readFileSync(path, 'utf8');
  const payloadMatch = html.match(/<script id="report-data" type="application\/json">([\s\S]*?)<\/script>/);
  assert(payloadMatch, 'Embedded report data is present');
  const scriptMatch = html.match(/<\/script>\s*<script>([\s\S]*?)<\/script>/);
  assert(scriptMatch, 'Embedded report renderer is present');
  const payload = payloadMatch[1], markup = html.slice(0, payloadMatch.index);
  const elements = new Map();
  for (const [, id] of markup.matchAll(/id="([^"]+)"/g)) {
    assert(!elements.has(id), `Duplicate HTML id: ${id}`);
    elements.set(id, {
      textContent: '', value: '', style: {}, handlers: {}, hidden: false, _html: '',
      set innerHTML(value) {
        this._html = value;
        if (['day', 'room', 'office'].includes(id)) this.value = value.match(/value="([^"]*)"/)?.[1] || '';
      },
      get innerHTML() { return this._html; },
      addEventListener(name, handler) { this.handlers[name] = handler; },
      setAttribute(name, value) { this[name] = String(value); }
    });
  }
  elements.set('report-data', {textContent: payload});
  const get = id => {
    assert(elements.has(id), `No element ${id}`);
    return elements.get(id);
  };
  vm.runInNewContext(scriptMatch[1], {
    document: {getElementById: id => elements.get(id) || null}, Intl, Date, JSON, console
  });
  return {html, markup, data: JSON.parse(payload), elements, get};
}

function checkLayout(report) {
  const {markup, elements, get, data} = report;
  const noEmployee = /<main\b[^>]*class="[^"]*\breport-occupancy\b/.test(markup);
  assert.match(markup, /<main\b[^>]*class="[^"]*\breport-(full|occupancy)\b/);
  assert.match(markup, /Аналитика Яндекс Календарь/);
  for (const id of ['mode', 'notices', 'day-caption', 'quality', 'warnings', 'errors', 'footer']) {
    assert(!elements.has(id), `Removed UI section must not exist: ${id}`);
  }
  assert.doesNotMatch(markup, /<footer\b|<details\b|Room Analytics|Yandex 360|конец исключён|Качество данных и ошибки/i);
  assert.doesNotMatch(get('period').textContent, /конец исключён/i);
  assert.equal((get('cards').innerHTML.match(/class="card"/g) || []).length, 2);
  assert.doesNotMatch(get('cards').innerHTML, /Пересечения|На момент сбора/);
  assert.doesNotMatch(get('timeline').innerHTML, /чел\.|Организатор:|Источники:/);
  if (noEmployee) {
    assert(!elements.has('organizers'), 'Room-only layout has no organizer section');
    assert(!elements.has('search'), 'Room-only layout has no meeting metadata search');
    assert.doesNotMatch(markup, /Кто организует чаще|Название или организатор|Источник<\/th>/);
    assert.doesNotMatch(get('events').innerHTML, /Calendar API|Занятость переговорки|\? \/ \?/);
  } else {
    assert(elements.has('organizers'), 'Full layout retains organizer ranking');
    assert(elements.has('search'), 'Full layout retains meeting search');
    assert.doesNotMatch(get('events').innerHTML, /Источники:|calendar_api, caldav/);
  }
}

if (require.main === module) {
  const report = loadReport(process.argv[2] || 'reports/demo-full/report.html');
  checkLayout(report);
  const {get, data, elements} = report;
  if (data.rooms.length && data.rooms[0].daily.length > 1) {
    get('day').value = data.rooms[0].daily.at(-1).date;
    get('day').handlers.change();
  }
  if (elements.has('search')) {
    get('search').value = 'строка-которой-нет-в-названиях-987654321';
    get('search').handlers.input();
    assert.match(get('events').innerHTML, /Встреч не найдено/);
  }
  console.log('Report JavaScript: layout, render, date switch and search checks passed.');
}
module.exports = {loadReport, checkLayout};
