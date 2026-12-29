/* VS Agent Runtime console. Plain JavaScript, no build step, no outside requests.
   Everything shown comes from the /v1 API and is put on the page as text. */
(function () {
  'use strict';

  var app = document.getElementById('app');
  var token = sessionStorage.getItem('vsrt_token') || '';
  var handlers = [];
  var me = { name: '', role: 'admin', namespaces: ['default'], all_namespaces: true };
  var ns = sessionStorage.getItem('vsrt_ns') || '';        // '' means every namespace this token may see
  var live = null;                                         // an open stream of an invocation's output
  var RANK = { viewer: 1, operator: 2, admin: 3 };
  function can(role) { return RANK[me.role] >= RANK[role]; }
  var poll = null;
  var REFRESH_MS = 2500;
  var PAGE = 50;

  // ------------------------------------------------------------- helpers

  function h(tag, attrs) {
    var el = document.createElement(tag);
    attrs = attrs || {};
    Object.keys(attrs).forEach(function (k) {
      var v = attrs[k];
      if (v === null || v === undefined || v === false) return;
      if (k === 'class') el.className = v;
      else if (k === 'text') el.textContent = v;
      else if (k.slice(0, 2) === 'on') el.addEventListener(k.slice(2), v);
      else if (k === 'value') el.value = v;
      else if (k === 'style') el.style.cssText = v;        // set through the style object: the page's policy forbids style attributes
      else el.setAttribute(k, v === true ? '' : v);
    });
    for (var i = 2; i < arguments.length; i++) add(el, arguments[i]);
    return el;
  }

  function add(el, kid) {
    if (kid === null || kid === undefined || kid === false) return;
    if (Array.isArray(kid)) kid.forEach(function (k) { add(el, k); });
    else el.appendChild(typeof kid === 'object' ? kid : document.createTextNode(String(kid)));
  }

  function clear(el) { while (el.firstChild) el.removeChild(el.firstChild); return el; }

  function api(method, path, body, headers) {
    var init = { method: method, headers: headers || {} };
    if (token) init.headers['Authorization'] = 'Bearer ' + token;
    if (body !== undefined) {
      init.headers['Content-Type'] = 'application/json';
      init.body = JSON.stringify(body);
    }
    if (ns && path.indexOf('v1/') === 0) path += (path.indexOf('?') < 0 ? '?' : '&') + 'namespace=' + seg(ns);
    return fetch(path, init).then(function (r) {
      if (r.status === 401) {
        showLogin(token ? 'That token was not accepted.' : '');
        throw new Error('sign in needed');
      }
      return r.json().catch(function () { return {}; }).then(function (data) {
        if (!r.ok) throw new Error(data.error || ('The server answered ' + r.status));
        return data;
      });
    });
  }

  function seg(s) { return encodeURIComponent(s); }

  function query(params) {
    var parts = [];
    Object.keys(params).forEach(function (k) {
      var v = params[k];
      if (v === '' || v === null || v === undefined) return;
      (Array.isArray(v) ? v : [v]).forEach(function (x) { parts.push(seg(k) + '=' + seg(x)); });
    });
    return parts.length ? '?' + parts.join('&') : '';
  }

  function when(ts) {
    if (!ts) return h('span', { class: 'muted', text: '-' });
    var d = new Date(ts * 1000);
    var s = Math.round(Date.now() / 1000 - ts);
    var future = s < 0;
    s = Math.abs(s);
    var text = s < 5 ? 'just now' : s < 90 ? s + ' s' : s < 5400 ? Math.round(s / 60) + ' min'
      : s < 129600 ? Math.round(s / 3600) + ' h' : Math.round(s / 86400) + ' days';
    if (text !== 'just now') text = future ? 'in ' + text : text + ' ago';
    return h('span', { title: d.toLocaleString(), text: text });
  }

  function chip(status) { return h('span', { class: 'chip ' + status, text: LABEL[status] || status }); }

  var LABEL = {
    ready: 'waiting to run', running: 'running', suspended: 'parked', paused: 'paused', completed: 'completed',
    failed: 'failed', cancelled: 'cancelled', killed: 'killed', pending: 'waiting', done: 'done'
  };

  function shortId(id) { return id.length > 14 ? id.slice(0, 12) + '…' : id; }

  function invLink(id) { return h('a', { href: '#/invocations/' + seg(id), class: 'mono', title: id, text: shortId(id) }); }

  function json(value) {
    if (value === null || value === undefined) return h('span', { class: 'muted', text: 'none' });
    return h('pre', { class: 'json', text: JSON.stringify(value, null, 2) });
  }

  function brief(value) {
    if (value === null || value === undefined) return '';
    var s = typeof value === 'string' ? value : JSON.stringify(value);
    return s.length > 160 ? s.slice(0, 160) + '…' : s;
  }

  function parseJson(text, what) {
    text = (text || '').trim();
    if (!text) return null;
    try { return JSON.parse(text); } catch (e) { throw new Error(what + ' is not valid JSON'); }
  }

  function note(kind, text) { return h('div', { class: 'note ' + kind, role: 'status', text: text }); }

  /* A place for the outcome of an action: say(kind, text) replaces what was there. */
  function messages() {
    var box = h('div', { 'aria-live': 'polite' });
    box.say = function (kind, text) { clear(box); if (text) box.appendChild(note(kind, text)); };
    return box;
  }

  /* A button that must be pressed twice: the first press arms it for a few seconds. */
  function twice(label, sure, action) {
    var t = null;
    var b = h('button', { class: 'danger', type: 'button', text: label, onclick: function () {
      if (!b.classList.contains('armed')) {
        b.classList.add('armed'); b.textContent = sure;
        t = setTimeout(disarm, 4000);
        return;
      }
      disarm(); action();
    } });
    function disarm() { clearTimeout(t); b.classList.remove('armed'); b.textContent = label; }
    return b;
  }

  function field(labelText, control) {
    var id = 'f' + Math.random().toString(36).slice(2, 9);
    control.id = id;
    return h('div', {}, h('label', { for: id, text: labelText }), control);
  }

  function table(headings, rows, emptyText) {
    if (!rows.length) return h('div', { class: 'empty', text: emptyText });
    return h('div', { class: 'scroll' }, h('table', {},
      h('thead', {}, h('tr', {}, headings.map(function (t) { return h('th', { text: t }); }))),
      h('tbody', {}, rows)));
  }

  function target(inv) {
    return [h('span', { class: 'mono', text: inv.service + '.' + inv.handler }),
      inv.key ? h('span', { class: 'muted', text: '  [' + inv.key + ']' }) : null];
  }

  // ---------------------------------------------------------------- shell

  var NAV = [['', 'Overview'], ['attention', 'Needs attention'], ['approvals', 'Approvals'], ['invocations', 'Invocations'],
    ['start', 'Start one'], ['schedules', 'Schedules'], ['state', 'State'], ['limits', 'Limits'], ['budgets', 'Budgets'],
    ['audit', 'Audit trail']];

  function nsPicker() {
    var all = (me.namespaces || []).slice();
    if (ns && all.indexOf(ns) < 0) all.push(ns);
    if (all.length < 2 && !ns) return null;
    var pick = h('select', { style: 'width:100%' }, [h('option', { value: '', text: 'Every namespace' })].concat(all.map(function (n) {
      return h('option', { value: n, text: n, selected: n === ns });
    })));
    pick.addEventListener('change', function () {
      ns = pick.value;
      if (ns) sessionStorage.setItem('vsrt_ns', ns); else sessionStorage.removeItem('vsrt_ns');
      route();
    });
    return h('div', { style: 'padding:0 10px 12px' }, field('Namespace', pick));
  }

  function shell(active) {
    var main = h('main', { class: 'main' });
    clear(app).appendChild(h('div', { class: 'shell' },
      h('nav', { class: 'side', 'aria-label': 'Sections' },
        h('div', { class: 'brand' }, 'VS Agent Runtime', h('small', { text: 'console' })),
        nsPicker(),
        NAV.filter(function (n) {
          return (n[0] !== 'audit' || can('admin')) && (n[0] !== 'start' || can('operator')) && (n[0] !== 'budgets' || me.all_namespaces);
        }).map(function (n) {
          return h('a', { class: 'nav' + (n[0] === active ? ' on' : ''), href: '#/' + n[0], text: n[1],
            'aria-current': n[0] === active ? 'page' : null });
        }),
        h('div', { class: 'foot' }, token ? h('div', { style: 'margin-bottom:8px', text: me.name + ' (' + me.role + ')' }) : null,
          token ? h('button', { type: 'button', text: 'Sign out', onclick: function () {
          token = ''; ns = ''; sessionStorage.removeItem('vsrt_token'); sessionStorage.removeItem('vsrt_ns'); showLogin('');
        } }) : 'No sign-in is set on this server.')),
      main));
    return main;
  }

  function showLogin(message) {
    stop();
    var input = h('input', { type: 'password', autocomplete: 'off', style: 'width:100%' });
    var say = messages();
    if (message) say.say('bad', message);
    var form = h('form', { class: 'panel login', onsubmit: function (e) {
      e.preventDefault();
      token = input.value.trim();
      sessionStorage.setItem('vsrt_token', token);
      start();
    } },
      h('h1', { text: 'VS Agent Runtime' }),
      h('p', { class: 'muted', text: 'Enter the API token this server was started with. It is kept for this browser tab only.' }),
      say,
      h('div', { class: 'field' }, field('API token', input)),
      h('button', { class: 'primary', type: 'submit', text: 'Open the console' }));
    clear(app).appendChild(form);
    input.focus();
  }

  function stop() {
    if (poll) clearInterval(poll);
    poll = null;
    if (live) live.abort();
    live = null;
  }

  /* Act on every invocation that matches. The first press counts them; the second does it. */
  function bulkButton(label, action, filter, say, done) {
    var b = h('button', { type: 'button', class: action === 'resume' || action === 'restart' ? '' : 'danger', text: label });
    var t = null;
    function disarm() { clearTimeout(t); b.classList.remove('armed'); b.textContent = label; b.disabled = false; }
    b.addEventListener('click', function () {
      var path = 'v1/bulk/' + action + query(filter);
      if (!b.classList.contains('armed')) {
        b.disabled = true;
        api('POST', path + '&dry_run=1').then(function (r) {
          b.disabled = false;
          if (!r.matched) { say.say('warn', 'Nothing matches.'); return; }
          b.classList.add('armed');
          b.textContent = label + ': ' + r.matched.toLocaleString() + (r.more ? '+' : '') + ' invocations. Sure?';
          t = setTimeout(disarm, 6000);
        }).catch(function (e) { disarm(); say.say('bad', e.message); });
        return;
      }
      disarm(); b.disabled = true;
      api('POST', path).then(function (r) {
        b.disabled = false;
        say.say(r.failed ? 'warn' : 'ok', r.changed.toLocaleString() + ' changed' +
          (r.failed ? ', ' + r.failed + ' could not be' : '') + (r.more ? '. There are more: press again.' : '.'));
        if (done) done();
      }).catch(function (e) { b.disabled = false; say.say('bad', e.message); });
    });
    return b;
  }

  var BULK = {
    paused: [['Resume all', 'resume'], ['Cancel all', 'cancel'], ['Kill all', 'kill']],
    failed: [['Start all again', 'restart']], cancelled: [['Start all again', 'restart']], killed: [['Start all again', 'restart']],
    ready: [['Pause all', 'pause'], ['Cancel all', 'cancel'], ['Kill all', 'kill']],
    running: [['Pause all', 'pause'], ['Cancel all', 'cancel'], ['Kill all', 'kill']],
    suspended: [['Pause all', 'pause'], ['Cancel all', 'cancel'], ['Kill all', 'kill']]
  };

  function every(fn) {
    stop();
    var busy = false;
    function tick() {
      if (busy || document.hidden) return;
      busy = true;
      Promise.resolve().then(fn).catch(function () {}).then(function () { busy = false; });
    }
    tick();
    poll = setInterval(tick, REFRESH_MS);
  }

  // ------------------------------------------------------------- overview

  var TILES = [['running', 'Running'], ['ready', 'Waiting to run'], ['suspended', 'Parked on a timer or signal'],
    ['paused', 'Paused, needs a person'], ['failed', 'Failed'], ['completed', 'Completed'],
    ['cancelled', 'Cancelled'], ['killed', 'Killed']];

  function overview(main) {
    var tiles = h('div', { class: 'tiles' });
    var attention = h('div', {});
    var limits = h('div', {});
    add(main, [
      h('div', { class: 'head' }, h('div', {}, h('h1', { text: 'Overview' }),
        h('div', { class: 'muted', text: 'Refreshes by itself every few seconds.' }))),
      tiles,
      h('div', { class: 'panel' }, h('h2', { text: 'Needs a person' }), attention),
      h('div', { class: 'cols' },
        h('div', { class: 'panel' }, h('h2', { text: 'Handlers' }), table(['Handler', 'Kind', 'Key', 'Version'],
          handlers.map(function (x) {
            return h('tr', {}, h('td', { class: 'mono', text: x.service + '.' + x.handler }), h('td', { text: x.kind }),
              h('td', { text: x.needs_key ? (x.one_at_a_time_per_key ? 'one at a time' : 'shared') : '-' }),
              h('td', { text: x.versions.length > 1 ? x.version + ' (also ' + x.versions.filter(function (v) { return v !== x.version; }).join(', ') + ')' : x.version }));
          }), 'No handlers are registered in this server.')),
        h('div', { class: 'panel' }, h('h2', { text: 'Limits' }), limits))
    ]);
    every(function () {
      return Promise.all([api('GET', 'v1/counts'), api('GET', 'v1/invocations' + query({ status: 'paused', limit: 10 })),
        api('GET', 'v1/limits')]).then(function (r) {
        var counts = r[0].counts;
        clear(tiles);
        TILES.forEach(function (t) {
          var n = counts[t[0]] || 0;
          tiles.appendChild(h('a', { class: 'tile' + (t[0] === 'paused' && n ? ' alert' : ''),
            href: t[0] === 'paused' ? '#/attention' : '#/invocations' + query({ status: t[0] }) }, h('b', { text: n.toLocaleString() }), h('span', { text: t[1] })));
        });
        clear(attention).appendChild(table(['Invocation', 'Handler', 'Why it is paused', 'Since'],
          r[1].invocations.map(function (i) {
            return h('tr', {}, h('td', {}, invLink(i.id)), h('td', {}, target(i)),
              h('td', { class: 'cell', text: i.pause_reason || '' }), h('td', {}, when(i.updated_at)));
          }), 'Nothing is waiting for a decision.'));
        clear(limits).appendChild(limitTable(r[2].limits, null));
      });
    });
  }

  function limitTable(rows, onRemove) {
    return table(['Scope', 'At once', 'Starts', 'Running', 'Waiting'].concat(onRemove ? [''] : []),
      rows.map(function (l) {
        var u = l.usage || {};
        return h('tr', {}, h('td', { class: 'mono', text: l.scope }),
          h('td', { text: l.max_concurrent === null ? '-' : l.max_concurrent }),
          h('td', { text: l.rate_count === null ? '-' : l.rate_count + ' per ' + l.rate_seconds + ' s' }),
          h('td', { text: l.usage ? u.running : '' }), h('td', { text: l.usage ? u.waiting : '' }),
          onRemove ? h('td', {}, twice('Remove', 'Remove this limit?', function () { onRemove(l.scope); })) : null);
      }), 'No limits are set.');
  }

  // ---------------------------------------------------------- invocations

  function invocations(main, params) {
    var offset = parseInt(params.offset || '0', 10) || 0;
    var status = h('select', {}, [h('option', { value: '', text: 'Any status' })].concat(
      Object.keys(LABEL).filter(function (s) { return s !== 'pending' && s !== 'done'; }).map(function (s) {
        return h('option', { value: s, text: LABEL[s], selected: params.status === s });
      })));
    var services = [];
    handlers.forEach(function (x) { if (services.indexOf(x.service) < 0) services.push(x.service); });
    var service = h('select', {}, [h('option', { value: '', text: 'Any service' })].concat(services.map(function (s) {
      return h('option', { value: s, text: s, selected: params.service === s });
    })));
    var names = [];
    handlers.forEach(function (x) { if ((!params.service || x.service === params.service) && names.indexOf(x.handler) < 0) names.push(x.handler); });
    var handler = h('select', {}, [h('option', { value: '', text: 'Any handler' })].concat(names.map(function (n) {
      return h('option', { value: n, text: n, selected: params.handler === n });
    })));
    var key = h('input', { type: 'text', value: params.key || '', placeholder: 'exact key' });
    var search = h('input', { type: 'search', value: params.q || '', placeholder: 'id, key, handler or tag value' });
    var open = h('input', { type: 'text', placeholder: 'invocation id', class: 'mono' });
    var say = messages();
    var filter = { status: params.status, service: params.service, handler: params.handler, key: params.key };
    var tagFilter = params.tag ? h('div', { class: 'row' }, h('span', { class: 'muted', text: 'Tagged ' }), h('span', { class: 'chip', text: params.tag }),
      h('a', { href: '#/invocations' + query({ status: params.status, service: params.service, q: params.q }), text: 'clear' })) : null;
    var bulk = params.status && can('operator') && BULK[params.status] ? h('div', { class: 'panel row' },
      h('span', { class: 'muted', text: 'Every invocation that matches, not only this page:' }),
      BULK[params.status].map(function (b) { return bulkButton(b[0], b[1], filter, say, function () { load(); }); })) : null;
    var list = h('div', {});
    var pager = h('div', { class: 'row', style: 'margin-top:12px' });
    function go(off) {
      location.hash = '#/invocations' + query({ status: status.value, service: service.value, handler: handler.value, key: key.value.trim(), q: search.value.trim(), tag: params.tag, offset: off || '' });
    }
    add(main, [
      h('div', { class: 'head' }, h('h1', { text: 'Invocations' })),
      h('form', { class: 'panel form', onsubmit: function (e) { e.preventDefault(); go(0); } },
        field('Status', status), field('Service', service), field('Handler', handler), field('Key', key), field('Search', search),
        h('div', {}, h('button', { class: 'primary', type: 'submit', text: 'Show' }))),
      h('form', { class: 'panel row', onsubmit: function (e) {
        e.preventDefault();
        if (open.value.trim()) location.hash = '#/invocations/' + seg(open.value.trim());
      } }, h('div', { class: 'grow' }, field('Open by id', open)), h('button', { type: 'submit', text: 'Open' })),
      say, bulk, tagFilter,
      h('div', { class: 'panel' }, list, pager)
    ]);
    open.style.width = '100%';
    status.addEventListener('change', function () { go(0); });
    service.addEventListener('change', function () { handler.value = ''; go(0); });
    handler.addEventListener('change', function () { go(0); });
    var many = !ns && (me.namespaces || []).length > 1;
    function load() {
      return api('GET', 'v1/invocations' + query({ status: params.status, service: params.service, handler: params.handler,
        key: params.key, q: params.q, tag: params.tag, limit: PAGE, offset: offset })).then(function (r) {
        clear(list).appendChild(table(['Invocation', 'Handler', 'Tags'].concat(many ? ['Namespace'] : [], ['Status', 'Tries', 'Started', 'Last change']),
          r.invocations.map(function (i) {
            return h('tr', { class: 'click', onclick: function () { location.hash = '#/invocations/' + seg(i.id); } },
              h('td', {}, invLink(i.id)), h('td', {}, target(i)),
              h('td', {}, Object.keys(i.tags || {}).map(function (k) {
                return h('a', { class: 'chip', href: '#/invocations' + query({ tag: k + ':' + i.tags[k] }), title: 'Show all with this tag',
                  text: k + ':' + i.tags[k], onclick: function (e) { e.stopPropagation(); } });
              })),
              many ? h('td', { text: i.namespace || 'default' }) : null, h('td', {}, chip(i.status)),
              h('td', { text: i.attempt ? i.attempt + 1 : 1 }), h('td', {}, when(i.created_at)), h('td', {}, when(i.updated_at)));
          }), 'No invocations match.'));
        clear(pager);
        if (offset > 0) pager.appendChild(h('button', { type: 'button', text: 'Newer', onclick: function () { go(Math.max(0, offset - PAGE)); } }));
        if (r.invocations.length === PAGE) pager.appendChild(h('button', { type: 'button', text: 'Older', onclick: function () { go(offset + PAGE); } }));
      });
    }
    every(load);
  }

  // ------------------------------------------------------ needs attention

  function attention(main) {
    var say = messages();
    var paused = h('div', {}), failed = h('div', {}), sent = h('div', {});
    var op = can('operator');
    function load() {
      return Promise.all([api('GET', 'v1/invocations' + query({ status: 'paused', limit: 100 })),
        api('GET', 'v1/invocations' + query({ status: 'failed', limit: 100 })), api('GET', 'v1/alerts' + query({ limit: 50 }))]).then(function (r) {
        clear(paused).appendChild(table(['Invocation', 'Handler', 'Why it is paused', 'Since'], r[0].invocations.map(function (i) {
          return h('tr', {}, h('td', {}, invLink(i.id)), h('td', {}, target(i)),
            h('td', { class: 'cell', text: i.pause_reason || '' }), h('td', {}, when(i.updated_at)));
        }), 'Nothing is waiting for a decision.'));
        clear(failed).appendChild(table(['Invocation', 'Handler', 'Error', 'When'], r[1].invocations.map(function (i) {
          var err = i.error || {};
          return h('tr', {}, h('td', {}, invLink(i.id)), h('td', {}, target(i)),
            h('td', { class: 'cell' }, err.code ? h('span', { class: 'mono', text: err.code + '  ' }) : null, brief(err.message || '')),
            h('td', {}, when(i.completed_at || i.updated_at)));
        }), 'Nothing has failed.'));
        clear(sent);
        add(sent, [h('p', { class: 'muted', text: r[2].addresses
          ? 'Alerts go to ' + r[2].addresses + (r[2].addresses === 1 ? ' address' : ' addresses') + ' set on this server. One that cannot be delivered is tried again.'
          : 'No address is set on this server, so alerts are only listed here. Set VSRT_ALERT_WEBHOOK or VSRT_ALERT_SLACK_WEBHOOK, or call alert_to().' }),
          table(['Raised', 'Kind', 'Invocation', 'Handler', 'Reason', 'Delivery'], r[2].alerts.map(function (a) {
            var state = a.sent_at ? 'sent' : !r[2].addresses ? 'listed only' : a.attempts >= 8 ? 'given up after ' + a.attempts + ' tries'
              : a.attempts ? 'tried ' + a.attempts + ', will try again' : 'waiting';
            return h('tr', {}, h('td', {}, when(a.at)), h('td', {}, chip(a.kind)), h('td', {}, invLink(a.invocation_id)),
              h('td', { class: 'mono', text: a.service + '.' + a.handler }), h('td', { class: 'cell', text: brief(a.reason) }), h('td', { text: state }));
          }), 'No alerts have been raised.')]);
      });
    }
    add(main, [h('div', { class: 'head' }, h('div', {}, h('h1', { text: 'Needs attention' }),
      h('div', { class: 'muted', text: 'Invocations that stopped and will not continue by themselves.' }))), say,
      h('div', { class: 'panel' }, h('div', { class: 'head' }, h('h2', { text: 'Paused: waiting for a person' }),
        op ? h('div', { class: 'row' }, bulkButton('Resume all', 'resume', { status: 'paused' }, say, load)) : null), paused),
      h('div', { class: 'panel' }, h('div', { class: 'head' }, h('h2', { text: 'Failed' }),
        op ? h('div', { class: 'row' }, bulkButton('Start all again', 'restart', { status: 'failed' }, say, load)) : null), failed),
      h('div', { class: 'panel' }, h('h2', { text: 'Alerts' }), sent)]);
    every(load);
  }

  // ------------------------------------------------------------ schedules

  function schedulesView(main) {
    var say = messages();
    var list = h('div', {});
    var name = h('input', { type: 'text', placeholder: 'morning-report' });
    var handler = h('select', {}, handlers.map(function (x, n) { return h('option', { value: n, text: x.service + '.' + x.handler }); }));
    var cron = h('input', { type: 'text', placeholder: '0 7 * * mon-fri', class: 'mono' });
    var everyS = h('input', { type: 'number', min: '1', step: 'any', placeholder: '300' });
    var tz = h('input', { type: 'text', placeholder: 'UTC' });
    var key = h('input', { type: 'text' });
    var input = h('textarea', { rows: 2, placeholder: '{"region": "eu"}' });
    var overlap = h('select', {}, h('option', { value: 'allow', text: 'start anyway' }), h('option', { value: 'skip', text: 'leave that time out' }));
    function act(method, path, body, done) {
      api(method, path, body).then(function () { say.say('ok', done); load(); }).catch(function (e) { say.say('bad', e.message); });
    }
    function load() {
      return api('GET', 'v1/schedules').then(function (r) {
        clear(list).appendChild(table(['Name', 'Starts', 'When', 'Next', 'Last', ''], r.schedules.map(function (s) {
          var at = 'v1/schedules/' + seg(s.name) + query({ namespace: ns ? '' : s.namespace });
          return h('tr', {}, h('td', {}, h('b', { text: s.name }), s.namespace !== 'default' ? h('div', { class: 'muted', text: s.namespace }) : null),
            h('td', { class: 'mono', text: s.service + '.' + s.handler + (s.obj_key ? ' [' + s.obj_key + ']' : '') }),
            h('td', {}, s.cron ? [h('span', { class: 'mono', text: s.cron }), ' ', h('span', { class: 'muted', text: s.tz || 'UTC' })]
              : 'every ' + s.every + ' s', s.overlap === 'skip' ? h('div', { class: 'muted', text: 'skips a time if the last run is still going' }) : null),
            h('td', {}, s.paused ? chip('paused') : when(s.next_at)),
            h('td', {}, s.last_id ? [invLink(s.last_id), ' ', when(s.last_at)] : h('span', { class: 'muted', text: 'not yet' })),
            h('td', {}, h('div', { class: 'row' },
              can('operator') ? h('button', { type: 'button', text: s.paused ? 'Resume' : 'Hold', onclick: function () {
                var i = at.indexOf('?');
                act('POST', (i < 0 ? at : at.slice(0, i)) + '/' + (s.paused ? 'resume' : 'pause') + (i < 0 ? '' : at.slice(i)), undefined,
                  s.paused ? 'Resumed. It carries on from now.' : 'Held.');
              } }) : null,
              can('admin') ? twice('Remove', 'Remove this schedule?', function () { act('DELETE', at, undefined, 'Schedule removed.'); }) : null)));
        }), 'No schedules are set.'));
      });
    }
    add(main, [h('div', { class: 'head' }, h('div', {}, h('h1', { text: 'Schedules' }),
      h('div', { class: 'muted', text: 'Handlers started at set times. Each time starts the handler once, however many workers run. ' +
        'Times missed while nothing was running are not made up.' }))), say, h('div', { class: 'panel' }, list),
      can('admin') && handlers.length ? h('form', { class: 'panel', onsubmit: function (e) {
        e.preventDefault();
        var x = handlers[handler.value];
        try {
          if (!name.value.trim()) throw new Error('Give the schedule a name');
          if (!!cron.value.trim() === !!everyS.value) throw new Error('Give a cron line or a number of seconds, one of them');
          var body = { service: x.service, handler: x.handler, input: parseJson(input.value, 'The input'), overlap: overlap.value };
          if (cron.value.trim()) { body.cron = cron.value.trim(); if (tz.value.trim()) body.tz = tz.value.trim(); }
          else body.every = parseFloat(everyS.value);
          if (key.value.trim()) body.key = key.value.trim();
          act('PUT', 'v1/schedules/' + seg(name.value.trim()), body, 'Schedule saved.');
        } catch (err) { say.say('bad', err.message); }
      } }, h('h2', { text: 'Set a schedule' }),
        h('div', { class: 'form gap' }, field('Name', name), field('Handler', handler), field('Key (entities and workflows)', key)),
        h('div', { class: 'form gap' }, field('Cron: minute hour day month weekday', cron), field('Time zone for cron', tz),
          field('Or every this many seconds', everyS), field('If the last run has not ended', overlap)),
        h('div', { class: 'field' }, field('Input (JSON, optional)', input)),
        h('button', { class: 'primary', type: 'submit', text: 'Save' })) : null]);
    every(load);
  }

  // --------------------------------------------------------------- detail

  function waitingFor(id, e) {
    var d = e.data || {};
    if (e.kind === 'sleep') return ['a timer, due ', when(d.wake_at)];
    if (e.kind === 'signal') {
      var what = e.name.indexOf('__cb') === 0
        ? ['an answer to callback ', h('span', { class: 'mono', text: id + '.cb' + e.name.slice(4) })]
        : ['the signal ', h('b', { text: e.name })];
      return what.concat(d.deadline ? [', until ', when(d.deadline)] : []);
    }
    if (e.kind === 'call' || e.kind === 'attach') return ['invocation ', d.child_id ? invLink(d.child_id) : ''];
    if (e.kind === 'promise') return ['the promise ', h('b', { text: e.name })];
    if (e.kind === 'step' && d.started) return ['a decision on the step ', h('b', { text: e.name })];
    if (e.kind === 'step' && (d.memo_started || []).length) return ['a decision on ', h('b', { text: d.memo_started.join(', ') }), ' inside the step ', h('b', { text: e.name })];
    if (e.kind === 'step') return ['another try of the step ', h('b', { text: e.name }), ' (' + (d.attempts || 0) + ' failed so far)'];
    return [e.kind + ' ' + e.name];
  }

  function detail(main, id) {
    var say = messages();
    var title = h('div', {});
    var actions = h('div', { class: 'row' });
    var facts = h('div', {});
    var decide = h('div', {});
    var decideKey = '';
    var journal = h('div', {});
    var io = h('div', { class: 'cols gap' });
    var children = h('div', {});
    var base = 'v1/invocations/' + seg(id);
    var outText = h('pre', { class: 'json' });
    var outPanel = h('div', { class: 'panel', hidden: true }, h('h2', { text: 'Live output' }), outText);

    /* What the handler sends with ctx.emit, as it arrives: a model's words, progress. */
    function follow() {
      live = new AbortController();
      var headers = { Accept: 'text/event-stream' };
      if (token) headers['Authorization'] = 'Bearer ' + token;
      fetch(base + '/stream', { headers: headers, signal: live.signal }).then(function (r) {
        if (!r.ok || !r.body) return;
        var reader = r.body.getReader(), decoder = new TextDecoder(), buffer = '';
        function show(data) {
          outPanel.hidden = false;
          var stick = outText.scrollTop + outText.clientHeight >= outText.scrollHeight - 4;
          if (data && data.type === 'text' && typeof data.text === 'string') outText.appendChild(document.createTextNode(data.text));
          else outText.appendChild(h('div', { class: 'muted', text: typeof data === 'string' ? data : JSON.stringify(data) }));
          if (stick) outText.scrollTop = outText.scrollHeight;
        }
        function pump() {
          return reader.read().then(function (x) {
            if (x.done) return;
            buffer += decoder.decode(x.value, { stream: true });
            var cut;
            while ((cut = buffer.indexOf('\n\n')) >= 0) {
              var block = buffer.slice(0, cut);
              buffer = buffer.slice(cut + 2);
              block.split('\n').forEach(function (line) {
                if (line.indexOf('data: ') !== 0 || block.indexOf('event: end') === 0) return;
                try { show(JSON.parse(line.slice(6)).data); } catch (e) { /* not an event of ours */ }
              });
            }
            return pump();
          });
        }
        return pump();
      }).catch(function () {});
    }

    function act(path, body, done) {
      api('POST', base + '/' + path, body).then(function () { say.say('ok', done); refresh(); })
        .catch(function (e) { say.say('bad', e.message); });
    }

    var sigName = h('input', { type: 'text', placeholder: 'approved' });
    var sigBody = h('textarea', { placeholder: '{"by": "sam"}', rows: 2 });
    var signalForm = h('form', { class: 'panel', onsubmit: function (e) {
      e.preventDefault();
      try {
        if (!sigName.value.trim()) throw new Error('Give the signal a name');
        act('signals/' + seg(sigName.value.trim()), parseJson(sigBody.value, 'The payload'), 'Signal sent.');
      } catch (err) { say.say('bad', err.message); }
    } }, h('h2', { text: 'Send a signal' }),
      h('div', { class: 'form' }, field('Name', sigName), field('Payload (JSON, optional)', sigBody),
        h('div', {}, h('button', { type: 'submit', text: 'Send' }))));

    add(main, [
      h('div', { class: 'head' }, title, actions), say,
      h('div', { class: 'panel' }, facts), decide, outPanel, io,
      h('div', { class: 'panel' }, h('h2', { text: 'Journal: what it has done' }), journal),
      h('div', { class: 'panel' }, h('h2', { text: 'Invocations it called' }), children),
      signalForm
    ]);

    function decideForm(e, memo) {
      var value = h('textarea', { placeholder: '"sent"', rows: 2 });
      var reason = h('input', { type: 'text', placeholder: 'it did not go out', style: 'width:100%' });
      function send(body, done) { if (memo) body.memo = memo; act('steps/' + e.idx, body, done); }
      return h('div', { class: 'panel' }, h('h2', { text: memo ? 'Decide "' + memo + '" inside the step "' + e.name + '"'
        : 'Decide the step "' + e.name + '"' }),
        h('p', { text: 'This ' + (memo ? 'action' : 'step') + ' must never happen twice. It was started, but its result was not recorded, so the ' +
          'runtime cannot know whether it happened. Check the outside system, then choose.' }),
        h('div', { class: 'decide' }, field('It happened. Its result was (JSON):', value),
          h('div', { style: 'margin-top:8px' }, h('button', { type: 'button', class: 'primary', text: 'Record the result and continue',
            onclick: function () {
              try { send({ action: 'complete', value: parseJson(value.value, 'The result') }, 'Recorded. The invocation continues.'); }
              catch (err) { say.say('bad', err.message); }
            } }))),
        h('div', { class: 'decide' }, field('It did not happen. Reason:', reason),
          h('div', { class: 'row', style: 'margin-top:8px' },
            h('button', { type: 'button', text: 'Mark it failed (the handler can react)', onclick: function () {
              send({ action: 'fail', message: reason.value.trim() }, 'Marked as failed. The invocation continues.');
            } }),
            twice(memo ? 'Run it again' : 'Run the step again', 'Run it again?', function () { send({ action: 'retry' }, 'It will run again.'); }))));
    }

    function refresh() {
      return Promise.all([api('GET', base), api('GET', base + '/journal'),
        api('GET', 'v1/invocations' + query({ parent: id, limit: 100 }))]).then(function (r) {
        var inv = r[0], entries = r[1].entries;
        var ended = ['completed', 'failed', 'cancelled', 'killed'].indexOf(inv.status) >= 0;
        clear(title);
        add(title, [h('h1', {}, target(inv)), h('div', { class: 'row' }, chip(inv.status), h('span', { class: 'mono muted', text: inv.id }))]);

        clear(actions);
        if (ended && can('operator') && inv.handler !== 'run') {
          actions.appendChild(h('button', { type: 'button', text: 'Start again as new', onclick: function () {
            api('POST', base + '/restart').then(function (r) { location.hash = '#/invocations/' + seg(r.invocation.id); })
              .catch(function (e) { say.say('bad', e.message); });
          } }));
        }
        if (!ended && can('operator')) {
          if (inv.status === 'paused') actions.appendChild(h('button', { type: 'button', class: 'primary', text: 'Resume',
            onclick: function () { act('resume', undefined, 'Resumed.'); } }));
          else actions.appendChild(h('button', { type: 'button', text: 'Pause',
            onclick: function () { act('pause', { reason: 'paused from the console' }, 'Pause asked for.'); } }));
          actions.appendChild(twice('Cancel', 'Cancel it? Its handler may undo its work.', function () { act('cancel', undefined, 'Cancel asked for.'); }));
          actions.appendChild(twice('Kill', 'Kill it now, with no clean-up?', function () { act('kill', undefined, 'Killed.'); }));
        }
        signalForm.hidden = ended || !can('operator');

        var waits = entries.filter(function (e) { return e.status === 'pending'; });
        clear(facts).appendChild(h('dl', { class: 'kv' },
          inv.status === 'paused' ? [h('dt', { text: 'Paused because' }), h('dd', { text: inv.pause_reason || 'no reason given' })] : null,
          !ended && waits.length ? [h('dt', { text: 'Waiting for' }), h('dd', {}, waits.map(function (e) { return h('div', {}, waitingFor(id, e)); }))] : null,
          inv.cancel_requested && !ended ? [h('dt', { text: 'Cancel' }), h('dd', { text: 'asked for; the handler is undoing its work or has not reached a step yet' })] : null,
          inv.namespace && inv.namespace !== 'default' ? [h('dt', { text: 'Namespace' }), h('dd', { text: inv.namespace })] : null,
          inv.tags && Object.keys(inv.tags).length ? [h('dt', { text: 'Tags' }), h('dd', {}, Object.keys(inv.tags).map(function (k) {
            return h('a', { class: 'chip', href: '#/invocations' + query({ tag: k + ':' + inv.tags[k] }), text: k + ':' + inv.tags[k] });
          }))] : null,
          inv.generation ? [h('dt', { text: 'Restarts as new' }), h('dd', { text: inv.generation + (inv.generation === 1 ? ' time' : ' times') + ' (its journal starts again each time)' })] : null,
          inv.tokens_in || inv.tokens_out ? [h('dt', { text: 'Model use' }), h('dd', { text: (inv.tokens_in + inv.tokens_out).toLocaleString() + ' tokens'
            + (inv.cost ? ', cost ' + inv.cost.toFixed(4) : '') + (inv.budget ? '; budget ' + JSON.stringify(inv.budget) : '') })] : null,
          !(inv.tokens_in || inv.tokens_out) && inv.budget ? [h('dt', { text: 'Budget' }), h('dd', { text: JSON.stringify(inv.budget) })] : null,
          h('dt', { text: 'Started' }), h('dd', {}, when(inv.created_at)),
          h('dt', { text: 'Last change' }), h('dd', {}, when(inv.updated_at)),
          ended ? [h('dt', { text: 'Ended' }), h('dd', {}, when(inv.completed_at))] : null,
          inv.status === 'ready' && inv.next_run_at * 1000 > Date.now() ? [h('dt', { text: 'Runs next' }), h('dd', {}, when(inv.next_run_at))] : null,
          h('dt', { text: 'Tries' }), h('dd', { text: (inv.attempt || 0) + 1 }),
          inv.handler_version ? [h('dt', { text: 'Handler version' }), h('dd', { text: inv.handler_version })] : null,
          inv.retention ? [h('dt', { text: ended ? 'Removed' : 'Kept after it ends for' }),
            h('dd', {}, ended && inv.completed_at ? when(inv.completed_at + inv.retention) : Math.round(inv.retention / 3600) + ' h')] : null,
          inv.parent_id ? [h('dt', { text: 'Called by' }), h('dd', {}, invLink(inv.parent_id))] : null,
          inv.idempotency_key ? [h('dt', { text: 'Idempotency key' }), h('dd', { class: 'mono', text: inv.idempotency_key })] : null,
          inv.limits && inv.limits.length ? [h('dt', { text: 'Limits it runs under' }), h('dd', { class: 'mono', text: inv.limits.join(', ') })] : null));

        var unknown = inv.status === 'paused' && can('operator') ? entries.filter(function (e) {
          return e.kind === 'step' && e.status === 'pending' && e.data && (e.data.started || (e.data.memo_started || []).length);
        }) : [];
        var keyNow = unknown.map(function (e) { return e.idx + ':' + (e.data.memo_started || []).join('|'); }).join(',');
        if (keyNow !== decideKey) {          // keep what the person is typing between refreshes
          decideKey = keyNow;
          clear(decide);
          unknown.forEach(function (e) {
            if (e.data.started) decide.appendChild(decideForm(e, null));
            else (e.data.memo_started || []).forEach(function (m) { decide.appendChild(decideForm(e, m)); });
          });
        }

        clear(io);
        add(io, [h('div', { class: 'panel' }, h('h2', { text: 'Input' }), json(inv.input)),
          h('div', { class: 'panel' }, h('h2', { text: inv.error && inv.status !== 'completed' ? 'Error' : 'Result' }),
            inv.status === 'completed' ? json(inv.result) : inv.error ? json(inv.error) : h('span', { class: 'muted', text: 'not finished' }))]);

        clear(journal).appendChild(table(['#', 'What', 'Name', 'State', 'Detail', 'When'], entries.map(function (e) {
          var detailText = e.status === 'done' ? brief(e.value) : e.error ? brief(e.error.message || e.error) : brief(e.data);
          var full = e.status === 'done' ? e.value : (e.error || e.data);
          var cell = h('td', { class: 'cell mono' });
          if (full !== null && full !== undefined && JSON.stringify(full).length > 160) {
            cell.appendChild(h('details', {}, h('summary', { text: detailText }), json(full)));
          } else cell.textContent = detailText;
          return h('tr', {}, h('td', { text: e.idx }), h('td', { text: KIND[e.kind] || e.kind }),
            h('td', { class: 'mono', text: e.name }), h('td', {}, chip(e.status)), cell,
            h('td', {}, when(e.completed_at || e.created_at)));
        }), 'Nothing yet.'));

        clear(children).appendChild(table(['Invocation', 'Handler', 'Status', 'Last change'], r[2].invocations.map(function (c) {
          return h('tr', {}, h('td', {}, invLink(c.id)), h('td', {}, target(c)), h('td', {}, chip(c.status)), h('td', {}, when(c.updated_at)));
        }), 'None.'));
      }).catch(function (e) {
        if (e.message !== 'sign in needed') { stop(); say.say('bad', e.message); }
      });
    }
    every(refresh);
    follow();              // after every(): starting the refresh closes any stream left from the page before
  }

  var KIND = { step: 'step', sleep: 'timer', signal: 'wait for signal', call: 'call', send: 'send', attach: 'attach',
    any: 'wait for any', all: 'wait for all', state_get: 'read state', state_set: 'write state', state_delete: 'delete state',
    state_clear: 'clear state', state_keys: 'list state', promise: 'wait for promise', promise_settle: 'settle promise',
    promise_peek: 'look at promise', signal_out: 'send signal' };

  // ---------------------------------------------------------------- start

  function startOne(main) {
    var say = messages();
    var handler = h('select', {}, handlers.map(function (x, n) {
      return h('option', { value: n, text: x.service + '.' + x.handler + '  (' + x.kind + ')' });
    }));
    var key = h('input', { type: 'text' });
    var keyField = field('Key', key);
    var input = h('textarea', { placeholder: '{"customer": "acme"}', rows: 5 });
    var idem = h('input', { type: 'text' });
    var limits = h('input', { type: 'text', placeholder: 'tenant:acme, model:large' });
    var delay = h('input', { type: 'number', min: '0', step: 'any' });
    function show() { keyField.hidden = !(handlers[handler.value] || {}).needs_key; }
    handler.addEventListener('change', show);
    add(main, [h('div', { class: 'head' }, h('h1', { text: 'Start an invocation' })), say,
      handlers.length ? h('form', { class: 'panel', onsubmit: function (e) {
        e.preventDefault();
        var x = handlers[handler.value];
        try {
          var body = parseJson(input.value, 'The input');
          if (x.needs_key && !key.value.trim()) throw new Error('This handler needs a key');
          var path = 'v1/invoke/' + seg(x.service) + '/' + seg(x.handler) + query({
            key: x.needs_key ? key.value.trim() : '', delay: delay.value,
            limit: limits.value.split(',').map(function (s) { return s.trim(); }).filter(Boolean) });
          api('POST', path, body, idem.value.trim() ? { 'Idempotency-Key': idem.value.trim() } : {})
            .then(function (inv) { location.hash = '#/invocations/' + seg(inv.id); })
            .catch(function (err) { say.say('bad', err.message); });
        } catch (err) { say.say('bad', err.message); }
      } },
        h('div', { class: 'form gap' }, field('Handler', handler), keyField),
        h('div', { class: 'field' }, field('Input (JSON; leave empty for none)', input)),
        h('div', { class: 'form gap' }, field('Idempotency key (optional)', idem), field('Limit scopes (optional)', limits),
          field('Delay in seconds (optional)', delay)),
        h('button', { class: 'primary', type: 'submit', text: 'Start' }))
        : h('div', { class: 'panel empty', text: 'No handlers are registered in this server.' })]);
    show();
  }

  // ---------------------------------------------------------------- state

  function state(main, params) {
    var say = messages();
    var keyed = [];
    handlers.forEach(function (x) { if (x.needs_key && keyed.indexOf(x.service) < 0) keyed.push(x.service); });
    var service = h('select', {}, keyed.map(function (s) { return h('option', { value: s, text: s, selected: params.service === s }); }));
    var key = h('input', { type: 'text', value: params.key || '' });
    var out = h('div', {});
    var recent = h('div', { class: 'row' });
    add(main, [h('div', { class: 'head' }, h('div', {}, h('h1', { text: 'State' }),
      h('div', { class: 'muted', text: 'The values an entity or a workflow keeps for one key.' }))), say,
      keyed.length ? [h('form', { class: 'panel form', onsubmit: function (e) {
        e.preventDefault();
        location.hash = '#/state' + query({ service: service.value, key: key.value.trim() });
      } }, field('Entity or workflow', service), field('Key', key), h('div', {}, h('button', { class: 'primary', type: 'submit', text: 'Show' }))),
        h('div', { class: 'panel' }, h('h2', { text: 'Keys used lately' }), recent), out]
        : h('div', { class: 'panel empty', text: 'This server has no entities or workflows.' })]);
    if (!keyed.length) return;
    function keys() {
      api('GET', 'v1/invocations' + query({ service: service.value, limit: 200 })).then(function (r) {
        var seen = [];
        r.invocations.forEach(function (i) { if (i.key && seen.indexOf(i.key) < 0 && seen.length < 30) seen.push(i.key); });
        clear(recent);
        add(recent, seen.length ? seen.map(function (k) {
          return h('a', { class: 'mono', href: '#/state' + query({ service: service.value, key: k }), text: k });
        }) : h('span', { class: 'muted', text: 'None yet.' }));
      }).catch(function () {});
    }
    service.addEventListener('change', keys);
    keys();
    if (params.service && params.key) {
      api('GET', 'v1/state/' + seg(params.service) + '/' + seg(params.key)).then(function (r) {
        var names = Object.keys(r.state);
        clear(out).appendChild(h('div', { class: 'panel' },
          h('h2', { text: params.service + ' [' + params.key + ']' }),
          names.length ? json(r.state) : h('div', { class: 'empty', text: 'Nothing is stored for this key.' }),
          h('p', { style: 'margin-top:12px' }, h('a', { href: '#/invocations' + query({ service: params.service, key: params.key }),
            text: 'Invocations for this key' })),
          can('admin') ? h('div', { class: 'row' }, twice('Erase everything kept for this key',
            'Erase its state, ended invocations and journals? This cannot be undone.', function () {
              api('DELETE', 'v1/state/' + seg(params.service) + '/' + seg(params.key)).then(function (d) {
                say.say('ok', 'Erased: ' + d.erased.invocations + ' invocations and the state of this key.');
                clear(out);
              }).catch(function (e) { say.say('bad', e.message); });
            }), h('span', { class: 'muted', text: 'For a request to delete a person\'s data. Refused while an invocation for the key is still going.' })) : null));
      }).catch(function (e) { say.say('bad', e.message); });
    }
  }

  // --------------------------------------------------------------- limits

  function limitsView(main) {
    var say = messages();
    var list = h('div', {});
    var scope = h('input', { type: 'text', placeholder: 'tenant:acme  or  tenant:*' });
    var most = h('input', { type: 'number', min: '0', step: '1' });
    var count = h('input', { type: 'number', min: '0', step: '1' });
    var secs = h('input', { type: 'number', min: '0', step: 'any', placeholder: '60' });
    function load() {
      return api('GET', 'v1/limits').then(function (r) {
        clear(list).appendChild(limitTable(r.limits, !can('admin') ? null : function (s) {
          api('DELETE', 'v1/limits/' + seg(s)).then(function () { say.say('ok', 'Limit removed.'); load(); })
            .catch(function (e) { say.say('bad', e.message); });
        }));
      });
    }
    add(main, [h('div', { class: 'head' }, h('div', {}, h('h1', { text: 'Limits' }),
      h('div', { class: 'muted', text: 'How many invocations may run at once, or start per period, under a scope. ' +
        'An invocation names its scopes when it starts. "tenant:*" covers every scope beginning "tenant:" that has no limit of its own.' }))),
      say, h('div', { class: 'panel' }, list),
      !can('admin') ? null : h('form', { class: 'panel', onsubmit: function (e) {
        e.preventDefault();
        var body = {};
        if (most.value !== '') body.max_concurrent = parseInt(most.value, 10);
        if (count.value !== '') body.rate = { count: parseInt(count.value, 10), seconds: parseFloat(secs.value || '60') };
        if (!scope.value.trim()) return say.say('bad', 'Name the scope');
        api('PUT', 'v1/limits/' + seg(scope.value.trim()), body).then(function () { say.say('ok', 'Limit saved.'); load(); })
          .catch(function (err) { say.say('bad', err.message); });
      } }, h('h2', { text: 'Set a limit' }),
        h('div', { class: 'form gap' }, field('Scope', scope), field('At most this many at once', most),
          field('At most this many starts', count), field('in this many seconds', secs)),
        h('button', { class: 'primary', type: 'submit', text: 'Save' }))]);
    every(load);
  }

  // ------------------------------------------------------------ approvals

  function approvalCard(a, say, reload) {
    var op = can('operator') && a.status === 'open';
    var comment = h('input', { type: 'text', style: 'width:100%', placeholder: 'A comment (optional)', 'aria-label': 'Comment' });
    var to = h('input', { type: 'text', style: 'width:100%', placeholder: 'Hand to (names or groups, comma separated)', 'aria-label': 'Hand to' });
    function decide(d) {
      api('POST', 'v1/approvals/' + seg(a.id) + '/decide', { decision: d, comment: comment.value.trim() || null })
        .then(function () { say.say('ok', (d === 'approved' ? 'Approved: ' : 'Rejected: ') + a.title); reload(); })
        .catch(function (e) { say.say('bad', e.message); });
    }
    function hand() {
      var names = to.value.split(',').map(function (x) { return x.trim(); }).filter(Boolean);
      if (!names.length) return say.say('bad', 'Name who it goes to');
      api('POST', 'v1/approvals/' + seg(a.id) + '/delegate', { to: names })
        .then(function () { say.say('ok', 'Handed to ' + names.join(', ')); reload(); })
        .catch(function (e) { say.say('bad', e.message); });
    }
    return h('div', { class: 'panel', id: 'ap-' + a.id },
      h('div', { class: 'row' }, h('h2', { class: 'grow', style: 'text-transform:none;font-size:1.1em;letter-spacing:0', text: a.title }),
        h('span', { class: 'chip ' + (a.status === 'open' ? 'paused' : a.status === 'approved' ? 'completed' : 'cancelled'), text: a.status })),
      h('div', { class: 'muted' }, 'For ' + (a.assignees.length ? a.assignees.join(', ') : 'anyone') + ' · asked ', when(a.created_at), ' · ',
        invLink(a.invocation_id),
        a.due_at && a.status === 'open' ? [' · expires ', when(a.due_at)] : null,
        a.level ? ' · escalated ' + a.level + (a.level === 1 ? ' time' : ' times') : null),
      a.detail !== null && a.detail !== undefined ? json(a.detail) : null,
      a.status !== 'open' ? h('p', { class: 'muted', text: 'Decided by ' + (a.decided_by || 'no one') + (a.comment ? ': ' + a.comment : '') }) : null,
      op ? h('div', { class: 'row', style: 'margin-top:10px' }, h('div', { class: 'grow' }, comment),
        h('button', { class: 'primary', type: 'button', text: 'Approve', onclick: function () { decide('approved'); } }),
        h('button', { class: 'danger', type: 'button', text: 'Reject', onclick: function () { decide('rejected'); } })) : null,
      op ? h('div', { class: 'row', style: 'margin-top:8px' }, h('div', { class: 'grow' }, to),
        h('button', { type: 'button', text: 'Hand over', onclick: hand })) : null);
  }

  function approvalsView(main, params, one) {
    var say = messages(), list = h('div', {});
    var mine = params.mine !== '0', all = params.status === 'all';
    function setHash(o) { location.hash = '#/approvals' + query(o); }
    function load() {
      if (one) return api('GET', 'v1/approvals/' + seg(one)).then(function (r) {
        clear(list).appendChild(approvalCard(r.approval, say, load));
      }).catch(function (e) { clear(list).appendChild(note('bad', e.message)); });
      return api('GET', 'v1/approvals' + query({ status: all ? '' : 'open', mine: mine ? '1' : '', limit: 100 })).then(function (r) {
        clear(list);
        if (!r.approvals.length) list.appendChild(h('p', { class: 'muted', text: mine ? 'Nothing is waiting for you.' : 'Nothing is waiting for a decision.' }));
        r.approvals.forEach(function (a) { list.appendChild(approvalCard(a, say, load)); });
      });
    }
    add(main, [h('div', { class: 'head' }, h('div', {}, h('h1', { text: 'Approvals' }),
      h('div', { class: 'muted', text: 'Work that stopped to ask a person. A decision continues the run at once.' })),
      one ? h('a', { href: '#/approvals', text: 'All approvals' }) : h('div', { class: 'row' },
        h('label', {}, h('input', { type: 'checkbox', checked: mine, onchange: function (e) { setHash({ mine: e.target.checked ? '' : '0', status: params.status }); } }), ' Only mine'),
        h('label', {}, h('input', { type: 'checkbox', checked: all, onchange: function (e) { setHash({ mine: params.mine, status: e.target.checked ? 'all' : '' }); } }), ' Include decided'))),
      say, list]);
    every(load);
  }

  // -------------------------------------------------------------- budgets

  function budgetsView(main) {
    var say = messages(), list = h('div', {}), usageBox = h('div', {});
    var scope = h('input', { type: 'text', placeholder: 'namespace:acme or tenant:*' });
    var tokens = h('input', { type: 'number', min: '1', placeholder: 'tokens' });
    var cost = h('input', { type: 'number', min: '0', step: 'any', placeholder: 'cost' });
    var period = h('select', {}, ['hour', 'day', 'week', 'month', 'total'].map(function (p) { return h('option', { value: p, text: p, selected: p === 'day' }); }));
    function load() {
      return Promise.all([api('GET', 'v1/budgets'), api('GET', 'v1/usage' + query({ since: Date.now() / 1000 - 86400 }))]).then(function (r) {
        clear(list).appendChild(table(['Scope', 'Per', 'Tokens used', 'Cost used', ''], r[0].budgets.map(function (b) {
          var used = b.used.tokens_in + b.used.tokens_out;
          var over = (b.max_tokens && used >= b.max_tokens) || (b.max_cost && b.used.cost >= b.max_cost);
          return h('tr', {}, h('td', { class: 'mono', text: b.scope }), h('td', { text: b.period }),
            h('td', { text: used.toLocaleString() + ' of ' + (b.max_tokens ? b.max_tokens.toLocaleString() : 'no limit') + (over ? ' — reached' : '') }),
            h('td', { text: b.used.cost.toFixed(4) + ' of ' + (b.max_cost !== null && b.max_cost !== undefined ? b.max_cost : 'no limit') }),
            h('td', {}, can('admin') ? h('button', { type: 'button', text: 'Remove', onclick: function () {
              api('DELETE', 'v1/budgets/' + seg(b.scope)).then(function () { say.say('ok', 'Budget removed.'); load(); }).catch(function (e) { say.say('bad', e.message); });
            } }) : null));
        }), 'No budget is set.'));
        var by = {};
        r[1].usage.forEach(function (u) { var x = by[u.scope] || (by[u.scope] = { i: 0, o: 0, c: 0 }); x.i += u.tokens_in; x.o += u.tokens_out; x.c += u.cost; });
        clear(usageBox).appendChild(table(['Scope', 'Tokens in', 'Tokens out', 'Cost'], Object.keys(by).sort().map(function (k) {
          return h('tr', {}, h('td', { class: 'mono', text: k }), h('td', { text: by[k].i.toLocaleString() }), h('td', { text: by[k].o.toLocaleString() }), h('td', { text: by[k].c.toFixed(4) }));
        }), 'No model use recorded in the last day.'));
      }).catch(function (e) { clear(list).appendChild(note('bad', e.message)); });
    }
    add(main, [h('div', { class: 'head' }, h('div', {}, h('h1', { text: 'Budgets' }),
      h('div', { class: 'muted', text: 'What model calls may spend. A run that reaches a budget pauses at its next step and raises a notice; raise the budget and resume it. ' +
        'A run can also carry a budget of its own, shown on its page.' }))),
      say, h('div', { class: 'panel' }, list), h('h2', { text: 'Used in the last day' }), h('div', { class: 'panel' }, usageBox),
      !can('admin') ? null : h('form', { class: 'panel', onsubmit: function (e) {
        e.preventDefault();
        if (!scope.value.trim()) return say.say('bad', 'Name the scope');
        var body = { period: period.value };
        if (tokens.value !== '') body.tokens = parseInt(tokens.value, 10);
        if (cost.value !== '') body.cost = parseFloat(cost.value);
        api('PUT', 'v1/budgets/' + seg(scope.value.trim()), body).then(function () { say.say('ok', 'Budget saved.'); load(); })
          .catch(function (err) { say.say('bad', err.message); });
      } }, h('h2', { text: 'Set a budget' }),
        h('div', { class: 'form gap' }, field('Scope', scope), field('Tokens', tokens), field('Cost', cost), field('Per', period)),
        h('button', { class: 'primary', type: 'submit', text: 'Save' }))]);
    every(load);
  }

  // ---------------------------------------------------------------- audit

  function audit(main, params) {
    var list = h('div', {});
    add(main, [h('div', { class: 'head' }, h('div', {}, h('h1', { text: 'Audit trail' }),
      h('div', { class: 'muted', text: 'Every change, whether made through the API, the command line or Python, with who made it.' +
        (params.target ? ' Showing only ' + params.target + '.' : '') }))),
      h('div', { class: 'panel' }, list)]);
    every(function () {
      return api('GET', 'v1/audit' + query({ target: params.target, limit: 200 })).then(function (r) {
        clear(list).appendChild(table(['When', 'Who', 'Role', 'What', 'On'], r.entries.map(function (e) {
          var isInv = e.target && /^[0-9a-f]{32}$|^wf-/.test(e.target);
          return h('tr', {}, h('td', {}, when(e.at)), h('td', { text: e.actor }), h('td', { text: e.role || '' }),
            h('td', { text: e.action }), h('td', {}, isInv ? invLink(e.target) : h('span', { class: 'mono', text: e.target || '' })));
        }), 'Nothing has been changed yet.'));
      });
    });
  }

  // --------------------------------------------------------------- router

  function route() {
    stop();
    var hash = location.hash.replace(/^#\/?/, '');
    var q = hash.indexOf('?');
    var path = (q < 0 ? hash : hash.slice(0, q)).split('/').map(decodeURIComponent);
    var params = {};
    if (q >= 0) hash.slice(q + 1).split('&').forEach(function (p) {
      var i = p.indexOf('=');
      if (i > 0) params[decodeURIComponent(p.slice(0, i))] = decodeURIComponent(p.slice(i + 1));
    });
    var section = path[0] || '';
    var main = shell(section);
    if (section === 'invocations' && path[1]) detail(main, path[1]);
    else if (section === 'invocations') invocations(main, params);
    else if (section === 'attention') attention(main);
    else if (section === 'schedules') schedulesView(main);
    else if (section === 'start') startOne(main);
    else if (section === 'state') state(main, params);
    else if (section === 'limits') limitsView(main);
    else if (section === 'approvals') approvalsView(main, params, path[1]);
    else if (section === 'budgets') budgetsView(main);
    else if (section === 'audit' && can('admin')) audit(main, params);
    else overview(main);
    window.scrollTo(0, 0);
  }

  function start() {
    Promise.all([api('GET', 'v1/handlers'), api('GET', 'v1/whoami')]).then(function (r) {
      handlers = r[0].handlers;
      me = r[1];
      if (ns && !me.all_namespaces && (me.namespaces || []).indexOf(ns) < 0) { ns = ''; sessionStorage.removeItem('vsrt_ns'); }
      route();
    }).catch(function (e) {
      if (e.message !== 'sign in needed') clear(app).appendChild(h('div', { class: 'panel login' },
        note('bad', 'The console could not reach the server: ' + e.message)));
    });
  }

  window.addEventListener('hashchange', function () { if (app.querySelector('.shell')) route(); });
  start();
})();
