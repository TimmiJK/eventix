import { api, currentSession, endSession, listenForSessionEnd, login, logout, restoreSession } from './api.js';
import {
  action, authView, bookingView, card, categories, categoryOf, demos, e, empty, errorBox, eventView, field, footer,
  form, formatDate, header, home, icon, loading, organizerApplication, organizerQueue, page, price, slide, statusLabel,
} from './views.js';

const main = document.querySelector('main');
const siteHeader = document.querySelector('#site-header');
const announcements = document.querySelector('#announcement');
const dialog = document.querySelector('#confirmation');
const pageSize = 12;
const uuid = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
const authPages = new Set(['login', 'register', 'verify']);
const privatePages = new Set(['bookings', 'booking', 'account', 'organizer-requests', 'organizer', 'manage']);
const titles = { home: 'Афиша событий', bookings: 'Мои брони', booking: 'Бронирование', account: 'Аккаунт', 'organizer-requests': 'Заявки организаторов', organizer: 'Кабинет организатора', manage: 'Управление событием', event: 'О событии', login: 'Вход', register: 'Регистрация', verify: 'Подтверждение почты' };

let route;
let view;
let controller;
let user;
let verification;
let nextAfterLogin = '';
let emailPrefill = '';
let verified = false;
let countdown;
let signingOut = false;
let pendingSeats;
let restoring = false;
let restoreError;

document.querySelector('#site-footer').innerHTML = footer;

function readRoute() {
  const [path, query] = location.hash.slice(1).split('?', 2);
  const [, name, rawId] = path.split('/');
  let id;
  try { id = decodeURIComponent(rawId || ''); } catch { id = ''; }
  return { name: name || 'home', id, query: new URLSearchParams(query) };
}

function go(path) {
  if (location.hash === path) render();
  else location.hash = path;
}

function paramsURL(values) {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(values)) if (value) params.set(key, value);
  return '#/' + (params.size ? '?' + params : '');
}

function remember(key, id, fields = {}) {
  const account = currentSession()?.userId;
  if (!account) return;
  try {
    const records = saved(key).filter(item => item.id !== id);
    records.unshift({ id, ...fields });
    localStorage.setItem(`eventix.${account}.${key}`, JSON.stringify(records.slice(0, 100)));
  } catch { /* The ID can still be opened directly when browser storage is disabled. */ }
}

function saved(key) {
  try {
    const id = currentSession()?.userId;
    const records = JSON.parse(localStorage.getItem(`eventix.${id}.${key}`) || '[]');
    return Array.isArray(records) ? records.filter(item => item && uuid.test(item.id)) : [];
  } catch { return []; }
}

function removeSaved(key, id) {
  try {
    const account = currentSession()?.userId;
    localStorage.setItem(`eventix.${account}.${key}`, JSON.stringify(saved(key).filter(item => item.id !== id)));
  } catch { /* Optional local history. */ }
}

function announce(message) { announcements.textContent = message; }
function roleCanManage() { return ['organizer', 'admin'].includes(user?.role?.toLowerCase()); }

function confirm(title, copy, label) {
  dialog.innerHTML = `<form method="dialog" class="stack"><h2 id="confirmation-title">${e(title)}</h2><p>${e(copy)}</p>
    <div class="button-row"><button type="submit" class="button outline" value="no" autofocus>Назад</button>
    <button type="submit" class="button primary" value="yes">${e(label)}</button></div></form>`;
  dialog.returnValue = 'no';
  return new Promise(resolve => {
    dialog.addEventListener('close', () => resolve(dialog.returnValue === 'yes'), { once: true });
    dialog.showModal();
  });
}

listenForSessionEnd(() => {
  user = undefined;
  siteHeader.innerHTML = header(route?.name, user);
  if (signingOut || restoring) return;
  if (privatePages.has(route?.name)) {
    nextAfterLogin = location.hash;
    go('#/login');
  }
  announce('Сессия завершена. Войдите снова.');
});

async function render() {
  if (restoring) return;
  controller?.abort();
  controller = new AbortController();
  const { signal } = controller;
  clearInterval(countdown);
  route = readRoute();
  view = { signal, busy: false };
  const { name, id } = route;
  document.title = `${titles[name] || 'Страница не найдена'} — Eventix`;
  siteHeader.innerHTML = header(name, user);
  if (!route.query.has('scroll')) window.scrollTo(0, 0);

  if (privatePages.has(name) && restoreError) {
    main.innerHTML = page(titles[name], '', errorBox(restoreError, 'restore-session'));
    return;
  }
  if (privatePages.has(name) && !currentSession()) {
    nextAfterLogin = location.hash;
    main.innerHTML = page(titles[name], '', empty('Войдите в аккаунт', 'После входа вы сможете продолжить.', '<a class="button primary" href="#/login">Войти</a>'));
    return;
  }
  if (authPages.has(name)) {
    main.innerHTML = name === 'verify' && !verification
      ? page('Подтверждение почты', '', empty('Начните с регистрации', 'Войдите, если уже подтвердили email.', '<a class="button primary" href="#/register">Создать аккаунт</a>'))
      : authView(name, name === 'verify' ? verification.email : emailPrefill, name === 'login' && verified);
    return;
  }
  main.innerHTML = `<div class="container initial-status">${loading('Загружаем…')}</div>`;
  try {
    if (name === 'home') await showHome(signal);
    else if (name === 'event') await showEvent(id, signal);
    else if (name === 'bookings') showBookings();
    else if (name === 'booking' && uuid.test(id)) await showBooking(id, signal);
    else if (name === 'account') await showAccount(signal);
    else if (name === 'organizer-requests') await showOrganizerRequests(view);
    else if (name === 'organizer' && roleCanManage()) showOrganizer();
    else if (name === 'manage' && roleCanManage() && uuid.test(id)) await showManaged(id, signal);
    else main.innerHTML = page('Страница недоступна', '', empty('Здесь ничего нет', 'Выберите событие из афиши.'));
  } catch (error) {
    if (!signal.aborted) main.innerHTML = page(titles[name] || 'Eventix', '', errorBox(error));
  }
}

async function showHome(signal) {
  const cat = categories.find(item => item.key === route.query.get('category')) || categories[0];
  const query = route.query.get('q')?.trim() || '';
  const number = Math.max(1, Number.parseInt(route.query.get('page'), 10) || 1);
  const demo = route.query.get('demo') === '1' || new URLSearchParams(location.search).get('demo') === '1';
  main.innerHTML = home(query, cat.key);
  const results = document.querySelector('#catalog-results');
  const count = document.querySelector('#catalog-count');
  if (route.query.has('scroll')) document.querySelector('#catalog').scrollIntoView();
  let data;
  let error;
  if (!demo) {
    try { data = await api('listEvents', { input: { page: number, pageSize, searchQuery: query || cat.search } }, { signal }); }
    catch (failure) { if (signal.aborted) return; error = failure; }
  }
  if (demo || error) {
    const key = query.toLowerCase();
    const examples = demos.filter(event =>
      (!cat.key || categoryOf(event)?.key === cat.key) && `${event.title} ${event.venue} ${event.description}`.toLowerCase().includes(key));
    count.textContent = 'Демо-афиша';
    const notice = error
      ? `<div class="demo-strip"><span>Каталог сервера недоступен. Показаны примеры событий.</span>${action('retry', 'Повторить подключение', 'outline')}</div>`
      : '<div class="demo-strip"><span>Демо-афиша. Эти события приведены для примера.</span></div>';
    results.innerHTML = notice + (examples.length ? `<div class="card-grid">${examples.map(card).join('')}</div>` : empty('Ничего не найдено', 'Попробуйте другой запрос.', action('reset-search', 'Сбросить поиск')));
    return;
  }
  if (signal.aborted) return;
  count.textContent = `${data.totalCount} в каталоге`;
  const max = Math.max(1, Math.ceil(data.totalCount / data.pageSize));
  const href = p => paramsURL({ q: query, category: cat.key, page: p, scroll: 1 });
  const pager = max > 1 || number > 1 ? `<nav class="pagination" aria-label="Страницы афиши">
    ${number > 1 ? `<a class="button outline" href="${href(number - 1)}">Назад</a>` : ''}
    <span>Страница ${number} из ${max}</span>${number < max ? `<a class="button outline" href="${href(number + 1)}">Далее</a>` : ''}</nav>` : '';
  results.innerHTML = (data.events.length
    ? `<div class="card-grid">${data.events.map(card).join('')}</div>`
    : empty('События не найдены', query || cat.key ? 'Попробуйте другой запрос или категорию.' : 'Опубликованные события появятся здесь.', query || cat.key ? action('reset-search', 'Сбросить поиск') : '<a class="button outline" href="#/?demo=1&scroll=1">Открыть демо-афишу</a>')) + pager;
}

async function showEvent(id, signal) {
  const sample = demos.find(event => event.id === id);
  if (sample) {
    main.innerHTML = eventView(sample, true);
    return;
  }
  if (!uuid.test(id)) throw new Error('Проверьте ссылку на событие.');
  const event = await api('getEvent', { id }, { signal });
  if (signal.aborted) return;
  view.event = event;
  view.seats = [];
  view.selected = new Set(pendingSeats?.eventId === id ? pendingSeats.seats : []);
  pendingSeats = undefined;
  view.cursor = null;
  main.innerHTML = eventView(event, false);
  if (!event.inventoryReady || event.status !== 'PUBLISHED' || Date.parse(event.eventDate) <= Date.now()) {
    document.querySelector('#seats-content').innerHTML = '<p class="notice">Бронирование этого события сейчас недоступно.</p>';
    return;
  }
  await loadSeats();
}

async function loadSeats(reset = false) {
  const active = view;
  const target = document.querySelector('#seats-content');
  try {
    const result = await api('eventSeats', { id: active.event.id, after: reset ? null : active.cursor }, { signal: active.signal });
    if (active.signal.aborted) return;
    active.seats = reset ? result.seats : active.seats.concat(result.seats);
    active.cursor = result.nextAfterSeatNumber;
    for (const seat of result.seats) {
      if (seat.status !== 'AVAILABLE') active.selected.delete(seat.seatNumber);
    }
    if (reset) {
      const available = new Set(active.seats.filter(seat => seat.status === 'AVAILABLE').map(seat => seat.seatNumber));
      active.selected = new Set([...active.selected].filter(seat => available.has(seat)));
      active.bookingAttempt = undefined;
    }
    drawSeats();
  } catch (error) {
    if (!active.signal.aborted) target.innerHTML = errorBox(error, 'reload-seats');
  }
}

function drawSeats(focus) {
  const { seats, selected, event, cursor } = view;
  const target = document.querySelector('#seats-content');
  target.innerHTML = `<p class="muted">До 8 мест в одной брони. Места обновляются при повторной загрузке.</p>
    <div class="seat-legend"><span>Свободно</span><span>Выбрано</span><span>Занято</span></div>
    <div class="seats" role="group" aria-label="Места">
      ${seats.map(({ seatNumber, status }) => `<button type="button" class="seat" data-action="seat" data-value="${seatNumber}"
        aria-label="Место ${seatNumber}${status !== 'AVAILABLE' ? ', занято' : ''}" aria-pressed="${selected.has(seatNumber)}" ${status !== 'AVAILABLE' ? 'disabled' : ''}>${seatNumber}</button>`).join('')}
    </div>${seats.length ? '' : '<p>Места пока недоступны.</p>'}
    ${cursor ? action('more-seats', 'Показать ещё места', 'outline') : ''}
    <div class="booking-total"><span>Выбрано: ${selected.size ? [...selected].sort((a, b) => a - b).join(', ') : '—'}</span><strong>${selected.size ? e(price(event.priceMinor * selected.size, event.currency)) : '—'}</strong></div>
    <div class="form-status" role="status"></div>
    <button type="button" class="button primary wide" data-action="book" ${selected.size ? '' : 'disabled'}>
      ${currentSession() ? 'Забронировать' : 'Войти и забронировать'} ${icon('arrow', 19)}</button>`;
  if (focus !== undefined) target.querySelector(`[data-value="${focus}"]`)?.focus();
}

function showBookings() {
  const history = saved('bookings');
  main.innerHTML = page('Мои брони', 'Здесь сохраняются брони, открытые в этом браузере.', `<div class="detail-grid">
    <section class="panel panel-content"><h2>Недавние бронирования</h2>
      ${history.length ? `<ul class="record-list">${history.map(item => `<li><a href="${slide('booking', item.id)}"><span><strong>${e(item.title || 'Бронирование')}</strong><small class="breakable">${e(item.id)}</small></span>${icon('arrow', 18)}</a></li>`).join('')}</ul>`
      : empty('Броней пока нет', 'Выберите событие и забронируйте места.', '<a class="button primary" href="#/">Перейти к афише</a>')}</section>
    <section class="panel panel-content"><h2>Найти бронь по номеру</h2>${form('lookup-booking', field('id', 'Номер брони', { extra: 'maxlength="36" placeholder="UUID брони"' }), 'Открыть бронь')}</section></div>`);
}

async function showBooking(id, signal, known) {
  const booking = known || await api('booking', { id }, { auth: true, signal });
  if (signal.aborted) return;
  const cached = saved('bookings').find(item => item.id === id);
  const title = cached?.title;
  remember('bookings', id, { title });
  view.booking = booking;
  main.innerHTML = bookingView(booking, title);
  clearInterval(countdown);
  if (booking.status !== 'HELD') return;
  const tick = () => {
    const node = document.querySelector('#countdown');
    if (!node) return;
    const seconds = Math.max(0, Math.ceil((Date.parse(booking.expiresAt) - Date.now()) / 1000));
    node.textContent = seconds ? ` · ${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, '0')}` : ' · Время вышло';
    if (seconds === 0) {
      clearInterval(countdown);
      for (const button of main.querySelectorAll('[data-action="confirm-booking"], [data-action="cancel-booking"]')) button.disabled = true;
    }
  };
  tick();
  countdown = setInterval(tick, 1000);
}

async function showAccount(signal) {
  const [person, sessions] = await Promise.all([api('getMe', {}, { auth: true, signal }), api('listSessions', {}, { auth: true, signal })]);
  if (signal.aborted) return;
  user = person;
  siteHeader.innerHTML = header('account', user);
  main.innerHTML = page('Аккаунт', '', `<div class="detail-grid">
    <section class="panel panel-content"><h2>${e(user.name)}</h2><dl class="facts"><dt>Email</dt><dd>${e(user.email)}</dd><dt>Роль</dt><dd>${e(user.role)}</dd></dl>
    <div class="button-row">
      ${roleCanManage() ? '<a class="button primary" href="#/organizer">Кабинет организатора</a>' : ''}
      ${user.role === 'user' ? '<a class="button primary" href="#/organizer-requests">Стать организатором</a>' : ''}
      ${user.role === 'admin' ? '<a class="button outline" href="#/organizer-requests">Заявки организаторов</a>' : ''}
      ${action('logout', 'Выйти', 'outline')}
    </div>
    <div class="form-status" role="status"></div></section>
    <section class="panel panel-content"><h2>Активные сессии</h2>
    <div class="form-status" role="status"></div>
    ${sessions.length ? `<ul class="record-list">${sessions.map(item => `<li class="session-record"><span><strong>${e(formatDate(item.createdAtUnixMs))}</strong><small class="breakable">${e(item.sessionId)}</small></span><button type="button" class="button outline" data-action="revoke" data-value="${e(item.sessionId)}">Завершить</button></li>`).join('')}</ul>` : '<p>Активных сессий нет.</p>'}</section></div>`);
}

async function showOrganizerRequests(active) {
  const { signal } = active;
  const person = await api('getMe', {}, { auth: true, signal });
  if (signal.aborted) return;
  user = person;
  siteHeader.innerHTML = header('organizer-requests', user);

  if (user.role === 'user') {
    const title = 'Стать организатором';
    document.title = `${title} — Eventix`;
    main.innerHTML = page(title, 'Администратор рассмотрит заявку. После одобрения кабинет организатора появится в аккаунте.', organizerApplication(), '#/account', 'К аккаунту');
  } else if (user.role === 'admin') {
    const requests = await api('organizerRequests', {}, { auth: true, signal });
    if (signal.aborted) return;
    active.organizerRequests = requests;
    main.innerHTML = page('Заявки организаторов', '', `<section class="panel panel-content narrow" aria-labelledby="queue-title">
      <h2 id="queue-title" tabindex="-1">На рассмотрении</h2>
      <div class="button-row">${action('retry', 'Обновить список', 'outline')}</div>
      <div class="form-status organizer-status" role="status"></div>
      <div id="organizer-queue">${organizerQueue(requests)}</div>
    </section>`, '#/account', 'К аккаунту');
  } else {
    main.innerHTML = page('Доступ организатора', '', empty('Роль уже выдана', 'Вы можете управлять событиями в кабинете организатора.', '<a class="button primary" href="#/organizer">Открыть кабинет</a>'), '#/account', 'К аккаунту');
  }
}

function toLocalDate(value) {
  const date = new Date(value);
  date.setMinutes(date.getMinutes() - date.getTimezoneOffset());
  return date.toISOString().slice(0, 16);
}

function eventFields(event) {
  return `${field('title', 'Название', { value: event?.title, extra: 'maxlength="200"' })}
    ${field('venue', 'Площадка', { value: event?.venue, extra: 'maxlength="200"' })}
    ${field('eventDate', 'Дата и время', { type: 'datetime-local', value: event ? toLocalDate(event.eventDate) : '' })}
    <label class="field"><span>Описание</span><textarea name="description" rows="4" maxlength="4000">${e(event?.description)}</textarea></label>
    ${field('price', 'Цена в рублях', { type: 'number', value: event ? (event.priceMinor / 100).toFixed(2) : '', extra: 'min="0.01" step="0.01"' })}
    ${event ? '' : field('totalSeats', 'Всего мест', { type: 'number', extra: 'min="0" max="10000" step="1"' })}`;
}

function showOrganizer() {
  const events = saved('events');
  main.innerHTML = page('Кабинет организатора', '', `<div class="detail-grid">
    <section class="panel panel-content"><h2>Создать событие</h2>${form('create-event', eventFields(), 'Создать черновик')}</section>
    <section class="panel panel-content"><h2>Управление по ID</h2>${form('lookup-event', field('id', 'ID события', { extra: 'maxlength="36" placeholder="UUID события"' }), 'Открыть событие')}
    ${events.length ? `<ul class="record-list">${events.map(item => `<li><a href="${slide('manage', item.id)}">${e(item.title || item.id)}${icon('arrow', 18)}</a></li>`).join('')}</ul>` : ''}</section></div>`, '#/account', 'К аккаунту');
}

async function showManaged(id, signal) {
  const event = await api('managedEvent', { id }, { auth: true, signal });
  if (signal.aborted) return;
  view.event = event;
  remember('events', id, { title: event.title });
  main.innerHTML = page(event.title, '', `<div class="detail-grid">
    <section class="panel panel-content"><h2>Редактирование</h2>${form('update-event', eventFields(event), 'Сохранить изменения')}</section>
    <section class="panel panel-content"><div class="spread"><h2>Публикация</h2><span class="status-pill">${e(statusLabel(event.status))}</span></div>
    <dl class="facts"><dt>ID</dt><dd class="breakable">${e(event.id)}</dd><dt>Места</dt><dd>${event.availableSeats} / ${event.totalSeats}</dd><dt>Инвентарь</dt><dd>${event.inventoryReady ? 'Готов' : 'Готовится'}</dd></dl>
    <div class="form-status" role="status"></div><div class="button-row">
      ${event.status === 'DRAFT' ? `${event.inventoryReady ? action('publish-event', 'Опубликовать', 'primary') : ''}${action('delete-event', 'Удалить черновик', 'outline')}` : ''}
      ${event.status === 'PUBLISHED' ? `${action('cancel-event', 'Отменить событие', 'outline')}<a class="button outline" href="${slide('event', id)}">Страница события</a>` : ''}
      ${action('retry', 'Обновить статус', 'outline')}
    </div>
    ${event.inventoryReady && ['DRAFT', 'PUBLISHED'].includes(event.status) ? `<h3>Добавить места</h3>${form('add-seats', field('quantity', 'Количество мест', { type: 'number', extra: 'min="1" max="1000" step="1"' }), 'Добавить')}` : ''}</section></div>`, '#/organizer', 'К кабинету');
}

function formValues(element) { return Object.fromEntries(new FormData(element)); }

function lookup(value, type) {
  if (!uuid.test(value.trim())) throw new Error('Введите номер в формате UUID.');
  go(slide(type, value.trim()));
}

async function submit(name, values, active, target) {
  const { email, password } = values;
  const { signal } = active;
  if (name === 'register') {
    const data = await api('register', { input: { email: email.trim(), password, name: values.name.trim() } }, { signal });
    if (signal.aborted) return;
    verification = { id: data.verificationId, email: email.trim() };
    go('#/verify');
  } else if (name === 'verify') {
    if (!await api('verifyEmail', { id: verification.id, code: values.code.trim() }, { signal })) throw new Error('Проверьте код подтверждения.');
    if (signal.aborted) return;
    emailPrefill = verification.email;
    verification = undefined;
    verified = true;
    go('#/login');
  } else if (name === 'login') {
    await login({ email: email.trim(), password });
    if (signal.aborted) return;
    try { user = await api('getMe', {}, { auth: true, signal }); }
    catch (error) { endSession(); throw error; }
    if (signal.aborted) return;
    restoreError = undefined;
    const destination = nextAfterLogin || '#/account';
    nextAfterLogin = '';
    verified = false;
    go(destination);
  } else if (name === 'organizer-application') {
    try {
      const id = await api('submitOrganizerRequest', { reason: values.reason.trim() }, { auth: true, signal });
      if (!signal.aborted) {
        target.closest('form').reset();
        target.textContent = `Заявка отправлена. Номер заявки: ${id}`;
      }
    } catch (error) {
      if (error.code !== 'FAILED_PRECONDITION') throw error;
      throw new Error('Сейчас подать заявку нельзя. Проверьте свою роль в аккаунте или дождитесь рассмотрения ранее отправленной заявки.');
    }
  } else if (name === 'lookup-booking' || name === 'lookup-event') {
    lookup(values.id, name === 'lookup-booking' ? 'booking' : 'manage');
  } else if (name === 'create-event' || name === 'update-event') {
    const date = new Date(values.eventDate);
    const [rubles, kopeks = ''] = values.price.split('.');
    const priceMinor = Number(rubles) * 100 + Number(kopeks.padEnd(2, '0'));
    if (!/^\d+(?:\.\d{1,2})?$/.test(values.price) || !Number.isSafeInteger(priceMinor) || priceMinor <= 0) {
      throw new Error('Введите цену в рублях с точностью до копейки.');
    }
    const input = {
      title: values.title.trim(), description: values.description.trim(), venue: values.venue.trim(),
      eventDate: date.toISOString(), priceMinor,
    };
    if (!input.title || !input.venue || new TextEncoder().encode(input.title).length > 200) throw new Error('Проверьте название и площадку. Допустимо до 200 байт в названии.');
    let event;
    if (name === 'create-event') {
      event = await api('createEvent', { input: { ...input, currency: 'RUB', totalSeats: Number(values.totalSeats) } }, { auth: true, signal });
    } else {
      const previous = active.event;
      const patch = Object.fromEntries(Object.entries(input).filter(([field, value]) => field === 'eventDate'
        ? values.eventDate !== toLocalDate(previous.eventDate)
        : value !== (previous[field] ?? '')));
      const updateMask = Object.keys(patch);
      if (!updateMask.length) throw new Error('В форме нет изменений.');
      event = await api('updateEvent', {
        id: previous.id, input: { ...patch, expectedVersion: previous.version, updateMask },
      }, { auth: true, signal });
    }
    remember('events', event.id, { title: event.title });
    if (!signal.aborted) { announce('Событие сохранено.'); go(slide('manage', event.id)); }
  } else if (name === 'add-seats') {
    const quantity = Number(values.quantity);
    if (active.seatAddition?.quantity !== quantity) active.seatAddition = { quantity, operationId: crypto.randomUUID() };
    await api('addEventSeats', { input: { eventId: active.event.id, ...active.seatAddition } }, { auth: true, signal });
    if (!signal.aborted) { announce('Запрос на добавление мест принят.'); render(); }
  }
}

async function run(element, operation) {
  const active = view;
  if (active.busy) return;
  active.busy = true;
  const form = element.closest('form');
  const button = form?.querySelector('[type=submit]') || element;
  const target = form?.querySelector('.form-status') || element.closest('.panel')?.querySelector('.form-status');
  button.disabled = true;
  if (target) { target.textContent = ''; target.classList.remove('invalid'); }
  try { await operation(active, target); }
  catch (error) {
    if (active.signal.aborted) return;
    if (target) { target.classList.add('invalid'); target.textContent = error.message; }
    else announce(error.message);
  } finally {
    active.busy = false;
    if (button.isConnected) button.disabled = false;
  }
}

main.addEventListener('submit', event => {
  const element = event.target.closest('[data-form]');
  if (!element) return;
  event.preventDefault();
  const values = formValues(element);
  const name = element.dataset.form;
  if (name === 'search') {
    go(paramsURL({ q: values.query.trim(), demo: route.query.get('demo'), scroll: 1 }));
    return;
  }
  if (name === 'organizer-application') {
    const reason = element.elements.reason;
    const length = Array.from(reason.value.trim()).length;
    if (length < 1 || length > 500) {
      reason.setAttribute('aria-invalid', 'true');
      reason.setCustomValidity('Введите причину заявки длиной от 1 до 500 символов.');
      reason.reportValidity();
      return;
    }
  }
  run(element, (active, target) => submit(name, values, active, target));
});

main.addEventListener('input', ({ target }) => {
  if (target.id !== 'organizer-reason') return;
  target.setCustomValidity('');
  target.removeAttribute('aria-invalid');
});

const eventActions = {
  'publish-event': ['publishEvent', 'Опубликовать событие?', 'Оно появится в публичной афише.', 'Опубликовать'],
  'cancel-event': ['cancelEvent', 'Отменить событие?', 'Оно перестанет быть доступным для бронирования.', 'Отменить событие'],
  'delete-event': ['deleteEvent', 'Удалить черновик?', 'Черновик будет удалён.', 'Удалить'],
};

async function clickAction(name, value, active, target) {
  const { signal } = active;
  if (name === 'resend') {
    await api('resendVerification', { id: verification.id }, { signal });
    if (!signal.aborted) main.querySelector('.form-status').textContent = 'Новый код отправлен.';
  } else if (name === 'book') {
    if (!currentSession()) {
      pendingSeats = { eventId: active.event.id, seats: [...active.selected] };
      nextAfterLogin = location.hash;
      go('#/login');
      return;
    }
    const seatNumbers = [...active.selected].sort((a, b) => a - b);
    const selection = seatNumbers.join(',');
    if (active.bookingAttempt?.selection !== selection) active.bookingAttempt = { selection, key: crypto.randomUUID() };
    if (!seatNumbers.length) return;
    const booking = await api('createBooking', { input: { eventId: active.event.id, seatNumbers, idempotencyKey: active.bookingAttempt.key } }, { auth: true, signal });
    remember('bookings', booking.id, { title: active.event.title });
    if (!signal.aborted) go(slide('booking', booking.id));
  } else if (name === 'confirm-booking' || name === 'cancel-booking') {
    const cancel = name === 'cancel-booking';
    if (cancel && !await confirm('Отменить бронь?', 'Выбранные места будут освобождены.', 'Отменить бронь')) return;
    const booking = await api(cancel ? 'cancelBooking' : 'confirmBooking', { id: active.booking.id }, { auth: true, signal });
    if (!signal.aborted) await showBooking(booking.id, signal, booking);
  } else if (name === 'logout') {
    signingOut = true;
    try { await logout(); go('#/'); } finally { signingOut = false; }
  } else if (name === 'revoke') {
    if (!await confirm('Завершить сессию?', 'На этом устройстве потребуется снова войти.', 'Завершить')) return;
    await api('revokeSession', { id: value }, { auth: true, signal });
    if (!signal.aborted) render();
  } else if (name === 'approve-organizer' || name === 'reject-organizer') {
    const approve = name === 'approve-organizer';
    const label = approve ? 'Одобрить заявку' : 'Отклонить заявку';
    const copy = approve ? 'Пользователь получит доступ к управлению событиями.' : 'Пользователь сможет подать новую заявку.';
    if (!await confirm(label + '?', copy, label) || signal.aborted) return;
    let message = approve ? 'Заявка одобрена.' : 'Заявка отклонена.';
    try {
      const success = await api('reviewOrganizerRequest', { id: value, approve }, { auth: true, signal });
      if (!success) throw new Error('Не удалось сохранить решение. Попробуйте ещё раз.');
    } catch (error) {
      if (!['CONFLICT', 'NOT_FOUND'].includes(error.code)) throw error;
      message = 'Заявка больше не доступна для рассмотрения.';
    }
    if (signal.aborted) return;
    active.organizerRequests = active.organizerRequests.filter(request => request.id !== value);
    document.querySelector('#organizer-queue').innerHTML = organizerQueue(active.organizerRequests);
    document.querySelector('#queue-title').focus();
    target.textContent = message;
  } else if (name in eventActions) {
    const [operation, title, copy, label] = eventActions[name];
    if (!await confirm(title, copy, label)) return;
    const { id, version } = active.event;
    await api(operation, { id, version }, { auth: true, signal });
    if (operation === 'deleteEvent') removeSaved('events', id);
    if (!signal.aborted) {
      if (operation === 'deleteEvent') go('#/organizer');
      else render();
    }
  } else if (name === 'more-seats' || name === 'reload-seats') {
    await loadSeats(name === 'reload-seats');
    if (!signal.aborted) announce('Места обновлены.');
  }
}

main.addEventListener('click', event => {
  const button = event.target.closest('[data-action]');
  if (!button) return;
  const { action: name, value } = button.dataset;
  if (name === 'retry') render();
  else if (name === 'restore-session') boot();
  else if (name === 'category' || name === 'reset-search') {
    go(paramsURL({ category: value, demo: route.query.get('demo'), scroll: 1 }));
  } else if (name === 'seat') {
    if (view.busy) return;
    const seat = Number(value);
    if (view.selected.has(seat)) view.selected.delete(seat);
    else if (view.selected.size < 8) view.selected.add(seat);
    else {
      main.querySelector('.form-status').textContent = 'Можно выбрать до 8 мест.';
      return;
    }
    drawSeats(seat);
  } else run(button, (current, target) => clickAction(name, value, current, target));
});

document.querySelector('.skip').addEventListener('click', event => {
  event.preventDefault();
  main.focus();
});
window.addEventListener('hashchange', () => {
  render();
  main.focus({ preventScroll: true });
});

async function boot() {
  if (restoring) return;
  restoring = true;
  restoreError = undefined;
  siteHeader.innerHTML = header(readRoute().name, user);
  try {
    if (await restoreSession()) user = await api('getMe', {}, { auth: true });
  } catch (error) {
    if (error.code === 'UNAUTHORIZED') endSession();
    else restoreError = error;
  } finally {
    restoring = false;
    render();
  }
}

boot();
