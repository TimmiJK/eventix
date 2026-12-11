const vectors = {
  ticket: 'M3 8h18v2a2 2 0 0 0 0 4v2H3v-2a2 2 0 0 0 0-4V8Zm10 0v2m0 2v1m0 2v1',
  arrow: 'M4 12h15m-6-6 6 6-6 6',
  back: 'M20 12H5m6-6-6 6 6 6',
  search: 'M21 21l-4.4-4.4M19 11a8 8 0 1 1-16 0 8 8 0 0 1 16 0Z',
  pin: 'M20 10c0 5-8 10-8 10S4 15 4 10a8 8 0 1 1 16 0ZM15 10a3 3 0 1 0-6 0 3 3 0 0 0 6 0Z',
  calendar: 'M4 7h16v13H4zM8 4v5m8-5v5M4 11h16',
  user: 'M20 20v-1a5 5 0 0 0-5-5H9a5 5 0 0 0-5 5v1m12-11a4 4 0 1 1-8 0 4 4 0 0 1 8 0Z',
  music: 'M9 18V5l11-2v13M9 18a3 2 0 1 1-6 0 3 2 0 0 1 6 0Zm11-2a3 2 0 1 1-6 0 3 2 0 0 1 6 0Z',
  theatre: 'M3 5c4 2 8 2 12 0v7c0 4-3 6-6 7-3-1-6-3-6-7V5Zm12 3 6-2v6c0 3-2 6-6 8M6 10h1m4 0h1m-6 4c2 2 4 2 6 0',
  sport: 'M22 12a10 10 0 1 1-20 0 10 10 0 0 1 20 0ZM5 5l14 14m0-14L5 19M3 9c5 0 8-3 8-7m2 20c0-5 3-8 8-8',
  art: 'M4 4h16v16H4zm0 12 5-5 4 4 3-3 4 4m-5-8h.01',
  grid: 'M4 4h6v6H4zm10 0h6v6h-6zM4 14h6v6H4zm10 0h6v6h-6z',
  external: 'M6 18 18 6M8 6h10v10',
  sun: 'M12 2v2m0 16v2M2 12h2m16 0h2M4.93 4.93l1.42 1.42m11.3 11.3 1.42 1.42m0-14.14-1.42 1.42M6.35 17.65l-1.42 1.42M16 12a4 4 0 1 1-8 0 4 4 0 0 1 8 0Z',
  moon: 'M20.9 13.35A9 9 0 1 1 10.65 3.1a7 7 0 0 0 10.25 10.25Z',
};

export function icon(name, size = 20) {
  return `<svg width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${vectors[name]}"/></svg>`;
}

export function e(value) {
  return String(value ?? '').replace(/[&<>"']/g, char => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
  })[char]);
}

export const slide = (path, id) => `#/${path}/${encodeURIComponent(id)}`;
export const action = (name, label, style = 'secondary') =>
  `<button type="button" class="button ${style}" data-action="${name}">${label}</button>`;

const money = new Map();
const eventDate = new Intl.DateTimeFormat('ru-RU', { day: 'numeric', month: 'long', hour: '2-digit', minute: '2-digit' });
const shortDate = new Intl.DateTimeFormat('ru-RU', { day: '2-digit', month: 'short' });
const fullDate = new Intl.DateTimeFormat('ru-RU', { dateStyle: 'long', timeStyle: 'short' });

export function price(minor, currency) {
  if (!Number.isSafeInteger(minor)) return 'Цена недоступна';
  if (!money.has(currency)) {
    try { money.set(currency, new Intl.NumberFormat('ru-RU', { style: 'currency', currency, maximumFractionDigits: 2 })); }
    catch { return `${minor} ${currency}`; }
  }
  return minor === 0 ? 'Бесплатно' : money.get(currency).format(minor / 100).replace(/[,.]00(?=\s)/, '');
}

function date(formatter, value) {
  const parsed = new Date(value);
  return Number.isNaN(parsed.getTime()) ? 'Дата уточняется' : formatter.format(parsed);
}
export const formatDate = value => date(fullDate, value);

export const categories = [
  { name: 'Все события', key: '', icon: 'grid', search: '' },
  { name: 'Концерты', key: 'concert', icon: 'music', search: 'концерт' },
  { name: 'Театр', key: 'theatre', icon: 'theatre', search: 'театр' },
  { name: 'Спорт', key: 'sport', icon: 'sport', search: 'спорт' },
  { name: 'Выставки', key: 'gallery', icon: 'art', search: 'выставка' },
];

export function categoryOf(event) {
  if (event.theme) return categories.find(item => item.key === event.theme);
  const text = `${event.title} ${event.description || ''} ${event.venue}`;
  if (/баскет|футбол|хоккей|спорт|матч|турнир|basketball|football/i.test(text)) return categories[3];
  if (/театр|спектакл|балет|опера|theat|opera/i.test(text)) return categories[2];
  if (/выставк|музе|галер|экспозиц|gallery|museum/i.test(text)) return categories[4];
  if (/концерт|фестивал|музык|оркестр|concert|music|fest/i.test(text)) return categories[1];
  return null;
}

const fixtures = [
  ['neon', 'Neon Waves Festival', 'Севкабель Порт', 7, 240000, 'concert', 'Музыкальный фестиваль на набережной. Электронные лайвы, диджей-сеты и новые имена.'],
  ['nutcracker', 'Щелкунчик', 'Большой театр', 9, 350000, 'theatre', 'Балет в двух актах на музыку Петра Чайковского.'],
  ['basketball', 'Матч звёзд', 'ВТБ Арена', 12, 180000, 'sport', 'Баскетбольный вечер с участием лучших игроков сезона.'],
  ['light', 'Искусство света', 'Мультимедиа Арт Музей', 14, 90000, 'gallery', 'Выставка световых инсталляций и медиаработ.'],
  ['jazz', 'Джаз после полуночи', 'Клуб Козлова', 16, 160000, 'concert', 'Живой джаз в камерном зале.'],
  ['dialogue', 'Диалог в темноте', 'Театр на Малой Бронной', 19, 210000, 'theatre', 'Спектакль о том, как трудно услышать друг друга.'],
];

export const demos = fixtures.map(([id, title, venue, days, priceMinor, theme, description]) => {
  const start = new Date();
  start.setDate(start.getDate() + days);
  start.setHours(19, 0, 0, 0);
  return { id: `demo-${id}`, title, venue, priceMinor, theme, description, eventDate: start.toISOString(), currency: 'RUB', totalSeats: 80, availableSeats: 24 };
});

export const brand = `<a href="#/" class="brand"><span class="brand-icon">${icon('ticket', 25)}</span><span>eventix<span class="brand-dot">.</span></span></a>`;

export function header(route, user) {
  const selected = page => route === page ? 'aria-current="page"' : '';
  return `<div class="container header-content">
    ${brand}
    <nav aria-label="Основная навигация">
      <a href="#/" ${selected('home')}>Афиша</a>
      <a href="#/bookings" ${selected('bookings')}>Мои брони</a>
    </nav>
    <div class="header-actions">
      <label class="theme-switch">
        <span class="sr-only">Тёмная тема</span>
        <input id="theme-toggle" class="sr-only" type="checkbox" role="switch" ${document.documentElement.dataset.theme === 'dark' ? 'checked' : ''}>
        <span class="theme-track" aria-hidden="true">${icon('sun', 13)}${icon('moon', 13)}<span class="theme-knob"></span></span>
      </label>
      <a class="header-login" href="${user ? '#/account' : '#/login'}" ${selected('account')}>${icon('user', 18)} <span>${user ? 'Аккаунт' : 'Войти'}</span></a>
    </div>
  </div>`;
}

export const footer = `<div class="container footer-content">${brand}<p>Афиша событий и бронирование мест</p><a href="#/">К афише ${icon('external', 15)}</a></div>`;

export function searchBar(query) {
  return `<search><form class="hero-search" data-form="search" method="get" action="/">
    ${icon('search', 23)}
    <div><label for="hero-query">Поиск по афише</label><input id="hero-query" name="query" type="search" value="${e(query)}" placeholder="Событие, площадка или артист" maxlength="160" spellcheck="false"></div>
    <button class="button primary" type="submit">Найти события ${icon('arrow', 19)}</button>
  </form></search>`;
}

export function home(query, current) {
  return `<div class="container">
    <section class="hero" aria-labelledby="hero-title">
      <img class="hero-image" src="/images/hero.jpg" alt="" fetchpriority="high" width="1680" height="950">
      <div class="hero-content">
        <p class="hero-label"><span></span> АФИША СОБЫТИЙ</p>
        <h1 id="hero-title">События, которые<br><span>стоит прожить.</span></h1>
        <p class="hero-description">Концерты, спектакли, матчи и выставки.<br class="desktop-break"> Выбирайте событие и бронируйте места.</p>
        ${searchBar(query)}
      </div>
    </section>
    <section class="catalog" id="catalog" aria-labelledby="catalog-title">
      <div class="section-top">
        <h2 id="catalog-title">Афиша событий</h2>
        <p id="catalog-count" class="catalog-count" role="status"></p>
      </div>
      <div class="chips" aria-label="Категории">${categories.map(item => `<button type="button" class="chip" data-action="category" data-value="${item.key}" aria-pressed="${current === item.key}">${icon(item.icon, 17)}${item.name}</button>`).join('')}</div>
      <div id="catalog-results">${loading('Загружаем афишу…')}</div>
    </section>
  </div>`;
}

export function card(event) {
  const category = categoryOf(event);
  return `<article class="event-card">
    <a href="${slide('event', event.id)}" class="event-link">
      <div class="card-image"><img src="/images/${category?.key || 'gallery'}.jpg" loading="lazy" alt="" width="760" height="430">
        <span class="card-date">${e(date(shortDate, event.eventDate))}</span>
      </div>
      <div class="card-details">
        <p class="card-type">${category?.name || 'Событие'}</p>
        <h3>${e(event.title)}</h3>
        <p class="card-venue">${icon('pin', 16)} <span>${e(event.venue)}</span></p>
        <div class="card-bottom"><strong>${e(price(event.priceMinor, event.currency))}</strong><span class="card-arrow">${icon('external', 18)}</span></div>
      </div>
    </a>
  </article>`;
}

export const loading = text => `<div class="empty" role="status"><span class="spinner" aria-hidden="true"></span><p>${e(text)}</p></div>`;
export const empty = (title, text, controls = '') => `<div class="empty"><span class="empty-icon">${icon('ticket', 27)}</span><h2>${e(title)}</h2><p>${e(text)}</p>${controls}</div>`;
export const errorBox = (error, retry = 'retry') =>
  `<div role="alert" class="notice notice-error"><p>${e(error.message)}</p>${retry ? action(retry, 'Повторить', 'outline') : ''}</div>`;

export function page(title, copy, content, parent = '#/', back = 'К афише') {
  return `<div class="container inner-page"><a class="back" href="${parent}">${icon('back', 18)} ${back}</a>
    <div class="page-title"><h1>${e(title)}</h1>${copy ? `<p>${e(copy)}</p>` : ''}</div>${content}</div>`;
}

export function field(name, label, { type = 'text', value = '', extra = '', required = true } = {}) {
  return `<label class="field"><span>${e(label)}${required ? '<span aria-hidden="true"> *</span>' : ''}</span><input type="${type}" name="${name}" value="${e(value)}" ${required ? 'required' : ''} ${extra}></label>`;
}

export function form(name, body, submit) {
  return `<form class="stack" data-form="${name}" method="post" action="/query">${body}<div class="form-status" role="status"></div><button class="button primary" type="submit">${submit}</button></form>`;
}

export function organizerApplication() {
  return `<section class="panel panel-content narrow" aria-labelledby="application-title">
    <h2 id="application-title">Расскажите о своих мероприятиях</h2>
    <form class="stack" data-form="organizer-application" method="post" action="/query" aria-labelledby="application-title">
      <div class="field">
        <label for="organizer-reason">Причина заявки <span aria-hidden="true">*</span></label>
        <textarea id="organizer-reason" name="reason" rows="5" required aria-describedby="organizer-reason-help organizer-application-status"></textarea>
        <p id="organizer-reason-help" class="muted">До 500 символов.</p>
      </div>
      <div id="organizer-application-status" class="form-status organizer-status breakable" role="status"></div>
      <button class="button primary" type="submit">Отправить заявку</button>
    </form>
  </section>`;
}

export function organizerQueue(requests) {
  if (!requests.length) return '<p>Заявок на рассмотрении нет.</p>';
  return `<ul class="organizer-queue">${requests.map(request => `<li class="stack">
    <p class="description">${e(request.reason)}</p>
    <p class="muted breakable">Пользователь: ${e(request.userId)}<br>Заявка: ${e(request.id)}</p>
    <div class="button-row" role="group" aria-label="Решение по заявке ${e(request.id)}">
      <button type="button" class="button primary" data-action="approve-organizer" data-value="${e(request.id)}">Одобрить</button>
      <button type="button" class="button outline" data-action="reject-organizer" data-value="${e(request.id)}">Отклонить</button>
    </div>
  </li>`).join('')}</ul>`;
}

export function authView(mode, email = '', verified = false) {
  const isRegister = mode === 'register';
  const isVerify = mode === 'verify';
  const title = isVerify ? 'Подтвердите почту' : isRegister ? 'Создать аккаунт' : 'Войти в Eventix';
  const emailField = field('email', 'Email', { value: email, type: 'email', extra: 'autocomplete="username" maxlength="254"' });
  const password = field('password', 'Пароль', { type: 'password', extra: isRegister ? 'minlength="10" maxlength="128" autocomplete="new-password"' : 'autocomplete="current-password"' });
  const body = isVerify
    ? field('code', 'Код из письма', { extra: 'inputmode="numeric" autocomplete="one-time-code" pattern="[0-9]{6}" maxlength="6" spellcheck="false"' })
    : `${isRegister ? field('name', 'Имя', { extra: 'autocomplete="name" maxlength="100"' }) : ''}${emailField}${password}`;
  const extra = isVerify ? `<button class="text-button" type="button" data-action="resend">Отправить код ещё раз</button> <a class="text-button" href="#/register">Изменить почту</a>`
    : isRegister ? 'Уже зарегистрированы? <a href="#/login">Войти</a>' : 'Впервые на Eventix? <a href="#/register">Создать аккаунт</a>';
  return `<div class="container auth-area"><section class="auth-panel panel"><a class="back" href="#/">${icon('back', 18)} К афише</a><h1>${title}</h1>
    ${isVerify ? `<p>Введите код, отправленный на ${e(email)}.</p>` : ''}
    ${verified ? '<p class="notice notice-success" role="status">Email подтверждён. Теперь можно войти.</p>' : ''}
    ${form(mode, body, isVerify ? 'Подтвердить email' : isRegister ? 'Создать аккаунт' : 'Войти')}
    <div class="auth-more">${extra}</div></section><div class="auth-image" aria-hidden="true"></div></div>`;
}

export function eventView(event, demo) {
  const type = categoryOf(event);
  return page(event.title, '', `<div class="detail-grid">
    <section class="panel event-detail">
      <img class="cover" src="/images/${type?.key || 'gallery'}.jpg" width="760" height="430" alt="">
      <div class="panel-content">
        <p class="eyebrow">${type?.name || 'Событие'}</p>
        <div class="info-list"><p>${icon('calendar')} ${e(date(eventDate, event.eventDate))}</p><p>${icon('pin')} ${e(event.venue)}</p></div>
        ${event.description ? `<h2>О событии</h2><p class="description">${e(event.description)}</p>` : ''}
      </div>
    </section>
    <section class="panel panel-content booking-panel" aria-labelledby="seat-title">
      <h2 id="seat-title">Выберите места</h2><div id="seats-content">${demo
        ? '<p class="notice">Это пример события. Бронирование доступно для событий из каталога Eventix.</p>'
        : loading('Загружаем места…')}</div>
    </section>
  </div>`);
}

const statuses = { HELD: 'Ожидает подтверждения', CONFIRMED: 'Подтверждена', CANCELLED: 'Отменена', EXPIRED: 'Истекла', DRAFT: 'Черновик', PUBLISHED: 'Опубликовано' };
export const statusLabel = status => statuses[status] || status;

export function bookingView(booking, title) {
  return page(title || 'Бронирование', '', `<section class="panel panel-content narrow">
    <div class="spread"><h2>Детали брони</h2><span class="status-pill">${e(statusLabel(booking.status))}</span></div>
    <dl class="facts"><dt>Номер брони</dt><dd class="breakable">${e(booking.id)}</dd><dt>Места</dt><dd>${e(booking.seatNumbers.join(', '))}</dd>
    <dt>Сумма</dt><dd>${e(price(booking.totalAmountMinor, booking.currency))}</dd>
    ${booking.status === 'HELD' ? `<dt>Подтвердить до</dt><dd>${e(formatDate(booking.expiresAt))}<span id="countdown" class="countdown"></span></dd>` : ''}</dl>
    <div class="form-status" role="status"></div>
    <div class="button-row">${booking.status === 'HELD' ? action('confirm-booking', 'Подтвердить бронь', 'primary') : ''}
      ${booking.status === 'HELD' ? action('cancel-booking', 'Отменить бронь', 'outline') : ''}
      <a class="button outline" href="${slide('event', booking.eventId)}">О событии</a></div>
  </section>`, '#/bookings', 'К моим броням');
}
