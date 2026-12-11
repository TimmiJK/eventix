const eventFields = 'id title description venue eventDate totalSeats availableSeats priceMinor currency version inventoryReady status';
const bookingFields = 'id eventId status expiresAt unitPriceMinor totalAmountMinor currency createdAt seatNumbers';

const operations = {
  listEvents: `query($input: ListEventsInput!) { listEvents(input:$input) { events { ${eventFields} } totalCount page pageSize } }`,
  getEvent: `query($id: ID!) { getEvent(id:$id) { ${eventFields} } }`,
  eventSeats: 'query($id: ID!, $after: Int64) { eventSeats(eventId:$id, afterSeatNumber:$after, pageSize:80) { seats { seatNumber status } nextAfterSeatNumber } }',
  booking: `query($id: ID!) { booking(id:$id) { ${bookingFields} } }`,
  createBooking: `mutation($input: CreateBookingInput!) { createBooking(input:$input) { ${bookingFields} } }`,
  confirmBooking: `mutation($id: ID!) { confirmBooking(id:$id) { ${bookingFields} } }`,
  cancelBooking: `mutation($id: ID!) { cancelBooking(id:$id) { ${bookingFields} } }`,
  register: 'mutation($input: RegisterInput!) { register(input:$input) { verificationId } }',
  verifyEmail: 'mutation($id: ID!, $code: String!) { verifyEmail(verificationId:$id, code:$code) }',
  resendVerification: 'mutation($id: ID!) { resendVerification(verificationId:$id) }',
  getMe: 'query { getMe { userId email name role createdAt } }',
  listSessions: 'query { listSessions { sessionId createdAtUnixMs } }',
  revokeSession: 'mutation($id: ID!) { revokeSession(id:$id) }',
  submitOrganizerRequest: 'mutation($reason: String!) { submitOrganizerRequest(reason:$reason) }',
  organizerRequests: 'query { organizerRequests { id userId reason } }',
  reviewOrganizerRequest: 'mutation($id: ID!, $approve: Boolean!) { reviewOrganizerRequest(id:$id, approve:$approve) }',
  managedEvent: `query($id: ID!) { managedEvent(id:$id) { ${eventFields} } }`,
  createEvent: `mutation($input: CreateEventInput!) { createEvent(input:$input) { ${eventFields} } }`,
  updateEvent: `mutation($id: ID!, $input: UpdateEventInput!) { updateEvent(id:$id, input:$input) { ${eventFields} } }`,
  publishEvent: 'mutation($id: ID!, $version: Int64!) { publishEvent(id:$id, expectedVersion:$version) }',
  cancelEvent: 'mutation($id: ID!, $version: Int64!) { cancelEvent(id:$id, expectedVersion:$version) }',
  deleteEvent: 'mutation($id: ID!, $version: Int64!) { deleteEvent(id:$id, expectedVersion:$version) }',
  addEventSeats: 'mutation($input: AddEventSeatsInput!) { addEventSeats(input:$input) }',
};

const messages = {
  UNAUTHORIZED: 'Войдите в аккаунт или проверьте email и пароль.',
  FORBIDDEN: 'У вас нет доступа к этому действию.',
  NOT_FOUND: 'Запись не найдена или больше недоступна.',
  BAD_REQUEST: 'Проверьте введённые данные.',
  CONFLICT: 'Данные изменились. Обновите страницу или выберите свободные места.',
  FAILED_PRECONDITION: 'Это действие пока недоступно.',
  RESOURCE_EXHAUSTED: 'Достигнут лимит. Попробуйте чуть позже.',
  UNAVAILABLE: 'Сервер временно недоступен. Попробуйте ещё раз.',
  TIMEOUT: 'Сервер не успел ответить. Попробуйте ещё раз.',
  INTERNAL: 'Не удалось выполнить запрос. Попробуйте ещё раз.',
};

export class RequestError extends Error {
  constructor(code) {
    super(messages[code] || messages.INTERNAL);
    this.code = code;
  }
}

let session;
let refresh;
let onSessionEnd = () => {};

export function listenForSessionEnd(fn) { onSessionEnd = fn; }
export function currentSession() { return session; }
function startSession(tokens) {
  session = { ...tokens, expiresAt: Date.now() + tokens.expiresIn * 1000 };
}
export function endSession() {
  session = undefined;
  onSessionEnd();
}

async function post(path, body, token, signal) {
  const headers = { 'Content-Type': 'application/json' };
  if (token) headers.Authorization = `Bearer ${token}`;
  const timeout = AbortSignal.timeout(12_000);
  let response;
  try {
    response = await fetch(path, {
      method: 'POST',
      headers,
      credentials: 'same-origin',
      signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
      body: JSON.stringify(body),
    });
  } catch (error) {
    if (signal?.aborted) throw error;
    throw new RequestError(timeout.aborted ? 'TIMEOUT' : 'UNAVAILABLE');
  }
  return response;
}

async function request(name, variables, token, signal) {
  const response = await post('/query', { query: operations[name], variables }, token, signal);
  if (response.status === 429) throw new RequestError('RESOURCE_EXHAUSTED');
  if (response.status === 401) throw new RequestError('UNAUTHORIZED');
  if (response.status >= 500) throw new RequestError('UNAVAILABLE');
  const result = await response.json().catch(() => null);
  if (result?.errors?.length) throw new RequestError(result.errors[0].extensions?.code || 'INTERNAL');
  if (!response.ok || !result?.data || !(name in result.data)) throw new RequestError('INTERNAL');
  return result.data[name];
}

function changeSession(operation, body = {}) {
  const run = async () => {
    const response = await post(`/session/${operation}`, body);
    if (response.status === 204) return;
    const result = await response.json().catch(() => null);
    if (!response.ok || !result?.accessToken) {
      throw new RequestError(result?.code || (response.status >= 500 ? 'UNAVAILABLE' : 'INTERNAL'));
    }
    return result;
  };
  // The Auth service rotates the cookie token on every refresh. Tabs share that cookie.
  return navigator.locks ? navigator.locks.request('eventix-session', run) : run();
}

export async function login(input) {
  startSession(await changeSession('login', input));
}

export async function restoreSession() {
  try {
    const tokens = await changeSession('refresh');
    if (!tokens) return false;
    startSession(tokens);
    return true;
  } catch (error) {
    if (error.code === 'UNAUTHORIZED') return false;
    throw error;
  }
}

function renew(previous) {
  if (!previous) throw new RequestError('UNAUTHORIZED');
  if (session !== previous) return session?.userId === previous.userId ? session : undefined;
  if (refresh?.previous === previous) return refresh.promise;
  const promise = changeSession('refresh')
    .then(tokens => {
      if (session !== previous || tokens?.userId !== previous.userId) throw new RequestError('UNAUTHORIZED');
      startSession(tokens);
      return session;
    })
    .catch(error => {
      if (session === previous && ['UNAUTHORIZED', 'FORBIDDEN'].includes(error.code)) endSession();
      throw error;
    })
    .finally(() => { if (refresh?.previous === previous) refresh = undefined; });
  refresh = { previous, promise };
  return promise;
}

export async function api(name, variables = {}, { auth = false, signal } = {}) {
  let active = auth ? session : undefined;
  if (auth && (!active || active.expiresAt < Date.now() + 5000)) active = await renew(active);
  try {
    return await request(name, variables, active?.accessToken, signal);
  } catch (error) {
    if (!active || error.code !== 'UNAUTHORIZED') throw error;
    const updated = await renew(active);
    if (!updated) throw error;
    return request(name, variables, updated.accessToken, signal);
  }
}

export async function logout() {
  if (refresh) await refresh.promise.catch(() => {});
  await changeSession('logout');
  endSession();
}
