// The engine API: every call answers parsed JSON or throws an Error whose
// message is the engine's {"error"} text, ready to show as it is.

async function request(method, path, body) {
  const init = { method, cache: 'no-store', headers: {} };
  if (body !== undefined) {
    init.headers['Content-Type'] = 'application/json';
    init.body = JSON.stringify(body);
  }

  let response;
  try {
    response = await fetch(path, init);
  } catch (err) {
    throw new Error(`engine unreachable (${err.message})`);
  }

  const text = await response.text();
  let data = null;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = null;
    }
  }

  if (!response.ok) {
    const reason = data && typeof data.error === 'string' ? data.error : `HTTP ${response.status} ${response.statusText}`;
    const err = new Error(reason);
    err.status = response.status;
    throw err;
  }
  return data;
}

const user = (id) => `/users/${encodeURIComponent(id)}`;

export const api = {
  rules: (id) => request('GET', `${user(id)}/rules`),
  createRule: (id, rule) => request('POST', `${user(id)}/rules`, rule),
  deleteRule: (id, ruleID) => request('DELETE', `${user(id)}/rules/${encodeURIComponent(ruleID)}`),
  backtest: (id, ruleID, days) =>
    request('GET', `${user(id)}/rules/${encodeURIComponent(ruleID)}/backtest?days=${encodeURIComponent(days)}`),
  alerts: (id, since) => request('GET', `${user(id)}/alerts${since ? `?since=${encodeURIComponent(since)}` : ''}`),
  rulePath: (id) => `POST ${user(id)}/rules`,
  feed: () => request('GET', '/api/feed'),
};

// health answers even when the engine is degraded (503 still carries the body).
export async function health() {
  const response = await fetch('/api/health', { cache: 'no-store' });
  return response.json();
}
