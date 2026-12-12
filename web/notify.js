// Desktop notifications: off by default, remembered per browser, and the
// permission prompt appears only after the trader clicks the toggle.
import { formatValues } from './describe.js';

const KEY = 'alert-engine.notify';
const MAX_PER_POLL = 3;

export function createNotifier(button) {
  const supported = 'Notification' in window;
  let on = supported && localStorage.getItem(KEY) === 'on' && Notification.permission === 'granted';

  function paint() {
    button.setAttribute('aria-pressed', String(on));
    button.textContent = on ? 'Notify: on' : 'Notify: off';
    if (!supported) button.title = 'This browser has no desktop notifications';
    else if (Notification.permission === 'denied') button.title = 'Notifications are blocked for this site in the browser settings';
    else button.title = 'Desktop notification for each alert while this tab is in the background';
  }

  button.disabled = !supported;
  button.addEventListener('click', async () => {
    if (!on && Notification.permission !== 'granted') await Notification.requestPermission();
    on = !on && Notification.permission === 'granted';
    localStorage.setItem(KEY, on ? 'on' : 'off');
    paint();
  });
  paint();

  return {
    // show notifies the first alerts of a poll and sums up the rest, only when the trader looks elsewhere.
    show(alerts, ruleName) {
      if (!on || (!document.hidden && document.hasFocus())) return;
      for (const a of alerts.slice(0, MAX_PER_POLL)) {
        new Notification(`${a.symbol}: ${ruleName(a.rule_id)}`, { body: formatValues(a.values), tag: String(a.alert_id) });
      }
      if (alerts.length > MAX_PER_POLL) new Notification(`${alerts.length - MAX_PER_POLL} more alerts`, { tag: 'alert-engine.more' });
    },
  };
}
