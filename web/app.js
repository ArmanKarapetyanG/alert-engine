'use strict';

// The status page: the service version and health.
(() => {
  // Server data enters the page only here, and only as text.
  function show(id, text) {
    document.getElementById(id).textContent = text;
  }

  async function refreshHealth() {
    try {
      const response = await fetch('/api/health', { cache: 'no-store' });
      const health = await response.json();

      show('service-version', health.version);
      show('service-health', health.status);
    } catch (err) {
      show('service-health', 'unreachable');
    }
  }

  refreshHealth();
  setInterval(refreshHealth, 5000);
})();
