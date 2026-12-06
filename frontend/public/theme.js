(() => {
  const key = 'eventix.theme';
  const meta = document.querySelector('meta[name="color-scheme"]');
  const system = matchMedia('(prefers-color-scheme: dark)');
  const valid = value => value === 'dark' || value === 'light' ? value : null;
  const systemTheme = () => system.matches ? 'dark' : 'light';
  let override;
  try { override = valid(localStorage.getItem(key)); } catch { override = null; }

  function apply() {
    const theme = override || systemTheme();
    meta.content = override || 'light dark';
    document.documentElement.dataset.theme = theme;
    document.querySelector('meta[name="theme-color"]').content = theme === 'dark' ? '#171218' : '#f8f6f3';
    const input = document.querySelector('#theme-toggle');
    if (input) input.checked = theme === 'dark';
  }

  apply();
  system.addEventListener('change', apply);
  window.addEventListener('storage', event => {
    if (event.key !== key && event.key !== null) return;
    override = valid(event.newValue);
    apply();
  });
  document.addEventListener('change', event => {
    if (event.target.id !== 'theme-toggle') return;
    const selected = event.target.checked ? 'dark' : 'light';
    override = selected === systemTheme() ? null : selected;
    try {
      if (override) localStorage.setItem(key, override);
      else localStorage.removeItem(key);
    } catch { /* The preference still works for the open page. */ }
    apply();
  });
})();
