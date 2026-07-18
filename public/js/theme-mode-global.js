/**
 * Tema global claro/escuro: botão no cabeçalho (padrão) ou FAB fixo (apenas
 * apresentações / treinamentos imersivos — data-qapilot-theme-placement="floating").
 */
(function () {
  'use strict';

  var STORAGE_KEY = 'qapilot-theme';
  var LEGACY_KEY = 'app-theme';

  var ICONS_HTML =
    '<span class="tm-icon tm-icon-sun" aria-hidden="true">' +
    '<svg xmlns="http://www.w3.org/2000/svg" width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M6.34 17.66l-1.41 1.41M19.07 4.93l-1.41 1.41"/></svg></span>' +
    '<span class="tm-icon tm-icon-moon" aria-hidden="true">' +
    '<svg xmlns="http://www.w3.org/2000/svg" width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z"/></svg></span>';

  function readStored() {
    try {
      var v = localStorage.getItem(STORAGE_KEY);
      if (v === 'light' || v === 'dark') return v;
      var legacy = localStorage.getItem(LEGACY_KEY);
      if (legacy === 'light' || legacy === 'dark') return legacy;
      if (legacy === 'uhuu') return 'dark';
    } catch (_e) {}
    return 'dark';
  }

  function apply(theme) {
    if (theme !== 'light' && theme !== 'dark') theme = 'dark';
    document.documentElement.setAttribute('data-theme', theme);
    if (document.body) document.body.setAttribute('data-theme', theme);
    try {
      localStorage.setItem(STORAGE_KEY, theme);
    } catch (_e) {}
  }

  function toggle() {
    var cur = document.documentElement.getAttribute('data-theme') || 'dark';
    apply(cur === 'light' ? 'dark' : 'light');
  }

  function useFloatingThemeUi() {
    return document.documentElement.getAttribute('data-qapilot-theme-placement') === 'floating';
  }

  /** Tema fixo no canto: só apresentação / treinamentos imersivos */
  function injectFab() {
    if (document.getElementById('theme-mode-fab')) return;
    var btn = document.createElement('button');
    btn.id = 'theme-mode-fab';
    btn.type = 'button';
    btn.className = 'theme-mode-floating-btn';
    btn.setAttribute('title', 'Alternar tema claro / escuro');
    btn.setAttribute('aria-label', 'Alternar tema claro ou escuro');
    btn.innerHTML = ICONS_HTML.replace(/width="18"/g, 'width="22"').replace(/height="18"/g, 'height="22"');
    btn.addEventListener('click', function (e) {
      e.preventDefault();
      toggle();
    });
    document.body.appendChild(btn);
    document.body.classList.add('qapilot-theme-fab');
  }

  /** Botão integrado no cabeçalho (#theme-mode-toggle) */
  function mountHeaderToggle() {
    var btn = document.getElementById('theme-mode-toggle');
    if (!btn || btn.getAttribute('data-qapilot-theme-bound') === '1') return;
    if (!btn.querySelector('.tm-icon-sun')) {
      btn.innerHTML = ICONS_HTML;
    }
    btn.setAttribute('data-qapilot-theme-bound', '1');
    btn.setAttribute('title', 'Alternar tema claro / escuro');
    btn.setAttribute('aria-label', 'Alternar tema claro ou escuro');
    btn.addEventListener('click', function (e) {
      e.preventDefault();
      toggle();
    });
  }

  function init() {
    apply(readStored());
    if (useFloatingThemeUi()) {
      injectFab();
    } else {
      mountHeaderToggle();
    }
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }

  window.__qapilotSetTheme = apply;
})();
