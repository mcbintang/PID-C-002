(function () {
  const THEME_KEY = "pid2b-dashboard-theme";
  const root = document.documentElement;
  const themeBtn = document.getElementById("theme-toggle");
  const mobileNavBtn = document.getElementById("mobile-nav-btn");
  const navEl = document.getElementById("primary-nav");
  const daysSelect = document.getElementById("days-select");
  const loadingBanner = document.getElementById("loading-banner");
  const mainEl = document.querySelector("main");

  let activeHistTab = "tab-daily";

  function applyTheme(theme) {
    const resolved = theme === "dark" ? "dark" : "light";
    root.setAttribute("data-theme", resolved);
    if (themeBtn) {
      const isDark = resolved === "dark";
      themeBtn.setAttribute("aria-pressed", String(isDark));
      themeBtn.textContent = isDark ? "Mode Siang" : "Mode Malam";
    }
  }

  try {
    const savedTheme = localStorage.getItem(THEME_KEY);
    if (savedTheme === "dark" || savedTheme === "light") {
      applyTheme(savedTheme);
    }
  } catch (err) {
    applyTheme("light");
  }

  if (themeBtn) {
    themeBtn.addEventListener("click", function () {
      const next = root.getAttribute("data-theme") === "dark" ? "light" : "dark";
      applyTheme(next);
      try {
        localStorage.setItem(THEME_KEY, next);
      } catch (err) {
        // Ignore storage errors in restricted contexts.
      }
    });
  }

  function closeMobileNav(restoreFocus) {
    if (!navEl || !mobileNavBtn || !navEl.classList.contains("open")) return;
    navEl.classList.remove("open");
    mobileNavBtn.setAttribute("aria-expanded", "false");
    if (restoreFocus) {
      mobileNavBtn.focus();
    }
  }

  if (mobileNavBtn && navEl) {
    mobileNavBtn.addEventListener("click", function () {
      const isOpen = navEl.classList.toggle("open");
      mobileNavBtn.setAttribute("aria-expanded", String(isOpen));
    });

    document.addEventListener("keydown", function (event) {
      if (event.key === "Escape") {
        closeMobileNav(true);
      }
    });
  }

  const navLinks = Array.from(document.querySelectorAll(".nav-links a[href^='#']"));
  function setCurrentNav(hash) {
    if (!hash) return;
    navLinks.forEach(function (link) {
      if (link.getAttribute("href") === hash) {
        link.setAttribute("aria-current", "location");
      } else {
        link.removeAttribute("aria-current");
      }
    });
  }

  navLinks.forEach(function (link) {
    link.addEventListener("click", function () {
      setCurrentNav(link.getAttribute("href"));
      closeMobileNav(false);
    });
  });

  if (window.location.hash) {
    setCurrentNav(window.location.hash);
  }

  if (daysSelect) {
    daysSelect.addEventListener("change", function () {
      if (loadingBanner) {
        loadingBanner.hidden = false;
      }
    });
  }

  function syncHistoricalTabs() {
    const historis = document.getElementById("historis");
    if (!historis) return;
    const tabs = Array.from(historis.querySelectorAll('[role="tab"]'));
    if (!tabs.length) return;

    const validActive = tabs.some(function (tab) { return tab.id === activeHistTab; })
      ? activeHistTab
      : tabs[0].id;
    activeHistTab = validActive;

    tabs.forEach(function (tab) {
      const selected = tab.id === activeHistTab;
      tab.setAttribute("aria-selected", String(selected));
      tab.setAttribute("tabindex", selected ? "0" : "-1");
      const panelId = tab.getAttribute("aria-controls");
      const panel = panelId ? historis.querySelector("#" + panelId) : null;
      if (panel) {
        panel.hidden = !selected;
      }
    });
  }

  document.addEventListener("click", function (event) {
    if (!(event.target instanceof Element)) return;
    const tab = event.target.closest('#historis [role="tab"]');
    if (!tab) return;
    activeHistTab = tab.id;
    syncHistoricalTabs();
  });

  document.addEventListener("keydown", function (event) {
    if (!(event.target instanceof Element)) return;
    const tab = event.target.closest('#historis [role="tab"]');
    if (!tab) return;
    const historis = document.getElementById("historis");
    if (!historis) return;
    const tabs = Array.from(historis.querySelectorAll('[role="tab"]'));
    const idx = tabs.indexOf(tab);
    if (idx < 0) return;

    let nextIdx = null;
    if (event.key === "ArrowRight") nextIdx = (idx + 1) % tabs.length;
    else if (event.key === "ArrowLeft") nextIdx = (idx - 1 + tabs.length) % tabs.length;
    else if (event.key === "Home") nextIdx = 0;
    else if (event.key === "End") nextIdx = tabs.length - 1;

    if (nextIdx !== null) {
      event.preventDefault();
      activeHistTab = tabs[nextIdx].id;
      syncHistoricalTabs();
      tabs[nextIdx].focus();
    }
  });

  syncHistoricalTabs();

  // Keep selected historical tab active across 3-second section replacements by dashboard-refresh.js.
  if (mainEl && typeof MutationObserver !== "undefined") {
    const observer = new MutationObserver(function () {
      syncHistoricalTabs();
    });
    observer.observe(mainEl, { childList: true });
  }
})();
