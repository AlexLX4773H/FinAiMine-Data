/* FinAiMine Jobs — live logs, polite polling and toasts. No inline scripts (strict CSP). */
(function () {
  "use strict";

  function lineClass(text) {
    if (text.indexOf("# ") === 0) return "l-meta";
    if (text.indexOf("[ERROR]") !== -1 || text.indexOf("Traceback") !== -1) return "l-err";
    if (text.indexOf("[WARNING]") !== -1) return "l-warn";
    if (text.indexOf(">>> STEP") !== -1) return "l-step";
    return "";
  }

  function appendLine(pre, text) {
    var span = document.createElement("span");
    var cls = lineClass(text);
    if (cls) span.className = cls;
    span.textContent = text + "\n"; // text node: log output is never parsed as HTML
    pre.appendChild(span);
  }

  function startStream(pre) {
    var runId = pre.getAttribute("data-run");
    var follow = true;
    var opened = false;
    pre.addEventListener("scroll", function () {
      follow = pre.scrollTop + pre.clientHeight >= pre.scrollHeight - 24;
    });
    var source = new EventSource(pre.getAttribute("data-stream"));
    source.onopen = function () {
      if (opened) pre.textContent = ""; // a reconnect replays the log from the start
      opened = true;
    };
    source.onmessage = function (event) {
      appendLine(pre, event.data);
      if (follow) pre.scrollTop = pre.scrollHeight;
    };
    source.addEventListener("done", function () {
      source.close();
      if (window.htmx) {
        window.htmx.ajax("GET", "/runs/" + encodeURIComponent(runId) + "/partials/header", {
          target: "#run-header", swap: "innerHTML"
        });
      }
    });
  }

  // Refresh a region every N ms, but never while someone is filling in a form inside it.
  // (An open folder doesn't pause it: folders are put back by initFolders after the swap.)
  function startPolling(el) {
    var every = parseInt(el.getAttribute("data-poll-every") || "5000", 10);
    setInterval(function () {
      if (document.hidden || !window.htmx) return;
      if (el.querySelector("details.options[open]")) return;
      var focused = document.activeElement;
      if (focused && el.contains(focused) && /^(INPUT|SELECT|TEXTAREA)$/.test(focused.tagName)) return;
      window.htmx.ajax("GET", el.getAttribute("data-poll"), { target: el, swap: "innerHTML" });
    }, every);
  }

  // Folders: any [data-folder] element with a .folder-toggle button. Open ones are remembered.
  var FOLDER_KEY = "finaimine.folders";

  function openFolderIds() {
    try {
      var ids = JSON.parse(window.localStorage.getItem(FOLDER_KEY) || "[]");
      return Array.isArray(ids) ? ids : [];
    } catch (e) {
      return [];
    }
  }

  function saveFolderIds(ids) {
    try { window.localStorage.setItem(FOLDER_KEY, JSON.stringify(ids)); } catch (e) { /* private mode */ }
  }

  function ownToggle(folder) {
    var buttons = folder.querySelectorAll(".folder-toggle");
    for (var i = 0; i < buttons.length; i++) {
      if (buttons[i].closest("[data-folder]") === folder) return buttons[i];
    }
    return null;
  }

  function setFolderOpen(folder, open) {
    folder.classList.toggle("is-open", open);
    var button = ownToggle(folder);
    if (button) button.setAttribute("aria-expanded", open ? "true" : "false");
  }

  function initFolders(root) {
    var ids = openFolderIds();
    var folders = (root || document).querySelectorAll("[data-folder]");
    for (var i = 0; i < folders.length; i++) {
      setFolderOpen(folders[i], ids.indexOf(folders[i].getAttribute("data-folder")) !== -1);
    }
  }

  document.body.addEventListener("click", function (event) {
    var button = event.target.closest ? event.target.closest(".folder-toggle") : null;
    if (!button) return;
    var folder = button.closest("[data-folder]");
    if (!folder) return;
    var open = !folder.classList.contains("is-open");
    setFolderOpen(folder, open);
    var id = folder.getAttribute("data-folder");
    var ids = openFolderIds().filter(function (x) { return x !== id; });
    if (open) ids.push(id);
    saveFolderIds(ids);
  });
  // htmx fires afterSwap on each swapped-in element; after an outerHTML swap detail.target is the
  // removed node, so enhance the element the event fired on.
  document.body.addEventListener("htmx:afterSwap", function (event) {
    var target = event.target || document;
    initFolders(target);
    initSortables(target);
  });

  // Table sorting: any table[data-sortable] or .nb-html table. 1st click ascending, 2nd click descending.
  var sortStateById = {};
  var _NUM_RE = /^[+-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?(?:[eE][+-]?\d+)?$/;
  var _NUMERIC_SPARK = /^(?:tinyint|smallint|int|integer|bigint|long|short|byte|float|double|decimal\b)/i;

  function cellSortValue(cell) {
    if (!cell) return null;
    if (cell.getAttribute("data-sort-null") === "1") return null;
    var raw = cell.hasAttribute("data-sort") ? cell.getAttribute("data-sort") : cell.textContent;
    var text = (raw || "").trim();
    if (!text || text === "—") return null;
    return text;
  }

  function parseNumeric(text) {
    var cleaned = text.replace(/,/g, "");
    if (!_NUM_RE.test(text) && !_NUM_RE.test(cleaned)) return NaN;
    var n = Number(cleaned);
    return isFinite(n) ? n : NaN;
  }

  function collectGroups(tbody) {
    var isFolder = tbody.classList.contains("folder");
    var rows = Array.prototype.slice.call(tbody.children);
    var pinned = [];
    var groups = [];
    for (var i = 0; i < rows.length; i++) {
      var tr = rows[i];
      if (isFolder && tr.classList.contains("folder-head")) {
        pinned.push(tr);
        continue;
      }
      if (tr.classList.contains("preview-row")) {
        if (groups.length) groups[groups.length - 1].extra.push(tr);
        continue;
      }
      if (tr.children.length === 1 && (tr.children[0].colSpan || 1) > 1) {
        pinned.push(tr);
        continue;
      }
      if (!tr.hasAttribute("data-orig-idx")) tr.setAttribute("data-orig-idx", String(i));
      groups.push({ row: tr, extra: [] });
    }
    return { pinned: pinned, groups: groups };
  }

  function isColumnNumeric(table, th, colIndex) {
    var colType = (th.getAttribute("data-col-type") || "").trim();
    if (_NUMERIC_SPARK.test(colType)) return true;
    var tbodies = table.tBodies;
    var seen = 0;
    for (var t = 0; t < tbodies.length; t++) {
      var groups = collectGroups(tbodies[t]).groups;
      for (var i = 0; i < groups.length; i++) {
        var val = cellSortValue(groups[i].row.children[colIndex]);
        if (val === null) continue;
        seen++;
        if (isNaN(parseNumeric(val))) return false;
      }
    }
    return seen > 0;
  }

  function applySort(table, colIndex, dir) {
    var headRow = table.tHead && table.tHead.rows[0];
    if (!headRow) return;
    var ths = headRow.children;
    var activeTh = ths[colIndex];
    if (!activeTh) return;
    for (var i = 0; i < ths.length; i++) {
      var ind = ths[i].querySelector(".sort-ind");
      if (i === colIndex) {
        ths[i].setAttribute("aria-sort", dir);
        if (ind) ind.textContent = dir === "ascending" ? "▲" : "▼";
      } else {
        ths[i].removeAttribute("aria-sort");
        if (ind) ind.textContent = "";
      }
    }
    var numeric = isColumnNumeric(table, activeTh, colIndex);
    var sign = dir === "ascending" ? 1 : -1;
    var tbodies = table.tBodies;
    for (var t = 0; t < tbodies.length; t++) {
      var tbody = tbodies[t];
      var parsed = collectGroups(tbody);
      if (parsed.groups.length < 2) continue;
      parsed.groups.sort(function (a, b) {
        var va = cellSortValue(a.row.children[colIndex]);
        var vb = cellSortValue(b.row.children[colIndex]);
        if (va === null && vb === null) return Number(a.row.getAttribute("data-orig-idx")) - Number(b.row.getAttribute("data-orig-idx"));
        if (va === null) return 1;
        if (vb === null) return -1;
        var cmp = 0;
        if (numeric) {
          var na = parseNumeric(va);
          var nb = parseNumeric(vb);
          if (!isNaN(na) && !isNaN(nb)) cmp = na - nb;
          else cmp = va.localeCompare(vb, undefined, { numeric: true, sensitivity: "base" });
        } else {
          cmp = va.localeCompare(vb, undefined, { numeric: true, sensitivity: "base" });
        }
        if (cmp !== 0) return cmp * sign;
        return Number(a.row.getAttribute("data-orig-idx")) - Number(b.row.getAttribute("data-orig-idx"));
      });
      for (var p = 0; p < parsed.pinned.length; p++) tbody.appendChild(parsed.pinned[p]);
      for (var g = 0; g < parsed.groups.length; g++) {
        tbody.appendChild(parsed.groups[g].row);
        for (var e = 0; e < parsed.groups[g].extra.length; e++) {
          tbody.appendChild(parsed.groups[g].extra[e]);
        }
      }
    }
  }

  function enhanceTable(table) {
    if (!table.tHead || !table.tHead.rows.length) return;
    var headRow = table.tHead.rows[0];
    var ths = headRow.children;
    for (var i = 0; i < ths.length; i++) {
      var th = ths[i];
      if (th.hasAttribute("data-nosort") || (th.colSpan || 1) > 1 || (th.rowSpan || 1) > 1) continue;
      if (th.querySelector(".sort-btn") || !th.textContent.trim()) continue;
      var btn = document.createElement("button");
      btn.type = "button";
      btn.className = "sort-btn";
      while (th.firstChild) btn.appendChild(th.firstChild);
      var ind = document.createElement("span");
      ind.className = "sort-ind";
      ind.setAttribute("aria-hidden", "true");
      btn.appendChild(ind);
      th.appendChild(btn);
    }
    if (table.id && sortStateById[table.id]) {
      var st = sortStateById[table.id];
      applySort(table, st.col, st.dir);
    }
  }

  function initSortables(root) {
    var scope = root || document;
    var tables = [];
    if (scope.matches && (scope.matches("table[data-sortable]") || scope.matches(".nb-html table"))) {
      tables.push(scope);
    }
    var found = scope.querySelectorAll("table[data-sortable], .nb-html table");
    for (var i = 0; i < found.length; i++) tables.push(found[i]);
    for (var j = 0; j < tables.length; j++) enhanceTable(tables[j]);
  }

  document.body.addEventListener("click", function (event) {
    var btn = event.target.closest ? event.target.closest(".sort-btn") : null;
    if (!btn) return;
    var th = btn.closest("th");
    var table = btn.closest("table");
    if (!th || !table || !th.parentElement) return;
    var colIndex = Array.prototype.indexOf.call(th.parentElement.children, th);
    if (colIndex < 0) return;
    var nextDir = th.getAttribute("aria-sort") === "ascending" ? "descending" : "ascending";
    if (table.id) sortStateById[table.id] = { col: colIndex, dir: nextDir };
    applySort(table, colIndex, nextDir);
  });

  // Copy buttons: data-copy="#id" copies that element's text. Plain-http LAN pages have no
  // navigator.clipboard, so fall back to a selected textarea + execCommand.
  function copyText(text) {
    if (navigator.clipboard && window.isSecureContext) {
      navigator.clipboard.writeText(text).then(function () { toast("Copied", false); },
                                                function () { toast("Could not copy", true); });
      return;
    }
    var area = document.createElement("textarea");
    area.value = text;
    area.setAttribute("readonly", "");
    area.className = "sr-only";
    document.body.appendChild(area);
    area.select();
    var ok = false;
    try { ok = document.execCommand("copy"); } catch (e) { ok = false; }
    document.body.removeChild(area);
    toast(ok ? "Copied" : "Could not copy", !ok);
  }

  document.body.addEventListener("click", function (event) {
    var button = event.target.closest ? event.target.closest("[data-copy]") : null;
    if (!button) return;
    var source = document.querySelector(button.getAttribute("data-copy"));
    if (source) copyText(source.textContent);
  });

  var toastTimer = null;
  function toast(message, isError) {
    var box = document.getElementById("toast");
    if (!box) return;
    box.textContent = message;
    box.className = "toast" + (isError ? " toast-error" : "");
    box.hidden = false;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(function () { box.hidden = true; }, 5000);
  }

  document.body.addEventListener("htmx:responseError", function (event) {
    var xhr = event.detail.xhr;
    toast((xhr && xhr.responseText) || "Request failed", true);
  });
  document.body.addEventListener("showToast", function (event) {
    toast(event.detail && event.detail.value ? event.detail.value : "Done", false);
  });

  // SQL editor: Tab indents (Esc first lets Tab leave), Ctrl+Enter runs, a selection runs on its own,
  // and names from the table tree or the history go into the editor.
  function sqlEditor() { return document.getElementById("sql-editor"); }

  function insertAtCursor(editor, text) {
    editor.focus();
    editor.setRangeText(text, editor.selectionStart, editor.selectionEnd, "end");
  }

  var editor = sqlEditor();
  if (editor) {
    var tabLeaves = false;
    editor.addEventListener("keydown", function (event) {
      if (event.key === "Escape") { tabLeaves = true; return; }
      var plainTab = event.key === "Tab" && !event.shiftKey && !event.ctrlKey && !event.altKey && !event.metaKey;
      if (plainTab && !tabLeaves) {
        event.preventDefault();
        insertAtCursor(editor, "  ");
      }
      tabLeaves = false;
      if (event.key === "Enter" && (event.ctrlKey || event.metaKey)) {
        event.preventDefault();
        if (editor.form.requestSubmit) editor.form.requestSubmit();
      }
    });
  }

  document.body.addEventListener("htmx:configRequest", function (event) {
    var ed = sqlEditor();
    if (!ed || event.detail.elt !== ed.form) return;
    if (ed.selectionEnd > ed.selectionStart) {
      var selected = ed.value.substring(ed.selectionStart, ed.selectionEnd);
      if (selected.trim()) event.detail.parameters["sql"] = selected;
    }
  });

  document.body.addEventListener("click", function (event) {
    var button = event.target.closest ? event.target.closest("[data-insert], [data-load-sql]") : null;
    var ed = sqlEditor();
    if (!button || !ed) return;
    if (button.hasAttribute("data-load-sql")) {
      ed.value = button.getAttribute("data-load-sql");
      ed.focus();
      ed.setSelectionRange(ed.value.length, ed.value.length);
    } else {
      insertAtCursor(ed, button.getAttribute("data-insert"));
    }
  });

  // Cross-tab workspace account sync: notify sibling tabs on login/switch/logout (timestamp only, no secrets),
  // and reload logged-in workspace pages if another tab changed or ended finaimine_session.
  var WS_AUTH_KEY = "finaimine.workspace.auth";
  var WS_TAB_USER_KEY = "finaimine.workspace.tab_user";
  var wsUser = document.body.getAttribute("data-workspace-user") || "";
  var wsChannel = typeof BroadcastChannel === "function" ? new BroadcastChannel("finaimine:workspace-auth") : null;
  var wsAuthPath = /^\/(login|switch-account|ui)(\/|$)/.test(window.location.pathname);

  function notifyWorkspaceAuth() {
    var stamp = String(Date.now());
    if (wsChannel) {
      try { wsChannel.postMessage(stamp); } catch (e) { /* closed */ }
    }
    try { window.localStorage.setItem(WS_AUTH_KEY, stamp); } catch (e) { /* private mode */ }
  }

  var wsCheckInFlight = false;
  function checkWorkspaceAuth() {
    if (!wsUser || wsAuthPath || wsCheckInFlight || typeof window.fetch !== "function") return;
    wsCheckInFlight = true;
    window.fetch("/api/whoami", { credentials: "same-origin", cache: "no-store" })
      .then(function (res) {
        if (res.status === 401) { window.location.reload(); return null; }
        return res.ok ? res.json() : null;
      })
      .then(function (body) {
        if (body && body.user && body.user !== wsUser) window.location.reload();
      })
      .catch(function () { /* ignore offline blips */ })
      .then(function () { wsCheckInFlight = false; });
  }

  if (!wsAuthPath) {
    try {
      var prevTabUser = window.sessionStorage.getItem(WS_TAB_USER_KEY);
      if (prevTabUser !== null && prevTabUser !== wsUser) notifyWorkspaceAuth();
      window.sessionStorage.setItem(WS_TAB_USER_KEY, wsUser);
    } catch (e) { /* private mode */ }
  } else {
    var loginForm = document.querySelector('form[action="/login"], form[action="/switch-account"]');
    if (loginForm) {
      try { window.sessionStorage.removeItem(WS_TAB_USER_KEY); } catch (e) { /* private mode */ }
    }
  }

  if (wsChannel) wsChannel.addEventListener("message", checkWorkspaceAuth);
  window.addEventListener("storage", function (event) {
    if (event.key === WS_AUTH_KEY) checkWorkspaceAuth();
  });
  window.addEventListener("pageshow", function (event) {
    if (event.persisted) checkWorkspaceAuth();
  });
  document.addEventListener("visibilitychange", function () {
    if (document.visibilityState === "visible") checkWorkspaceAuth();
  });

  // Tables page panels: Preview, Schema, History and CREATE toggle open/closed, with late-response guards.
  var panelStates = {};

  function panelForButton(btn) {
    var id = btn.getAttribute("aria-controls");
    return id ? document.getElementById(id) : null;
  }

  function getPanelState(id) {
    if (!panelStates[id]) panelStates[id] = { seq: 0, activeBtn: null, pending: null };
    return panelStates[id];
  }

  function setPanelButtonsExpanded(panelId, activeBtn) {
    var btns = document.querySelectorAll('.table-panel-btn[aria-controls="' + panelId + '"]');
    for (var i = 0; i < btns.length; i++) {
      btns[i].setAttribute("aria-expanded", btns[i] === activeBtn ? "true" : "false");
    }
  }

  function abortPendingPanel(state) {
    if (state.pending && state.pending.xhr) {
      var xhr = state.pending.xhr;
      state.pending = null;
      try { xhr.abort(); } catch (e) { /* already finished */ }
    } else {
      state.pending = null;
    }
  }

  document.body.addEventListener("click", function (event) {
    var btn = event.target.closest ? event.target.closest(".table-panel-btn") : null;
    if (!btn) return;
    var panel = panelForButton(btn);
    if (!panel) return;
    var state = getPanelState(panel.id);
    var isOpen = state.activeBtn === btn;
    var isPendingSame = state.pending && state.pending.btn === btn;
    if (isOpen || isPendingSame) {
      state.seq++;
      abortPendingPanel(state);
      state.activeBtn = null;
      panel.textContent = "";
      setPanelButtonsExpanded(panel.id, null);
      event.preventDefault();
      event.stopPropagation();
      return;
    }
    state.seq++;
    abortPendingPanel(state);
  }, true);

  document.body.addEventListener("htmx:beforeRequest", function (event) {
    var btn = event.detail && event.detail.elt;
    if (!btn || !btn.classList || !btn.classList.contains("table-panel-btn")) return;
    var panel = panelForButton(btn);
    if (!panel) return;
    var state = getPanelState(panel.id);
    state.seq++;
    abortPendingPanel(state);
    var seq = state.seq;
    event.detail.xhr._panelId = panel.id;
    event.detail.xhr._panelBtn = btn;
    event.detail.xhr._panelReqSeq = seq;
    state.pending = { btn: btn, seq: seq, xhr: event.detail.xhr };
  });

  document.body.addEventListener("htmx:beforeSwap", function (event) {
    var xhr = event.detail && event.detail.xhr;
    if (!xhr || !xhr._panelId) return;
    var state = getPanelState(xhr._panelId);
    if (xhr._panelReqSeq !== state.seq) {
      event.detail.shouldSwap = false;
      event.preventDefault();
    }
  });

  document.body.addEventListener("htmx:afterRequest", function (event) {
    var xhr = event.detail && event.detail.xhr;
    if (!xhr || !xhr._panelId) return;
    var state = getPanelState(xhr._panelId);
    if (xhr._panelReqSeq !== state.seq) return;
    state.pending = null;
    if (event.detail.successful && xhr.status >= 200 && xhr.status < 300 && !event.detail.failed) {
      var panel = document.getElementById(xhr._panelId);
      if (panel) {
        state.activeBtn = xhr._panelBtn;
        setPanelButtonsExpanded(xhr._panelId, xhr._panelBtn);
      }
    }
  });

  initFolders(document);
  initSortables(document);
  var log = document.querySelector("#log[data-stream]");
  if (log) startStream(log);
  var polled = document.querySelectorAll("[data-poll]");
  for (var i = 0; i < polled.length; i++) startPolling(polled[i]);
})();
