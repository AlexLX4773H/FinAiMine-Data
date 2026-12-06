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
  document.body.addEventListener("htmx:afterSwap", function (event) {
    initFolders(event.detail && event.detail.target ? event.detail.target : document);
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

  initFolders(document);
  var log = document.querySelector("#log[data-stream]");
  if (log) startStream(log);
  var polled = document.querySelectorAll("[data-poll]");
  for (var i = 0; i < polled.length; i++) startPolling(polled[i]);
})();
