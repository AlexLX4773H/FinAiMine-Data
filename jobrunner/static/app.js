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

  // Refresh a region every N ms, but never while someone is using a form inside it.
  function startPolling(el) {
    var every = parseInt(el.getAttribute("data-poll-every") || "5000", 10);
    setInterval(function () {
      if (document.hidden || !window.htmx) return;
      if (el.querySelector("details[open]") || el.contains(document.activeElement)) return;
      window.htmx.ajax("GET", el.getAttribute("data-poll"), { target: el, swap: "innerHTML" });
    }, every);
  }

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

  var log = document.querySelector("#log[data-stream]");
  if (log) startStream(log);
  var polled = document.querySelectorAll("[data-poll]");
  for (var i = 0; i < polled.length; i++) startPolling(polled[i]);
})();
