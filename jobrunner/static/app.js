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
    var headerUrl = pre.getAttribute("data-header") || ("/runs/" + encodeURIComponent(runId) + "/partials/header");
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
        window.htmx.ajax("GET", headerUrl, {
          target: "#run-header", swap: "outerHTML"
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

  // Shared client-side search filter: any [data-search-for="<group>"] filters all [data-filter-list="<group>"].
  var MIN_QUERY_LEN = 2;
  var filterSnapshots = {};
  var filterActive = {};

  function anyFilterActiveForFolder(folder) {
    var list = folder.closest ? folder.closest("[data-filter-list]") : null;
    if (!list) return false;
    var group = list.getAttribute("data-filter-list");
    return !!(group && filterActive[group]);
  }

  function itemSearchText(item) {
    if (item.hasAttribute("data-filter-text")) {
      return (item.getAttribute("data-filter-text") || "").toLowerCase();
    }
    var clone = item.cloneNode(true);
    var skip = clone.querySelectorAll("button, select, option, form, details, script, style, .sr-only");
    for (var i = 0; i < skip.length; i++) {
      if (skip[i].parentNode) skip[i].parentNode.removeChild(skip[i]);
    }
    return (clone.textContent || "").toLowerCase();
  }

  function setItemVisible(item, visible) {
    item.hidden = !visible;
    var next = item.nextElementSibling;
    if (next && next.classList && next.classList.contains("preview-row")) {
      next.hidden = !visible;
    }
  }

  // A ticked row that a form would send stays in view, so the search can't hide what the button acts on.
  function isKept(item) {
    return !!item.querySelector("input[data-filter-keep]:checked");
  }

  function wordsMatch(text, terms) {
    for (var i = 0; i < terms.length; i++) {
      if (text.indexOf(terms[i]) === -1) return false;
    }
    return true;
  }

  function directChildrenByAttr(root, selector, ownerFolder) {
    var all = root.querySelectorAll(selector);
    var out = [];
    for (var i = 0; i < all.length; i++) {
      var el = all[i];
      var parent = el.parentElement ? el.parentElement.closest("[data-filter-folder]") : null;
      if (parent === ownerFolder) out.push(el);
    }
    return out;
  }

  function showWholeFolder(folder, open) {
    folder.hidden = false;
    if (open && folder.hasAttribute("data-folder")) setFolderOpen(folder, true);
    var items = folder.querySelectorAll("[data-filter-item]");
    for (var i = 0; i < items.length; i++) setItemVisible(items[i], true);
    var subFolders = folder.querySelectorAll("[data-filter-folder]");
    for (var j = 0; j < subFolders.length; j++) {
      subFolders[j].hidden = false;
      if (subFolders[j].hasAttribute("data-folder")) setFolderOpen(subFolders[j], true);
    }
    return items.length > 0 ? items.length : 1;
  }

  function filterFolder(folder, terms, ancestorText) {
    var ownName = (folder.getAttribute("data-filter-folder-name") || "").toLowerCase();
    var combinedName = (ancestorText + " " + ownName).trim();
    if (wordsMatch(combinedName, terms)) {
      var shownCount = showWholeFolder(folder, true);
      return { total: shownCount, visible: shownCount, matched: true };
    }
    var subFolders = directChildrenByAttr(folder, "[data-filter-folder]", folder);
    var directItems = directChildrenByAttr(folder, "[data-filter-item]", folder);
    var total = 0;
    var visible = 0;
    var matched = false;
    for (var i = 0; i < subFolders.length; i++) {
      var sub = filterFolder(subFolders[i], terms, combinedName);
      total += sub.total;
      visible += sub.visible;
      if (sub.matched) matched = true;
    }
    for (var j = 0; j < directItems.length; j++) {
      var item = directItems[j];
      total++;
      var text = (combinedName + " " + itemSearchText(item)).trim();
      var ok = wordsMatch(text, terms) || isKept(item);
      setItemVisible(item, ok);
      if (ok) {
        visible++;
        matched = true;
      }
    }
    if (subFolders.length === 0 && directItems.length === 0) {
      total = 1;
    }
    folder.hidden = !matched;
    if (matched && folder.hasAttribute("data-folder")) setFolderOpen(folder, true);
    return { total: total, visible: visible, matched: matched };
  }

  function captureFolderSnapshot(lists) {
    var snap = {};
    for (var i = 0; i < lists.length; i++) {
      var folders = lists[i].querySelectorAll("[data-folder]");
      for (var j = 0; j < folders.length; j++) {
        snap[folders[j].getAttribute("data-folder")] = folders[j].classList.contains("is-open");
      }
    }
    return snap;
  }

  function restoreFolderSnapshot(lists, snap) {
    var stored = openFolderIds();
    for (var i = 0; i < lists.length; i++) {
      var folders = lists[i].querySelectorAll("[data-folder]");
      for (var j = 0; j < folders.length; j++) {
        var f = folders[j];
        var id = f.getAttribute("data-folder");
        var wasOpen = snap && Object.prototype.hasOwnProperty.call(snap, id)
          ? snap[id]
          : stored.indexOf(id) !== -1;
        setFolderOpen(f, wasOpen);
      }
    }
  }

  function cardForList(list) {
    if (list.hasAttribute && list.hasAttribute("data-filter-card")) return list;
    return list.closest ? list.closest("[data-filter-card]") : null;
  }

  function addCardCount(entries, card, visibleCount) {
    if (!card) return;
    for (var i = 0; i < entries.length; i++) {
      if (entries[i].card === card) {
        entries[i].visible += visibleCount;
        return;
      }
    }
    entries.push({ card: card, visible: visibleCount });
  }

  function ensureEmptyEl(group, lists, cardEntries) {
    var existing = document.querySelector('[data-filter-empty-for="' + group + '"]');
    if (existing) return existing;
    if (!lists.length) return null;
    var anchor = cardEntries.length ? cardEntries[0].card : lists[0];
    if (!anchor || !anchor.parentNode) return null;
    var p = document.createElement("p");
    p.className = "muted filter-empty";
    p.setAttribute("data-filter-empty-for", group);
    p.hidden = true;
    anchor.parentNode.insertBefore(p, anchor);
    return p;
  }

  function applyFilterWidget(widget) {
    var group = widget.getAttribute("data-search-for");
    var input = widget.querySelector("[data-search-input]");
    var countEl = widget.querySelector("[data-search-count]");
    var clearBtn = widget.querySelector("[data-search-clear]");
    if (!group || !input) return;
    if (clearBtn) clearBtn.hidden = input.value.length === 0;
    var raw = (input.value || "").trim();
    var isQueryActive = raw.length >= MIN_QUERY_LEN;
    var terms = isQueryActive ? raw.toLowerCase().split(/\s+/) : [];
    var lists = document.querySelectorAll('[data-filter-list="' + group + '"]');
    var cardEntries = [];
    for (var c = 0; c < lists.length; c++) {
      addCardCount(cardEntries, cardForList(lists[c]), 0);
    }
    var emptyEl = ensureEmptyEl(group, lists, cardEntries);
    if (!isQueryActive) {
      for (var i = 0; i < lists.length; i++) {
        var items = lists[i].querySelectorAll("[data-filter-item]");
        for (var j = 0; j < items.length; j++) setItemVisible(items[j], true);
        var folders = lists[i].querySelectorAll("[data-filter-folder]");
        for (var k = 0; k < folders.length; k++) folders[k].hidden = false;
      }
      for (var u = 0; u < cardEntries.length; u++) cardEntries[u].card.hidden = false;
      if (filterActive[group]) {
        restoreFolderSnapshot(lists, filterSnapshots[group]);
        filterActive[group] = false;
        delete filterSnapshots[group];
      }
      if (countEl) countEl.textContent = "";
      if (emptyEl) {
        emptyEl.hidden = true;
        emptyEl.textContent = "";
      }
      document.dispatchEvent(new CustomEvent("filterchange", { detail: { group: group, query: "" } }));
      return;
    }
    if (!filterActive[group]) {
      filterSnapshots[group] = captureFolderSnapshot(lists);
      filterActive[group] = true;
    }
    var total = 0;
    var visible = 0;
    for (var l = 0; l < lists.length; l++) {
      var list = lists[l];
      var listVisible = 0;
      if (list.matches && list.matches("[data-filter-folder]")) {
        var selfRes = filterFolder(list, terms, "");
        total += selfRes.total;
        visible += selfRes.visible;
        listVisible += selfRes.visible;
        addCardCount(cardEntries, cardForList(list), listVisible);
        continue;
      }
      var topFolders = directChildrenByAttr(list, "[data-filter-folder]", null);
      for (var tf = 0; tf < topFolders.length; tf++) {
        var res = filterFolder(topFolders[tf], terms, "");
        total += res.total;
        visible += res.visible;
        listVisible += res.visible;
      }
      var topItems = directChildrenByAttr(list, "[data-filter-item]", null);
      for (var ti = 0; ti < topItems.length; ti++) {
        var row = topItems[ti];
        total++;
        var ok = wordsMatch(itemSearchText(row), terms) || isKept(row);
        setItemVisible(row, ok);
        if (ok) {
          visible++;
          listVisible++;
        }
      }
      addCardCount(cardEntries, cardForList(list), listVisible);
    }
    for (var ce = 0; ce < cardEntries.length; ce++) {
      cardEntries[ce].card.hidden = cardEntries[ce].visible === 0;
    }
    var noun = widget.getAttribute("data-search-noun") || "items";
    var nounOne = widget.getAttribute("data-search-noun-one") || noun;
    if (countEl) {
      countEl.textContent = visible + " of " + total + " " + (total === 1 ? nounOne : noun);
    }
    if (emptyEl) {
      if (visible === 0) {
        var emptyNoun = widget.getAttribute("data-search-empty-noun") || noun;
        emptyEl.textContent = "No " + emptyNoun + " match \u201c" + raw + "\u201d.";
        emptyEl.hidden = false;
      } else {
        emptyEl.hidden = true;
        emptyEl.textContent = "";
      }
    }
    document.dispatchEvent(new CustomEvent("filterchange", { detail: { group: group, query: raw } }));
  }

  function reapplyFilters(target) {
    var widgets = document.querySelectorAll("[data-search-for]");
    for (var i = 0; i < widgets.length; i++) {
      var group = widgets[i].getAttribute("data-search-for");
      if (!filterActive[group]) continue;
      var lists = document.querySelectorAll('[data-filter-list="' + group + '"]');
      var overlaps = false;
      for (var j = 0; j < lists.length; j++) {
        if (lists[j] === target || lists[j].contains(target) || (target.contains && target.contains(lists[j]))) {
          overlaps = true;
          break;
        }
      }
      if (overlaps) applyFilterWidget(widgets[i]);
    }
  }

  function syncSqlClearButton() {
    var btn = document.getElementById("sql-clear-history");
    var rows = document.getElementById("sql-history-list");
    if (btn && rows) {
      btn.hidden = rows.getAttribute("data-has-history") !== "1";
    }
  }

  function initSearchFilters() {
    var widgets = document.querySelectorAll("[data-search-for]");
    for (var i = 0; i < widgets.length; i++) {
      (function (widget) {
        var input = widget.querySelector("[data-search-input]");
        var clearBtn = widget.querySelector("[data-search-clear]");
        if (!input || input.hasAttribute("data-search-ready")) return;
        input.setAttribute("data-search-ready", "1");
        input.addEventListener("input", function () { applyFilterWidget(widget); });
        input.addEventListener("keydown", function (event) {
          if (event.key === "Escape" && input.value !== "") {
            event.preventDefault();
            input.value = "";
            applyFilterWidget(widget);
          }
        });
        if (clearBtn) {
          clearBtn.addEventListener("click", function () {
            input.value = "";
            applyFilterWidget(widget);
            input.focus();
          });
          clearBtn.hidden = input.value.length === 0;
        }
        if ((input.value || "").trim().length >= MIN_QUERY_LEN) applyFilterWidget(widget);
      })(widgets[i]);
    }
  }

  // Server-side search on Runs: submits 300 ms after typing stops (from 2 chars, or when cleared), keeping focus and caret.
  var runsSearchSeq = 0;
  var runsPendingMeta = null;
  var runsPendingXhr = null;

  function buildRunsUrl(form, effectiveQuery) {
    var params = new URLSearchParams();
    var jobSel = form.querySelector('select[name="job"]');
    var statusSel = form.querySelector('select[name="status"]');
    if (jobSel && jobSel.value) params.set("job", jobSel.value);
    if (statusSel && statusSel.value) params.set("status", statusSel.value);
    if (effectiveQuery) params.set("q", effectiveQuery);
    var qs = params.toString();
    return (form.getAttribute("action") || "/runs") + (qs ? "?" + qs : "");
  }

  function initRunsSearch() {
    var form = document.querySelector("[data-runs-search-form]");
    if (!form) return;
    var input = form.querySelector("[data-runs-search-input]");
    var clearBtn = form.querySelector("[data-runs-search-clear]");
    if (!input || input.hasAttribute("data-runs-search-ready")) return;
    input.setAttribute("data-runs-search-ready", "1");

    var timer = null;
    var lastSubmitted = (input.value || "").trim();

    function syncClear() {
      if (clearBtn) clearBtn.hidden = input.value.length === 0;
    }

    function submitQuery(effectiveQuery) {
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
      if (effectiveQuery === lastSubmitted) return;
      var url = buildRunsUrl(form, effectiveQuery);
      var prevQuery = lastSubmitted;
      lastSubmitted = effectiveQuery;
      if (!window.htmx) {
        window.location.assign(url);
        return;
      }
      if (runsPendingXhr) {
        var stale = runsPendingXhr;
        runsPendingXhr = null;
        try { stale.abort(); } catch (e) { /* already finished */ }
      }
      var seq = ++runsSearchSeq;
      runsPendingMeta = {
        seq: seq,
        url: url,
        prevQuery: prevQuery,
        onFail: function () {
          if (seq === runsSearchSeq) lastSubmitted = prevQuery;
        }
      };
      window.htmx.ajax("GET", url, {
        target: "#runs-list",
        select: "#runs-list",
        selectOOB: "#runs-status,#runs-refresh",
        swap: "outerHTML"
      });
      runsPendingMeta = null;
    }

    function schedule() {
      syncClear();
      if (timer) clearTimeout(timer);
      var raw = (input.value || "").trim();
      var effective = raw.length >= MIN_QUERY_LEN ? raw : "";
      if (effective === lastSubmitted) return;
      timer = setTimeout(function () {
        timer = null;
        submitQuery(effective);
      }, 300);
    }

    function clearNow() {
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
      input.value = "";
      syncClear();
      submitQuery("");
      input.focus();
    }

    input.addEventListener("input", schedule);
    input.addEventListener("keydown", function (event) {
      if (event.key === "Escape" && input.value !== "") {
        event.preventDefault();
        clearNow();
      }
    });
    if (clearBtn) clearBtn.addEventListener("click", clearNow);
    form.addEventListener("submit", function () {
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
    });
    syncClear();
  }

  var pendingFocusId = null;

  document.body.addEventListener("click", function (event) {
    var button = event.target.closest ? event.target.closest(".folder-toggle") : null;
    if (!button) return;
    var folder = button.closest("[data-folder]");
    if (!folder) return;
    var open = !folder.classList.contains("is-open");
    setFolderOpen(folder, open);
    if (anyFilterActiveForFolder(folder)) return;
    var id = folder.getAttribute("data-folder");
    var ids = openFolderIds().filter(function (x) { return x !== id; });
    if (open) ids.push(id);
    saveFolderIds(ids);
  });
  // htmx fires afterSwap on each swapped-in element; after an outerHTML swap detail.target is the
  // removed node, so enhance the element the event fired on.
  document.body.addEventListener("htmx:beforeSwap", function (event) {
    var target = event.detail && event.detail.target;
    var active = document.activeElement;
    if (target && active && active.id && target.contains && target.contains(active)) {
      pendingFocusId = active.id;
    }
  });
  document.body.addEventListener("htmx:afterSwap", function (event) {
    var target = event.target || document;
    initFolders(target);
    initSortables(target);
    reapplyFilters(target);
    syncSqlClearButton();
    if (pendingFocusId) {
      var restore = document.getElementById(pendingFocusId);
      if (restore && (!target.contains || target.contains(restore))) {
        try { restore.focus({ preventScroll: true }); } catch (e) { restore.focus(); }
      }
      pendingFocusId = null;
    }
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
    var xhr = event.detail && event.detail.xhr;
    if (xhr && runsPendingMeta) {
      xhr._runsSearchMeta = runsPendingMeta;
      runsPendingXhr = xhr;
      runsPendingMeta = null;
      return;
    }
    var btn = event.detail && event.detail.elt;
    if (!btn || !btn.classList || !btn.classList.contains("table-panel-btn")) return;
    var panel = panelForButton(btn);
    if (!panel) return;
    var state = getPanelState(panel.id);
    state.seq++;
    abortPendingPanel(state);
    var seq = state.seq;
    xhr._panelId = panel.id;
    xhr._panelBtn = btn;
    xhr._panelReqSeq = seq;
    state.pending = { btn: btn, seq: seq, xhr: xhr };
  });

  document.body.addEventListener("htmx:beforeSwap", function (event) {
    var xhr = event.detail && event.detail.xhr;
    if (xhr && xhr._runsSearchMeta) {
      if (xhr._runsSearchMeta.seq !== runsSearchSeq) {
        event.detail.shouldSwap = false;
        event.preventDefault();
      }
      return;
    }
    if (!xhr || !xhr._panelId) return;
    var state = getPanelState(xhr._panelId);
    if (xhr._panelReqSeq !== state.seq) {
      event.detail.shouldSwap = false;
      event.preventDefault();
    }
  });

  document.body.addEventListener("htmx:afterRequest", function (event) {
    var xhr = event.detail && event.detail.xhr;
    if (xhr && xhr._runsSearchMeta) {
      var meta = xhr._runsSearchMeta;
      if (meta.seq === runsSearchSeq) {
        runsPendingXhr = null;
        if (event.detail.successful && xhr.status >= 200 && xhr.status < 300 && !event.detail.failed) {
          window.history.replaceState(null, "", meta.url);
        } else {
          meta.onFail();
        }
      }
      return;
    }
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
  initSearchFilters();
  initRunsSearch();
  syncSqlClearButton();
  var log = document.querySelector("#log[data-stream]");
  if (log) startStream(log);
  var polled = document.querySelectorAll("[data-poll]");
  for (var i = 0; i < polled.length; i++) startPolling(polled[i]);
})();
