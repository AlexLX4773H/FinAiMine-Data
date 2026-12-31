/* FinAiMine Jobs — tracking request selection, Shift-click range and bulk submit sync. No inline scripts. */
(function () {
  "use strict";

  var bulkForm = document.getElementById("tracking-bulk-form");
  var table = document.getElementById("tracking-table");
  if (!bulkForm || !table || !table.tBodies.length) return;

  var selectAllBox = document.getElementById("tracking-select-all");
  var selectAllBtn = document.getElementById("tracking-btn-select-all");
  var clearBtn = document.getElementById("tracking-btn-clear");
  var countEl = document.getElementById("tracking-selected-count");
  var actionButtons = Array.prototype.slice.call(bulkForm.querySelectorAll("[data-bulk-action]"));
  var universeAvailable = bulkForm.getAttribute("data-universe-available") === "true";
  var lastAnchorSymbol = null;

  function selectableBoxes() {
    return Array.prototype.slice.call(
      table.querySelectorAll('tbody input[type="checkbox"][data-row-select]:not(:disabled)')
    );
  }

  function isVisibleBox(box) {
    var row = box.closest ? box.closest("tr") : null;
    return !row || !row.hidden;
  }

  function visibleSelectableBoxes() {
    return selectableBoxes().filter(isVisibleBox);
  }

  function findBoxBySymbol(boxes, symbol) {
    for (var i = 0; i < boxes.length; i++) {
      if (boxes[i].value === symbol) return i;
    }
    return -1;
  }

  function updateState() {
    var allBoxes = selectableBoxes();
    var visibleBoxes = visibleSelectableBoxes();
    var totalChecked = 0;
    var visibleChecked = 0;
    for (var i = 0; i < allBoxes.length; i++) {
      if (allBoxes[i].checked) {
        totalChecked++;
        if (isVisibleBox(allBoxes[i])) visibleChecked++;
      }
    }
    var hiddenChecked = totalChecked - visibleChecked;
    if (countEl) {
      if (hiddenChecked > 0) {
        countEl.textContent = totalChecked + " selected, " + hiddenChecked + " of them hidden by the search";
      } else {
        countEl.textContent = totalChecked + " selected";
      }
    }
    if (selectAllBox) {
      selectAllBox.disabled = !universeAvailable || visibleBoxes.length === 0;
      selectAllBox.checked = visibleBoxes.length > 0 && visibleChecked === visibleBoxes.length;
      selectAllBox.indeterminate = visibleChecked > 0 && visibleChecked < visibleBoxes.length;
    }
    if (selectAllBtn) {
      selectAllBtn.disabled = !universeAvailable || visibleBoxes.length === 0 || visibleChecked === visibleBoxes.length;
    }
    if (clearBtn) {
      clearBtn.disabled = totalChecked === 0;
    }
    for (var j = 0; j < actionButtons.length; j++) {
      actionButtons[j].disabled = !universeAvailable || totalChecked === 0;
    }
  }

  function setAll(checked) {
    var boxes = checked ? visibleSelectableBoxes() : selectableBoxes();
    for (var i = 0; i < boxes.length; i++) {
      boxes[i].checked = checked;
    }
    lastAnchorSymbol = null;
    updateState();
  }

  function setVisible(checked) {
    var boxes = visibleSelectableBoxes();
    for (var i = 0; i < boxes.length; i++) {
      boxes[i].checked = checked;
    }
    lastAnchorSymbol = null;
    updateState();
  }

  table.tBodies[0].addEventListener("click", function (event) {
    var target = event.target;
    if (!target || target.tagName !== "INPUT" || target.type !== "checkbox") return;
    if (!target.hasAttribute("data-row-select") || target.disabled) return;
    var boxes = visibleSelectableBoxes();
    if (event.shiftKey && lastAnchorSymbol !== null) {
      var anchorIdx = findBoxBySymbol(boxes, lastAnchorSymbol);
      var currentIdx = boxes.indexOf(target);
      if (anchorIdx !== -1 && currentIdx !== -1) {
        var start = Math.min(anchorIdx, currentIdx);
        var end = Math.max(anchorIdx, currentIdx);
        for (var i = start; i <= end; i++) {
          boxes[i].checked = target.checked;
        }
      }
    }
    lastAnchorSymbol = target.value;
    updateState();
  });

  if (selectAllBox) {
    selectAllBox.addEventListener("change", function () {
      setVisible(selectAllBox.checked);
    });
  }
  if (selectAllBtn) {
    selectAllBtn.addEventListener("click", function () {
      setAll(true);
    });
  }
  if (clearBtn) {
    clearBtn.addEventListener("click", function () {
      setAll(false);
    });
  }

  bulkForm.addEventListener("submit", function (event) {
    var oldSynced = bulkForm.querySelectorAll("input.js-bulk-scheme-code");
    for (var o = 0; o < oldSynced.length; o++) {
      oldSynced[o].parentNode.removeChild(oldSynced[o]);
    }
    var boxes = selectableBoxes();
    var checkedBoxes = [];
    for (var i = 0; i < boxes.length; i++) {
      if (boxes[i].checked) checkedBoxes.push(boxes[i]);
    }
    if (!universeAvailable || checkedBoxes.length === 0) {
      event.preventDefault();
      if (countEl) {
        countEl.textContent = universeAvailable
          ? "Select at least one tracking request."
          : "Universe unavailable.";
      }
      return;
    }
    for (var j = 0; j < checkedBoxes.length; j++) {
      var box = checkedBoxes[j];
      var row = box.closest ? box.closest("tr") : null;
      var codeInput = row ? row.querySelector('input[name="scheme_code"]') : null;
      if (!codeInput) continue;
      var hidden = document.createElement("input");
      hidden.type = "hidden";
      hidden.className = "js-bulk-scheme-code";
      hidden.name = "scheme_code:" + box.value;
      hidden.value = (codeInput.value || "").trim();
      bulkForm.appendChild(hidden);
    }
  });

  document.addEventListener("filterchange", updateState);
  // Browsers can restore checked boxes after this script runs (Back button).
  window.addEventListener("pageshow", updateState);
  updateState();
})();
