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

  function findBoxBySymbol(boxes, symbol) {
    for (var i = 0; i < boxes.length; i++) {
      if (boxes[i].value === symbol) return i;
    }
    return -1;
  }

  function updateState() {
    var boxes = selectableBoxes();
    var checkedCount = 0;
    for (var i = 0; i < boxes.length; i++) {
      if (boxes[i].checked) checkedCount++;
    }
    if (countEl) {
      countEl.textContent = checkedCount + " selected";
    }
    if (selectAllBox) {
      selectAllBox.disabled = !universeAvailable || boxes.length === 0;
      selectAllBox.checked = boxes.length > 0 && checkedCount === boxes.length;
      selectAllBox.indeterminate = checkedCount > 0 && checkedCount < boxes.length;
    }
    if (selectAllBtn) {
      selectAllBtn.disabled = !universeAvailable || boxes.length === 0 || checkedCount === boxes.length;
    }
    if (clearBtn) {
      clearBtn.disabled = checkedCount === 0;
    }
    for (var j = 0; j < actionButtons.length; j++) {
      actionButtons[j].disabled = !universeAvailable || checkedCount === 0;
    }
  }

  function setAll(checked) {
    var boxes = selectableBoxes();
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
    var boxes = selectableBoxes();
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
      setAll(selectAllBox.checked);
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

  // Browsers can restore checked boxes after this script runs (Back button).
  window.addEventListener("pageshow", updateState);
  updateState();
})();
