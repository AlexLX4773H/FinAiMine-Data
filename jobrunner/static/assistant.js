(() => {
  const form = document.getElementById("assistant-form");
  if (!form) return;

  const question = form.elements.question;
  const submit = form.querySelector("button[type=submit]");
  const status = document.getElementById("assistant-status");
  const error = document.getElementById("assistant-error");
  const result = document.getElementById("assistant-result");
  const answer = document.getElementById("assistant-answer");
  const sources = document.getElementById("assistant-sources");
  const sourceList = sources.querySelector("ol");

  function sourceLink(source) {
    const link = document.createElement("a");
    const url = new URL(source.href, window.location.origin);
    const wikiPath = url.pathname === "/wiki" || url.pathname.startsWith("/wiki/");
    link.href = wikiPath && url.origin === location.origin ? url.href : "/wiki";
    link.textContent = source.title;
    const item = document.createElement("li");
    item.append(link);
    return item;
  }

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const text = question.value.trim();
    if (!text || submit.disabled) return;
    submit.disabled = true;
    question.readOnly = true;
    error.hidden = true;
    result.hidden = true;
    status.textContent = "Searching the wiki and preparing an answer…";
    try {
      const response = await fetch("/api/assistant/ask", {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-CSRF-Token": document.querySelector('meta[name="csrf-token"]').content,
          "X-FinAiMine-Expected-User": document.body.dataset.workspaceUser,
        },
        body: JSON.stringify({ question: text }),
      });
      const payload = await response.json();
      if (!response.ok) {
        if (response.status === 401) throw new Error("Your workspace session expired. Reload to sign in.");
        throw new Error(typeof payload.detail === "string" ? payload.detail : "The assistant could not answer.");
      }
      answer.textContent = payload.answer;
      sourceList.replaceChildren(...payload.sources.map(sourceLink));
      sources.hidden = payload.sources.length === 0;
      result.hidden = false;
      status.textContent = "Answer ready.";
    } catch (failure) {
      error.textContent = failure instanceof TypeError || failure instanceof SyntaxError
        ? "The workspace assistant is temporarily unavailable. You can browse the wiki directly."
        : failure.message;
      error.hidden = false;
      status.textContent = "";
    } finally {
      question.readOnly = false;
      submit.disabled = false;
    }
  });
})();
