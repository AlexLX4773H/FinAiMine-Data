# Reader+, search bars, index maps, faster US pages and next questions: implementation plan

**Goal:** Nine changes the owner asked for on 1 Jan 2027, across FinAiMine-Data, FinAiMine-AI and FinAiMine-UI.

**Branch:** `feat/us-stocks` in all three repositories. Live before this work: Data `5099800`, AI `7618ba5`, UI `1632773`.

## Global constraints

- Implementers don't commit, push, stash, switch branches or touch the running `finaimine-*` containers, the live data folder or any `.env`. The planner reviews, tests and commits.
- Several implementers work in the same checkout at once. Edit only the files your task owns; if you need another file, say so in your report and leave it.
- Imports at the top of the module. No inline imports in functions, annotations or interface fields.
- Missing data stays missing: never zero-fill, never guess.
- The repositories are public: no real names, addresses, passwords or holdings in code, tests or docs.
- Strict CSP in the Data workspace: no inline script or style. One shared filter in `app.js`, no per-page filter code.
- Never compare role names to decide about US data; use `users.sees_us`.
- Read the repository's `CLAUDE.md` first. Write the failing test first. Run only the tests of the files you touch (the planner runs the full suites), and report the command and its result.
- A new behaviour updates the matching wiki entry, README part and `CLAUDE.md` line.

## Contracts between the parts

| What | Value |
|---|---|
| Role id / label | `reader_plus` / `Reader+`; order viewer < reader < reader_plus < writer < contributor < admin |
| `/api/me`, `/api/whoami` | `role: "reader_plus"`, `us_access: true`, predictions as for a Reader |
| Access requests | `reader_plus` can be requested by a Viewer or a Reader; a Reader+ can request `writer` or `contributor` |
| Page data not ready | HTTP 503, `Retry-After: 5`, body `{"detail": "<country label> data is loading.", "code": "data_loading"}` |
| Map membership | `MapEntry.maps: list[str] \| null`; ids `nifty50` and `sp500` (the `indexId` the UI already has); `null` = membership not known yet |
| Next questions | `POST /api/chat/sessions/{id}/messages/{message_id}/suggestions` -> `{"suggestions": [str, str, str]}` or an empty list; `ChatMessageOut.suggestions: list[str]` |

## Task A: Reader+ in Data (Astra medium)

Owns `jobrunner/users.py`, `db.py`, `auth.py`, `tokens.py`, `jobrunner/pages/users.py`, `pages/profile.py`, `templates/users.html` only where roles are listed, and their tests.

- Put `reader_plus` in `ROLES`, `DB_ROLES`, `REQUESTABLE_ROLES`, `ROLE_LABELS`, `US_ROLES`, `_ROLE_RANK` and every message that lists the roles. `TOKEN_ROLES` stays as it is: tokens serve config and state only.
- Schema v13 rebuilds `users` and `access_requests` with the new CHECKs. Every account, request (all statuses), index and permanent `account_id` must survive. `access_requests` has `ON DELETE CASCADE` to `users`: prove with a test that dropping the old `users` table during the migration deletes no request.
- A Reader+ sees everything a Reader sees plus everything about the US (pages, predictions, news, tables, runs, notebooks, wiki, config of the US to look at), and can change nothing a Reader can't change. Same limits as a Reader on the public Data host.
- Tests walk all routes: for each route, Reader+ gets what a Reader gets on India, and what a Writer gets on GETs about the US; each write a Reader is refused is refused to Reader+.

## Task B: page data ready from the start, fast US News (Astra medium)

Owns `jobrunner/page_data.py`, `jobrunner/platform/warehouse.py`, `platform/news.py`, `platform/routes.py`, `jobrunner/country.py`, the worker's lines in `main.py`, and their tests.

Measured today, right after the computer started: seven US requests at once, five of them over 60 s (504 from the UI's nginx), all fine after about 110 s. The worker prepares only what somebody has opened. `GET /api/news?market=us` takes 2.4 s idle and 4 to 7 s while a job runs; everything else 0.1 to 0.4 s. `ArticleIndex.page` reads article text from Delta on every load.

- The worker prepares all page data of both countries as soon as the app starts, India first, each build once: a request for data that is being built never starts a second build.
- A page request that finds its country's first load still going waits at most 20 s, then gets the 503 of the contract. It never runs into the 60 s limit. Requests of the other country, `/health/*`, sign-in, `/api/me` and the Data workspace don't wait.
- If the first load fails, log it and let pages build for themselves as today. A country without tables or universe answers as today.
- US News under 1 s idle and under 2 s while a job runs, for the first page, the next pages and the stock, source and sentiment filters. Keep text of a bounded set of the newest articles in memory (at most 150 MB more for both countries together; measure it), prepared by the worker and swapped with the rest. Same JSON as before for every filter and cursor: prove it by comparing old and new code.
- The swap rules of `page_data.py` stay: no page mixes old and new data.
- Report times and peak memory before and after, on a local copy of real US tables if there is one (`../us-stocks-baseline/us-real-prices`, read only) or on made-up tables of the same size.

## Task C: search bars in the Data workspace (Helium xhigh)

Owns `jobrunner/static/*`, `templates/partials/search_field.html`, the templates of the pages below, `templates/base.html`, and the tests of these.

- **Look:** right-aligned in the page head, in line with the title on a wide screen and full width below it at 760 px or less. A magnifying-glass icon inside the field on the left, as in the dashboard's top bar (`FinAiMine-UI/src`, the "Search stocks & funds..." field: same height, border, radius, padding, placeholder colour and focus ring, in this app's own tokens). A clear button (x) inside on the right when there is text. The count ("3 of 14 jobs") sits close to the field without moving the page when it appears.
- **Pages:** Users, Schedules, Jobs, Pipelines, Tracking requests, Tables, Notebooks, Notebook files. Runs and Config > run state keep their bar with the same look.
- **Remove** the bar from Warehouse files and the SQL editor, with its markup, attributes and tests. `storage.html` serves both file pages: only Notebook files keeps the bar.
- **Behaviour:** filtering starts at 2 characters; with 0 or 1 everything shows and no count. It filters while typing, each page's own cards, rows and folders: a folder or group with no match disappears, one with a match opens, and its earlier open or closed state returns when the text is cleared. No match shows one line, "No jobs match “xyz”.", in place of the cards. Escape clears. The filter survives the pages' HTMX refreshes, and ticked rows stay visible as now.
- Each bar affects only the page it is on. Text typed on one page never appears on another, also after Back. On Runs the search covers all runs, on the server, and submits by itself 300 ms after typing stops (from 2 characters, or when cleared), keeping focus and caret.
- **Old files in the browser:** `/static/app.js` has no version and `theme.css` a fixed one, so browsers run old files after an update. Add one Jinja global `static_url(name)` that adds a hash of the file's content, and use it for every file under `/static/` in every template. A test fails when a template links a static file without it.
- Keyboard and screen readers: a real label, the count announced politely, the icon hidden from them, the clear button named.

## Task D: three next questions from the Assistant (Astra medium)

Owns FinAiMine-AI.

- After an answer is complete, the UI calls the contract's endpoint. One short extra call to the same local model (same `num_ctx`, or Ollama loads it twice), with a JSON schema for the output, a low `num_predict` and a 20 s limit. The answer itself is never delayed.
- It never makes a person wait: if anyone is queued or running, return an empty list; a new question in any chat cancels it at once.
- Input: the last question and answer, the country on screen, the tools' abilities in short, what the account may see. Output: three different questions, each at most 90 characters, in plain words, that this app can answer with its own tools and that follow from the answer.
- Check every suggestion in code, not only in the prompt: a stock it names must be tracked; no US stock for an account without US access; no predictions for an account without them; no buy, sell or hold advice; nothing the person already asked in this chat; no fund questions on the US screen. Replace what fails with a template question about the same stock, fund or market, so there are three whenever there is something to follow.
- No suggestions after a stopped or failed answer. Store them with the message, so that reopening a chat shows those of its last answer without a new model call; migrate `chat.db` and keep every chat. The same visibility rules as the message.
- Add `reader_plus` to `core/auth.Role` with Reader's behaviour, and US access only from `us_access`.
- The system prompt's rule "do not offer follow-ups" stays: the answer text doesn't change.
- Extend `scripts/chat_smoke.py` with an optional check of the suggestions; don't run it against the live containers.

## Task E: the stocks table and index membership (Astra medium)

The owner plans to add more indexes, such as Nifty Bank, and wants one table that says which stocks are in which index.

- New tables `operations.stocks` and `us_operations.stocks` (keys `operations_stocks`, `us_operations_stocks`), one row per tracked stock: `ticker`, `symbol`, `name`, `kind` (`EQUITY` or `ETF`), `isin`, `exchange`, `sector`, `industry`, `enabled`, `indexes` (list of strings: index ids), `indexes_checked_at`, `updated_at`, `_run_id`. Basic details come from tables the warehouse already has (universe, instruments, company profile); what isn't known is null. A stock that is no longer tracked leaves the table.
- One registry, `config/indexes.py`: per index its id, label, country, source and the smallest and largest believable number of members. Now `nifty50` (`ind_nifty50list.csv` from niftyindices.com) and `sp500`. Adding an index of a known source must be one entry there and nothing else, shown by a test that adds a made-up one.
- New jobs `update_stock_list` and `us_update_stock_list`, in the daily pipelines after the instrument lists. Details and the tracked stocks are brought up to date on every run; an index's official list is read when its last good one is over 7 days old. A list that can't be read, or has an unbelievable number of members, changes nothing for that index and logs a warning. Members that aren't tracked are named in the log. The pipeline never fails because of an index list.
- `indexes` is an empty list for a tracked stock in no index, and null while no list was ever read for its country.
- `MapEntry.maps` from `indexes`. The S&P 500 map follows the same rule.
- Track BSE, INDIGO and MAXHEALTH, which are in the Nifty 50 and weren't tracked: defaults in the repository, and the live list through the Config API during the installation.
- US tables, jobs and wiki entries stay hidden from accounts without US access. Both tables have wiki entries that say how to add an index.

## Task F: dashboard (Helium xhigh, after A, B, D and E)

- Index map shows only tiles whose `maps` has the country's `indexId`; all tiles while `maps` is null. Its texts and tests follow.
- `reader_plus` in the role types, labels, Profile's access levels and requests, and the sample data.
- On `code: "data_loading"`: the page's placeholders stay with one line, "US data is loading. This page fills in by itself.", and the request repeats after `Retry-After`, for at most 3 minutes, then the usual error with Retry. No other 503 changes.
- Three suggestions as buttons under the newest answer, asked at once on a click like the starting prompts; hidden while a question runs, when the model is off, and when the list is empty. They don't push the text being read.

## Task G: wiki (planner)

- One table: Viewer, Reader, Reader+, Writer, Contributor, Admin against what each sees, what each can do, and how the account is created. Checked by a test against the real route rules, so that it can't drift.

## Review focus

1. Accounts and pending requests lost or changed by the v13 migration.
2. A Reader+ able to change something, or a Reader shown something about the US.
3. Opening several pages in the first seconds after a start; a job starting during the first load.
4. Typing quickly, pasting, clearing, and an HTMX refresh in the middle of a search.
5. A suggestion that names a stock the app doesn't have, or a question that was just asked.

## Finish

Full suites of all three repositories, the India comparison (0 differences apart from the intended ones), browser checks at 1440 and 390 px, a rehearsal of the v13 and `chat.db` migrations on copies, then push and install when no job runs (approved by the owner on 1 Jan 2027). Old images stay tagged for a rollback.
