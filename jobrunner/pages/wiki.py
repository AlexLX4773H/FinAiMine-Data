"""Wiki page and the session-scoped metadata index."""

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from jobrunner.auth import check_expected_user, make_platform_need
from jobrunner.pages import Web
from jobrunner.wiki import KINDS, render_model_page, render_wiki_markdown, wiki_href
from jobrunner.wiki_roles import ROLES_ENTRY, roles_markdown


COUNTRIES = {"in": "India", "us": "United States"}


def register(app: FastAPI, web: Web) -> None:
    @app.get("/wiki", dependencies=web.need("reader"))
    def wiki_page(request: Request, q: str = "", kind: str = "", country: str = "", entry: str = ""):
        view = web.view(request)
        catalog = view.wiki()
        countries = COUNTRIES if view.sees_us else {"in": COUNTRIES["in"]}
        q = q.strip()[:200]
        kind = kind if kind in KINDS else ""
        country = country if country in COUNTRIES else ""
        terms = q.casefold().split()
        results = [
            item for item in catalog
            if (not kind or kind == item["kind"])
            and (not country or country in countries and item["market"] in (country, "both"))
            and all(term in (item["key"] + " " + item["text"]).casefold() for term in terms)
        ]
        selected = next((item for item in catalog if item["id"] == entry), None)
        if selected is None and results:
            selected = results[0]
        body_html = render_model_page(selected["key"]) if selected and selected["kind"] == "model" else None
        if selected and selected["id"] == ROLES_ENTRY:
            body_html = render_wiki_markdown(roles_markdown(web.settings))
            selected = dict(selected, details="")  # the same in sentences, for the search and the Assistant
        groups = [
            (label, [dict(item, href=wiki_href(item["id"], q=q, kind=kind, country=country)) for item in results if item["kind"] == key])
            for key, label in KINDS.items()
        ]
        response = web.render(request, "wiki.html", active="/wiki", q=q, kind=kind, kinds=KINDS,
                              country=country, countries=countries,
                              groups=groups, result_count=len(results), selected=selected, body_html=body_html)
        response.headers["Cache-Control"] = "private, no-store"
        return response

    @app.get("/api/wiki", dependencies=make_platform_need(web.users)("reader"))
    def wiki_api(request: Request):
        check_expected_user(request)
        return JSONResponse({"entries": web.view(request).wiki()},
                            headers={"Cache-Control": "private, no-store"})
