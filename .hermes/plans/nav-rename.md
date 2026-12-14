# Navigation Rename Plan

## Current state (base.html lines 65-74)

```
Live | Verlauf | Failures | Log | Audit | Inference | Updates | Proxy Config | Settings | Documentation
      /     |   /history| /failures|/log | /audit  | /inference| /changelog| /admin    | /settings| /setup
```

"Setup" is already labeled "Documentation" in the nav — no change needed there.

## Target state

```
Live | Verlauf | Failures | Log | Audit | Inference | Updates | Proxy     | Settings  | Documentation
      /     |   /history| /failures|/log | /audit  | /inference| /changelog| /admin    | /settings | /setup
```

Three changes:
1. **Rename** nav label "Proxy Config" → "Proxy" (fits the function better — all routes proxy to `/admin/*` on the real proxy)
2. **Move** Settings from a sub-tab inside /admin into its own top-level page at /settings with its own nav link and tab content
3. **"Documentation"** is already correct — no change

## Files to touch

### 1. dashboard/templates/base.html (navigation bar, lines 72-74)
- Line 72: `>Proxy Config</a>` → `>Proxy</a>`
- Line 73: keep as-is (`/settings` nav link already exists, text "Settings" is correct)
- Line 74: keep as-is (already says "Documentation")

### 2. dashboard/templates/settings.html (NEW file — extract settings-tab from admin.html)
Create a new template that extends base.html and contains the full Settings content currently inside `admin.html` line 193+.

Content to move from `admin.html`:
- The sub-tabs row (LLM / Log / Homelab) at lines 14-18
- All three settings panels:
  - `llm-settings-panel` (line 196, ~80 lines of form fields for proxy URL, API key, model selector, etc.)
  - `log-settings-panel` (line 277)
  - `homelab-settings-panel` (line 299)
- The JavaScript that handles sub-tab switching within settings (lines 501-536 and helper functions around line 547+)

The new file will:
- Extend base.html (no top-level tab buttons — only sub-tabs for LLM/Log/Homelab)
- Set its own `{% block title %}` 
- Default to showing the `llm-settings-panel` on page load
- Not contain any of the other admin tabs (clients, frontier, fallback, guardrails)

### 3. dashboard/app.py (add /settings route)
Add a new GET route:
```python
@app.get("/settings", response_class=HTMLResponse)
async def settings_view(request: Request):
    return templates.TemplateResponse("settings.html", {"request": request})
```

Also add a redirect for backward compatibility:
```python
@app.get("/admin/settings")
async def admin_settings_redirect():
    from fastapi.responses import RedirectResponse
    return RedirectResponse(url="/settings", status_code=301)
```

### 4. dashboard/templates/admin.html (fix references)
- Line 10: Change the Settings tab button's `data-target` behavior — when clicked, navigate to `/settings` instead of showing a hidden div within admin.html
- Lines 98, 203, and other places with `<a href="/admin#tab-settings"` or similar → update to `/settings`
- The tab-btn click handler for settings-tab should do: `window.location.href = '/settings'`

### 5. dashboard/templates/setup.html (minor text tweak)
- Line 2 title block: "Setup & Überblick" → "Documentation & Overview"  
- Line 8 h1 heading: same change
(Only if user wants the page content to match the nav label too — the nav link already says "Documentation")

## Implementation order

1. Create `settings.html` (extract from admin.html)
2. Add `/settings` route in `app.py`  
3. Update navigation labels in `base.html`
4. Fix internal references in `admin.html`
5. Optionally update `setup.html` headings

## Risks / Notes

- The settings-tab button in admin.html currently uses `data-target="settings-tab"` which refers to a div that exists within the same page. Moving it means changing this to a link/navigation action instead of showing/hiding a div.
- All JavaScript sub-tab handlers (lines 501+) reference `#settings-subtabs` — these need to work independently in settings.html without conflicting with admin.html's tab system.
- The `/api/admin/*` backend endpoints don't change — only the UI routing changes.
