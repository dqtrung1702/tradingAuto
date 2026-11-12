# Auto Control Feedback Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make the SMC paper-auto button reflect the engine mode and send the appropriate control action.

**Architecture:** Update the embedded dashboard's `renderAutoStatus()` to set the enable button label, disabled state, and next action from the status mode. Keep the existing auto control endpoint and separate Pause button; do not change backend engine behavior.

**Tech Stack:** Embedded JavaScript in Python, FastAPI, unittest, browser validation.

**Spec:** `docs/superpowers/specs/2026-11-01-auto-control-feedback-design.md`

## Global Constraints

- Do not change engine mode transitions, trading rules, risk limits, or API contracts.
- Do not add an auto-disable control or turn the main button into a toggle.
- Reuse the existing `/api/paper/auto/control` actions.

## Review Focus

- `off`: button says “Enable auto”, is enabled, and submits `enable`.
- `running`: button says “Auto đang chạy” and is disabled; Pause remains available.
- `paused`: button says “Tiếp tục auto”, is enabled, and submits `resume`.
- `blocked`: button indicates the blocked state and remains disabled.
- An auto-control POST is pending while a status poll completes: both controls stay disabled, and the stale poll cannot overwrite the control response.
- A failed control request displays its error and the next status refresh restores controls from the engine's actual mode.

---

### Task 1: Reflect Auto Mode in the Dashboard Controls

**Files:**
- Modify: `app/main.py` (embedded dashboard `renderAutoStatus()`, `controlAuto()`, and auto button handler)
- Test: browser validation against the dashboard with mocked auto statuses

**Interfaces:**
- Consumes: `AutoTradingStatus.mode` values `off`, `running`, `paused`, and `blocked`; existing `POST /api/paper/auto/control` actions `enable`, `resume`, and `pause`.
- Produces: a mode-aware enable/resume button and an unchanged separate pause action.

- [x] **Step 1: Reproduce current mode mismatch**

Load the dashboard with a mocked `running` auto status and verify the current button still says “Enable auto” and remains enabled.

- [x] **Step 2: Map button display and control action to mode**

Set the button label/action in `renderAutoStatus()`: `off` → “Enable auto”/`enable`; `running` → “Auto đang chạy”/disabled; `paused` → “Tiếp tục auto”/`resume`; `blocked` → blocked label/disabled. Serialize control requests, hold both controls disabled while one is pending, and ignore stale status polls across the request. Preserve Pause's mode behavior and existing request error display.

- [x] **Step 3: Verify each mode and action in the browser**

Use mocked status responses and assert each mode's exact button label, disabled state, and POST action. While a deferred POST is pending, deliver both a status refresh and an older delayed status response; controls must remain disabled and the old status must not overwrite the POST response. Verify a failed POST error is shown and subsequent status refresh restores the mode-derived control state.

- [x] **Step 4: Run focused backend/UI contract tests**

Run: `.venv\Scripts\python.exe -m unittest tests.test_paper_api -v`

Expected: all focused tests pass.
