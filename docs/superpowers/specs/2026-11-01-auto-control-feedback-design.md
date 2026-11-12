# Auto Control Feedback Design

## Intent

Make the SMC paper-auto controls reflect the engine's actual state. The API already accepts enable requests; when the engine is already running, the current button still says “Enable auto,” making a successful no-op look broken.

## Goals

- Show “Auto đang chạy” and disable the enable button while mode is `running`.
- Show “Tiếp tục auto” and submit `resume` while mode is `paused`.
- Keep “Enable auto” and submit `enable` while mode is `off`.
- Show that auto is blocked and keep the enable button disabled while mode is `blocked`.
- Keep both controls disabled during an auto-control request, and prevent older status polls from overwriting the control response.
- Preserve the separate Pause control and show request errors.

## Non-goals

- Change engine mode transitions, trading rules, risk limits, or API contracts.
- Add an auto-disable control or make the main button a toggle.

## Approaches

1. **Reflect the engine state in the existing button (selected):** change its label, enabled state, and action according to the returned mode. This prevents a repeated enable click from appearing ineffective and avoids accidentally disabling a running engine.
2. **Turn the button into an enable/disable toggle:** gives direct shutdown control but changes click semantics and could stop trading unintentionally.

## Constraints and implementation calls

- Keep changes in the embedded dashboard JavaScript and its existing tests.
- Continue using `/api/paper/auto/control`; use its existing `enable`, `resume`, and `pause` actions.
- Treat the control response as authoritative over status requests that overlap it.
- Leave backend auto-engine behavior and persisted state unchanged.
- Validate the mode-to-button mapping and confirm the request action for off, paused, running, and blocked states.
