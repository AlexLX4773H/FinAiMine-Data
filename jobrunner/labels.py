"""How each run status looks: (icon, text, css class). Shared by the pages and the step chips."""

STATUS_LABELS = {
    "RUNNING": ("⟳", "Running", "st-running"),
    "QUEUED": ("◌", "Queued", "st-queued"),
    "SUCCEEDED": ("✓", "Succeeded", "st-ok"),
    "FAILED": ("✗", "Failed", "st-fail"),
    "TIMED_OUT": ("⏱", "Timed out", "st-fail"),
    "CANCELLED": ("■", "Cancelled", "st-cancelled"),
    "SKIPPED": ("↷", "Skipped", "st-cancelled"),
}
NOT_STARTED = ("◌", "Waiting", "st-queued")
