# OQ (Operational Qualification)

## Objective
Verify both successful and blocked operational paths.

## Tests
- Run with `inject_late_burst=false` and expect publish success.
- Run with `inject_late_burst=true` and stricter watermark; expect gate block.
