# Phase 4 review

Generated: `silver_sessions.py`.

Checked:
- Session key (site_id, user_pseudo_id, ga_session_id); empty pseudo ID
  and missing session ID excluded from sessions (counted in DQ phase).
- Source/medium from session_start params else 'unknown'; first-touch
  traffic_source not used (phase-4 MD overrides architecture fallback).
- Session start date in site timezone via zoneinfo; midnight-spanning
  sessions stay one row attributed to start date.
- Whole site window replaced atomically on rebuild, never appended.
