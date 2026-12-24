# Phase 5 review

Generated: `gold.py`.

Checked:
- Daily traffic: event metrics by event_date, session metrics by
  session-start date; conversion = converted sessions / sessions,
  NULL on zero sessions. Match.
- Funnel strictly increasing event_timestamp; equal timestamps do not
  establish order. Adjacent + cumulative rates. Match.
- Traffic source from Silver Sessions only, session-start date. Match.
- Validation before write: converted <= sessions, rate in [0,1],
  revenue vs Silver Events (event-date) and vs Sessions (source).
- Site Gold window replaced atomically. Repeated transaction IDs are
  reported in DQ, not deduplicated here. Match.
