# Nearby Booker Voice Relay v0.2.61

This is the **standalone, isolated realtime media service** for Nearby Booker Phone AI.

It does not contain Nearby Booker scheduling logic and it does not store Twilio or OpenAI permanent credentials. Twilio calls enter through the GeoVee Proxy Voice endpoint first; the Proxy validates Twilio, identifies the tenant, and issues a one-time session token. The Relay then requests a short-lived OpenAI Realtime client secret from the Proxy.

## Historical notes and scope

- Real inbound phone call via Twilio bidirectional Media Streams.
- Direct PCMU / G.711 μ-law audio bridge between Twilio and OpenAI Realtime; no transcoding.
- Natural speech-to-speech conversation.
- Caller interruption / barge-in, including Twilio playback buffer clear.
- Input transcription for rule detection.
- Deterministic "talk to a person" rule.
- Tenant-defined priority/emergency phrase rule.
- Controlled human transfer through the Proxy/Twilio Call API.
- Call duration/status metadata reporting.
- Booking, rescheduling, availability and other tenant tools are mediated by the authenticated Proxy/NBB integrations; the relay does not contain scheduling or invoice storage.

## Requirements

- Node.js 18+
- Public HTTPS/WSS hosting that allows WebSocket upgrades on port 443
- `npm install`
- Environment variables from `.env.example`

## Environment

```bash
PORT=8080
GEOVEE_PROXY_VOICE_BASE_URL=https://sub.geovee.io/wp-json/geovee/v1/voice
GEOVEE_VOICE_RELAY_SECRET=<exact secret from GeoVee Proxy > Voice AI>
OPENAI_REALTIME_WS_BASE=wss://api.openai.com/v1/realtime
LOG_LEVEL=info
```

The permanent OpenAI API key stays in the GeoVee Proxy AI settings. The permanent Twilio Account SID/Auth Token stay in the GeoVee Proxy SMS/Twilio settings.

## Deployment order

1. Deploy this Node service and confirm `https://YOUR-RELAY/health` returns `ok: true`.
2. The Twilio WebSocket endpoint is `wss://YOUR-RELAY/twilio/media`.
3. In **GeoVee Proxy > Voice AI**, paste that WSS URL, copy the relay shared secret into this service's environment, and enable the Voice pilot.
4. In the tenant NBB site, open **AI Settings > Voice**, configure the tenant, and save. That syncs settings to the Proxy and should show the assigned Twilio number.
5. In Twilio, configure that assigned number's incoming **Voice webhook** to the URL shown in **GeoVee Proxy > Voice AI** (normally `https://sub.geovee.io/wp-json/geovee/v1/voice/twilio/incoming`) using HTTP POST.
6. Call the Twilio number. The AI should answer audibly.

For existing businesses, their public business number can forward voice calls to the assigned Twilio number. The human-transfer destination must be a different number to prevent a forwarding loop.

## Security boundary

- Twilio webhook signature is verified by the Proxy.
- Relay-to-Proxy calls are HMAC-SHA256 signed with the platform relay secret, a timestamp, and a one-time nonce. Replayed signed requests are rejected by the Proxy.
- Twilio/OpenAI long-lived credentials never enter tenant WordPress sites or this Relay package.
- Bootstrap tokens are one-time and short-lived.
- The Relay intentionally does not log audio, transcripts, phone numbers, or secrets.

## v0.1.1 security change

Historical note: v0.1.1 was originally paired with GeoVee Proxy v1.3.51. It replaced the rejected v1.3.50 static relay-secret request header with per-request HMAC signatures and nonces. v0.1.2 preserves that audited signed-request contract and is paired with the current-base Proxy Voice port v1.3.49.2.3.


## v0.1.2 current-base port

This package preserves the audited v0.1.1 relay behavior and HMAC request contract while pairing it with the current production-line Voice port: NBB v1.38.299.3.7 and GeoVee Proxy v1.3.49.2.3. No scheduling, booking, pricing, availability, or tenant business logic is added to the Relay.

## v0.2.40 targeted change (2026-10-17)

- Recognize an explicit request to **check appointment availability** as a booking goal even without the word "book" or "schedule".
- Preserve that goal and do not ask "estimate or availability" again after the customer chose availability.
- Do not add any booking tools or historical-invoice lookup paths in this release. Repeat-booking history still needs tenant-side and authenticated Proxy tool integration and customer verification.
- This protects Voice AI conversation intent **only**. The website chatbot uses separate NBB conversational logic and must be repaired/tested independently.
- No changes to Twilio signaling, transfer, approval, reminder, winback, calendar, existing-tool routing, or pricing policies.

## v0.2.41 pending-tool silence guard (2026-10-18)
The idle-call watchdog cannot terminate an active Nearby Booker tool request. It restarts the normal silence window only after the tool finishes. The original idle-call setting and all Twilio call routing remain unchanged.

## v0.2.42 targeted voice-wait and service-state corrections (2026-10-25)

- During long NBB tools, repeat short, truthful progress messages at a 9–12 second interval after the configured initial delay; avoid overlapping caller speech or active AI responses. Clear *all* tool progress timers on either success or failure, including speech-deferred timers.
- Close the additional-services checkpoint for an explicit caller completion response to a recently spoken additional-services question, even when that question was generated without the deterministic tool gate.
- After successfully validating an address, if the caller already closed service collection, tell the Realtime agent to proceed directly to availability instead of reopening the optional-service question.
- Does not alter Proxy/NBB live-calendar searches, slot eligibility, pricing, booking writes, or Twilio routing. A 48-second availability lookup still requires NBB-side performance profiling.

## v0.2.44 cost hygiene
See RELAY-v0.2.44-COST-AND-CONVERSATION-HYGIENE.txt for scope, deployment cautions, and inherited improvements.

## v0.2.45 conversation/waiting fixes
See RELAY-v0.2.45-VOICE-QUALITY-REPAIR.txt.

## v0.2.46 targeted confirmed-phone/notes repair (2026-10-27)

- A repeated model-invoked `voice_set_booking_phone` cannot clear a previously confirmed phone or reopen the contact-confirmation gate. Only an explicit caller-requested correction can permit replacement.
- A clear "no" in reply to the **most recent booking-notes question** resolves notes, never rejects the booking phone.
- After booking phone confirmation, the next prompt explicitly asks for the missing customer name, then remaining notes or booking preparation and final authorization.
- No Twilio, OpenAI model, Proxy, NBB, availability, service selection, pricing, quote, booking-write, SMS or email integration contracts changed.
- Local simulated regression tests do not establish the exact hidden tool sequence on a production call. Review the private troubleshooting timeline for that.

## v0.2.47 targeted Voice workflow and usage observability (2026-10-27)

- Prevent notes text from reopening already-closed optional service selection while allowing explicit service additions.
- Treat ambiguous multiple-window acceptances as unselected until the caller identifies a specific option. Booking preparation enforces this requirement, not just spoken guidance.
- Retain one confirmed email in Relay state, permit explicit corrections, and count stale duplicate email readbacks without logging the address.
- Reduce separate standalone acknowledgements through a short delivery instruction, and report per-call uncached input, cache share and highest input-token response reasons.
- No model switch, Twilio integration change, Proxy update, NBB edit, or dollar-cost guarantee.

See `RELAY-v0.2.47-VOICE-STATE-AND-COST-OBSERVABILITY.txt` for regression scope and staging steps.


Previous release: 0.2.53, PROXY-UNCHANGED revision. Keep Proxy 2.55 as-is. Existing installation: replace only Relay source; retain existing settings and environment. See RELAY-v0.2.53-RETURNING-CALLER.txt.

Previous release: 0.2.55 — bounded returning-caller startup wait and privacy-safe recognition diagnostics. Requires NBB 164 for personalization; existing Proxy 2.55 remains unchanged.

Previous release: 0.2.56 — exclusive returning-customer greeting selection. NBB 164 and Proxy 2.55 remain unchanged. See RELAY-v0.2.56-EXCLUSIVE-RETURNING-GREETING.txt.

Previous release: 0.2.57 — complete name-free returning-caller greeting. Keep NBB 164 and Proxy 2.55 unchanged. See RELAY-v0.2.57-COMPLETE-RETURNING-GREETING.txt.

## v0.2.58 — returning address clarification
Requires NBB 165 for specific clarification codes and spoken number normalization. Uses the unchanged authenticated Proxy 2.55 route. No greeting changes. See release notes.

## v0.2.59 — verified returning contact and stable prompt transport

Deploy with NBB 166; Proxy 2.55 is unchanged. Existing environment variables remain valid. Routine explicit responses retain the tenant session prompt and append scoped continuation guidance. For a reversible prompt-transport rollback, set `RELAY_STABLE_RESPONSE_PROMPT=0` (default `1`). Existing context budget configuration is unchanged. See `RELAY-v0.2.59-CONTACT-CACHE.txt` for implementation, checks and limitations.

## v0.2.60 — exclusive upcoming greeting, single historical contact confirmation

Deploy Relay only alongside existing NBB 166 and Proxy 2.55. Stable prompt caching stays enabled. The new checkpoint response hold is enabled by default and can be disabled with `RELAY_CHECKPOINT_RESPONSE_HOLD=0` if a live-call timing regression occurs; no new required environment variables. No scheduling, pricing, route calculations, or model/voice changes. See `RELAY-v0.2.60-TARGETED-CONVERSATION.txt`.

## v0.2.61 — booking completion hangup

Relay-only update. Keep NBB 166 and Proxy 2.55 unchanged. Following a successful booking commit, a terminal closing state requests one final confirmation, waits for its Twilio playback mark, and uses the existing authenticated hangup endpoint. See `RELAY-v0.2.61-BOOKING-COMPLETION.txt` for scope and failure behavior.
