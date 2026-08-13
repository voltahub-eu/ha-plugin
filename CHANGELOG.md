# Changelog

All notable changes to this integration are documented here. Format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versioning follows
[Semantic Versioning](https://semver.org/).

## [0.2.4] - 2026-08-13

### Fixed
- `hassfest` failed on manifest key ordering ("domain, name, then
  alphabetical order") — reordered `manifest.json`'s keys accordingly.

## [0.2.3] - 2026-08-13

### Fixed
- CI's `version-check` job was comparing `manifest.json`'s version against
  the latest git tag, which broke on every release once a tag landed on
  the same commit as the version bump (version == latest tag registered as
  "not newer", a false failure). Now compares against the previous commit
  instead.
- `hassfest` failed because `history_sync.py` uses
  `homeassistant.components.recorder` without declaring it — added
  `"after_dependencies": ["recorder"]` to `manifest.json`.
- `hacs` validation failed on a missing `LICENSE` file — added (MIT).

### Note
- `hacs` validation also flags a missing repository description and topics
  — those are GitHub repository settings, not files, and need to be set
  manually via github.com/voltahub-eu/ha-plugin → About → gear icon.

## [0.2.2] - 2026-08-13

### Changed
- The "All-in prices" switch now lives on the Electricity prices device
  instead of the agent-wide `_Agent` device — it's a price-display setting,
  not an agent setting. It still affects gas-price sensors too (there is
  only one variant setting shared between both commodities).

## [0.2.1] - 2026-08-13

No functional changes — release used to verify the HACS/HA update-detection
flow end-to-end after setting up version management.

## [0.2.0] - 2026-08-13

### Changed
- **Breaking**: renamed the integration domain from `mijnthuisdata_agent` to
  `voltahub` (and the display name from "MijnThuisData Agent" to "Voltahub").
  Existing installations must remove and re-add the integration — config
  entries do not migrate automatically across a domain rename.
- **Breaking**: the accepted device-token prefix changed from `mtd_agent_` to
  `vh_br_`, matching what the backend actually issues. Tokens starting with
  the old prefix are no longer accepted.
- All code comments, docstrings, and user-facing strings translated from
  Dutch to English; `strings.json`/`translations/en.json` are now the
  English source, `translations/nl.json` remains the Dutch HA-UI translation.
- Device manufacturer is now always reported as "Voltahub", regardless of
  the underlying hardware brand (previously hardcoded to "HomeWizard" for
  every sub-integration, which was also wrong for Enphase-sourced devices).
- `config_flow`'s token validation now narrows its exception handling to
  actual network/HTTP/JSON failures instead of swallowing every exception as
  "cannot_connect".

### Added
- Local brand icon support via `custom_components/voltahub/brand/`, so the
  icon shows in Home Assistant's UI without depending on the integration
  being listed in the public `home-assistant/brands` repository.
- `hacs.json`, packaging metadata, and a HACS/hassfest-validating CI
  workflow.
- Test suite covering the reading queue, token validation, and config flow.

## [0.1.0] - 2026-08-12

Initial version, as `mijnthuisdata_agent`.
