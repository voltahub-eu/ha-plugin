<p align="center"><img src="logo.png" alt="Voltahub" width="360"></p>

# Voltahub — Home Assistant integration

This [Home Assistant](https://www.home-assistant.io/) custom integration connects your HA installation to the [Voltahub](https://voltahub.eu) platform. It forwards measurements from supported sub-integrations to the platform, either by following existing HA entities (`ha_entity`) or by polling a device locally itself (`device_poll`).

## Supported sub-integrations

- **HomeWizard P1** (device_poll)
- **HomeWizard Water** (device_poll)
- **Enphase** — via HA's official `enphase_envoy` integration (ha_entity, no dedicated collector needed)

## Installation

### Via HACS (recommended)

1. Add this repository as a [custom repository](https://hacs.xyz/docs/faq/custom_repositories/) in HACS: `voltahub-eu/ha-plugin`, category "Integration".
2. Search for "Voltahub" in HACS and install it.
3. Restart Home Assistant.

### Manual

Copy `custom_components/voltahub` into the `custom_components` folder of your Home Assistant configuration and restart.

## Configuration

1. Go to **Settings → Devices & services → Add integration**.
2. Search for "Voltahub".
3. Paste the device token (starts with `vh_br_`) that you created on the Voltahub platform.

Further configuration (which sub-integrations are active, poll interval, delivery interval) is managed centrally on the platform and pushed to the agent automatically — this does not happen in the HA UI itself. Only when a sub-integration is set to `device_poll` and the platform does not supply a host does the options flow ask for the local IP address.

## Development

For local development against a non-production backend, you can place a `.env` file next to `const.py` (`custom_components/voltahub/.env`, ignored by git) with:

```
PLATFORM_API_URL=http://localhost:8000
PLATFORM_WS_URL=ws://localhost:8000/agent/ws
```

### Tests

```
pip install -r requirements_test.txt
pytest
```

## Reporting issues

Use this repository's [issue tracker](https://github.com/voltahub-eu/ha-plugin/issues).

## Brand assets

The icon does **not** show up in HACS's own store/browse view (the list you
search through before installing) — confirmed by testing, that view still
shows a generic placeholder there regardless of `icon.png`/`logo.png` at the
repository root. That view apparently doesn't read repo-root images the way
some other HACS categories (e.g. Lovelace plugins) do for integrations.

What *does* work, confirmed by testing: once the integration is actually
**installed** (via HACS or manually) and Home Assistant is restarted, the
icon appears throughout HA core's own UI (Settings → Devices & services, the
device page, the "select brand" picker in the add-integration flow, etc.).
This works via a `brand/` subfolder bundled directly in the integration
(`custom_components/voltahub/brand/`) — HA's `brands` component checks for
this folder on the locally installed integration before falling back to the
external [home-assistant/brands](https://github.com/home-assistant/brands)
CDN (see `Integration.has_branding` in HA core's `loader.py`). No public
submission needed for this to work, as long as the running HA version
supports it (relatively recent core addition).

So: expect no icon while browsing/searching in HACS before installing —
that's normal, not a bug. It appears after install + restart.

The canonical source for all brand assets — repository-root `icon.png`/
`logo.png`, the bundled `custom_components/voltahub/brand/` folder, and the
`brands-submission/custom_integrations/voltahub/` folder (kept in the exact
layout the `home-assistant/brands` repo expects, for whenever this
integration is ready for that public PR) — is generated from the official
logo files via `python scripts/generate_brand_assets.py`.
