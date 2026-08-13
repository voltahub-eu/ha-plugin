<p align="center"><img src="https://raw.githubusercontent.com/voltahub-eu/ha-plugin/main/logo.png" alt="Voltahub" width="360"></p>

# Voltahub — Home Assistant integration

[Voltahub](https://voltahub.eu) collects, combines and enriches your home's **energy data** — independent of supplier or brand — so you always have one complete, long-term view of your energy use.

This custom integration connects your Home Assistant installation to Voltahub. It sends your energy readings (electricity, water, solar) to the platform, and in return gives you local HA sensors for:

- **Solar production forecasts**, so your own HA automations can plan ahead
- **Dynamic electricity/gas prices** (current, average, lowest/highest today and tomorrow), so your own HA automations can shift usage to cheaper hours
- *(coming soon)* a smart energy plan, combining your usage, production, and pricing into automated recommendations

## Supported sources

- **Local device polling** — for meters that don't have a Home Assistant integration of their own, the agent connects to the device directly over your local network at a regular interval and reads its measurements itself.
- **Existing Home Assistant integrations** — for devices HA already supports natively, the plugin simply follows the entities that integration already creates, without a separate collector.

Either way, only the sub-integrations you've activated for your home on the Voltahub platform are synced — nothing is read or sent for anything you haven't enabled there.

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

## Reporting issues

Use this repository's [issue tracker](https://github.com/voltahub-eu/ha-plugin/issues).
