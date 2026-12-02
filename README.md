# Make_GLEAlarm

A Python service for analyzing real-time and archived Neutron Monitor (NM) count rates to detect Ground Level Enhancement (GLE) events, publish data products for dashboards (e.g., Grafana), and dispatch email notifications via GNU Mailman 3.

Developed and maintained by the Bartol Research Institute (Simpson Neutron Monitor Network).

## Features

* **Real-Time GLE Detection:** Continuously monitors 1-minute neutron monitor count rates across stations configured in `NMStations.csv` and evaluates station-level alert thresholds.
* **Tiered Alert Statuses:** Classifies space weather conditions based on the number of active alert stations (`InAlert=True`) exceeding threshold:
  * `0` — **Quiet**
  * `1` — **Watch**
  * `2` — **Warning**
  * `≥ 3` — **Alert**
* **Mailman 3 Announce-Only Queue Injection:** Injects formatted alert summaries directly into the local Mailman 3 incoming queue (`/etc/mailman3/mailman.cfg`) for Watch, Warning, and Alert mailing lists without receiving incoming emails.
* **Data Exports & Dashboard Support:** Writes rolling 2-day data to a local SQLite database (`GLE_Alarm_2days.db`) for Grafana, exports per-station increase files (`txt`, `csv`, `json`), archives alarm snapshots, and supports optional daily CSV dumps.
* **Historical Replay Mode:** Replays past events from either NMDB monthly archive files or previously generated `GLE_Day` CSV files.

## Repository Contents

* `Make_GLEAlarm.py` — Main analysis, alerting, and data export script (current version: `1.39.0`).
* `NMStations.csv` — Station metadata, scaling factors, alert participation flags (`InAlert`), and baseline history values.
* `LICENSE` / `NOTICE` — Apache License 2.0 and copyright notices.

## Prerequisites

* **Python:** **Python 3.12** is recommended
* **Python Packages:**
  * `pandas` (**3.0 required**)
  * `numpy`
  * `matplotlib`
  * `mailman` (GNU Mailman 3 core libraries)
* **Mailman 3 Setup:**
  * Installed in a virtual environment following the official [Mailman 3 virtualenv installation instructions](https://docs.mailman3.org/en/latest/install/virtualenv.html).
  * Configured as **announce-only**: `Make_GLEAlarm.py` initializes Mailman using `/etc/mailman3/mailman.cfg` and directly enqueues outbound alert messages into Mailman's `in` switchboard queue. The lists are not configured to receive inbound emails.
* **System Services (for production alerting):**
  * `mailman3` and `mailmanweb`
  * `postfix`
  * `postgresql`
* **Permissions:** The user running the script must have read/write access to the configured input/output directories and belong to the `mailman` group to enqueue messages directly into Mailman 3.

## Configuration

### Station List (`NMStations.csv`)
Must be present in the working directory. Defines each neutron monitor station's NMDB tag, display label, coordinates, scaling factors (`Fact`, `sFact`), historical baseline (`History`), and whether the station contributes to GLE alert triggers (`InAlert`).

### Alert State (`lastemails.json`)
In real-time mode, `Make_GLEAlarm.py` reads and updates `./lastemails.json` in the working directory to track the timestamps of the most recent Watch, Warning, and Alert emails and prevent duplicate notifications.

### Mailing Lists
Mailing lists are selected automatically based on the runtime mode:

| Mode | Flag | Mailing List(s) |
| :--- | :--- | :--- |
| **Production** | `-p` | `glewatch@gle.bartol.udel.edu`, `glewarning@gle.bartol.udel.edu`, `glealert@gle.bartol.udel.edu` |
| **Development** | *(default)* | `gletest@gle.bartol.udel.edu` |
| **Replay** | `-r` | `glereplay@gle.bartol.udel.edu` |

## Command-Line Options

```text
python3 Make_GLEAlarm.py [OPTIONS]