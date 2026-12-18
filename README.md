# Bazarr Subtitle Translation Automation Script

A Python script that automates subtitle translation in Bazarr by leveraging its API. The script periodically scans Bazarr's wanted list for missing subtitles, checks whether an existing subtitle can serve as a translation source, and queues translation requests through Bazarr's API so that Bazarr tracks the results.

> ⚠️ **Critical Warning**
>
> This script can trigger **a high volume of subtitle translations** automatically depending on the settings.
> If your Bazarr instance is linked to a **paid translation service**, this could lead to **unexpected charges**.
>
> The following limits exist to mitigate this:
>
> - `MAX_RETRIES` (default: 3): a failing translation is skipped after this many failed attempts
> - `RETRY_BACKOFF_SECONDS` (default: 300): increasing delay between retries of a failed translation
> - `MAX_TRANSLATIONS_PER_SCAN` (default: 0, unlimited): caps how many translation requests are queued per scan cycle (series and movies combined)
> - `TRANSLATION_DELAY_SECONDS` (default: 0, disabled): minimum wait between two translation requests, a simple rate limiter
> - `DRY_RUN` (default: `false`): log the translations that would be requested without sending anything to Bazarr
>
> Rate limiting is only active if `TRANSLATION_DELAY_SECONDS` is set, so configure the limits and monitor your usage. Use `DRY_RUN=true` together with `--once` to validate a new configuration before enabling real translations.

---

## Features

- Automatically scans movies and series for missing subtitles on a configurable interval.
- Detects the regular, forced and hearing-impaired variants of each missing language and translates each variant as a separate request with the correct target flags.
- Chooses a source subtitle in one of the configured base languages, preferring a source whose forced/hearing-impaired flags match the missing variant.
- Skips source subtitles younger than a configurable minimum age, so Bazarr gets time to obtain a proper subtitle from its providers first.
- Deduplicates requests: a video/language/variant combination that is queued or already being translated is never queued twice.
- Retry limit (`MAX_RETRIES`) and increasing retry backoff (`RETRY_BACKOFF_SECONDS`) so a permanently failing translation cannot hammer a (paid) translation service.
- Per-scan-cycle cap (`MAX_TRANSLATIONS_PER_SCAN`) shared between the series and movies scan.
- Re-queue cooldown (`REQUEUE_COOLDOWN_SECONDS`) that suppresses duplicate requests while Bazarr re-indexes a freshly translated subtitle.
- Optional global delay between translation requests (`TRANSLATION_DELAY_SECONDS`), enforced across all worker threads.
- Dry-run mode (`DRY_RUN`) to preview which translations would be requested without sending anything to Bazarr.
- Configurable scanning interval and worker concurrency (`NUM_WORKERS`).
- Fail-fast startup: validates the configuration and verifies the Bazarr connection and API key before scanning, exiting with a clear error on problems.
- Graceful shutdown on `SIGINT`/`SIGTERM`: finishes the current scan, honors the signal during waits and rate-limit delays, and lets active requests finish without starting more queued work.
- `--once` flag to run a single scan cycle, wait for its queued translations to finish, and exit.
- Logs to a daily-rotated file and to stdout (visible via `docker logs`), with a per-scan summary of skipped translations.

---

## Why?

Bazarr supports subtitle translation via Lingarr, and Lingarr can perform automatic subtitle translations. However, when subtitles are translated directly through Lingarr (outside of Bazarr's request system), **Bazarr is unaware of those translations**. As a result:

- Bazarr does not register the translated subtitles in its internal state.
- Bazarr will never attempt to **upgrade** or **replace** the translated subtitles with higher-quality versions from its indexers.

This script was created to address that gap. It automates the process of requesting translations **through Bazarr's API**, so:

- Bazarr tracks the translations.
- Upgrades to translated subtitles are possible [(if the proper setting is set, see section)](#translated-subtitle-upgrade).
- Everything integrates smoothly with Bazarr's native behavior.

Since Bazarr currently has **no automation features** for translation (the process is fully manual), this script bridges that functionality gap by making translation automatic and trackable.

---

## How It Works

Each scan cycle performs the following steps (series first, then movies):

1. **Scan**: The script calls Bazarr's wanted API (`/api/episodes/wanted` and/or `/api/movies/wanted`, depending on `SERIES_SCAN`/`MOVIES_SCAN`) to get every video that is missing one or more subtitles.
2. **Filter missing languages**: Only missing subtitles whose language is in `TO_LANGUAGES` are considered. The regular, forced and hearing-impaired variants of a language are distinct entries and are handled separately. Entries already queued or in progress are skipped.
3. **Fetch metadata**: For the remaining videos, full metadata is fetched (`/api/episodes` or `/api/movies`) to learn which subtitles already exist. Malformed API entries are logged and skipped individually instead of discarding the whole response.
4. **Match a source subtitle**: A missing subtitle can be translated when an existing subtitle is available that:
   - is an **external file** (embedded subtitles have no path and cannot be used),
   - is in one of the `BASE_LANGUAGES`,
   - is **not** already in the missing subtitle's own language (guard against overlapping base/target lists),
   - is at least `MIN_SUBTITLE_AGE_SECONDS` old (based on the file's modification time) when the age gate is enabled.

   When several sources qualify, one with forced/hearing-impaired flags matching the missing variant is preferred; otherwise the first candidate is used (mirroring Bazarr's manual translate dialog).
5. **Queue filters**: Matched translations are skipped when they exceeded `MAX_RETRIES`, when their retry backoff has not elapsed, or when they completed less than `REQUEUE_COOLDOWN_SECONDS` ago (Bazarr may not have re-indexed the new subtitle yet). In `DRY_RUN` mode they are logged instead of queued.
6. **Budget cap**: At most `MAX_TRANSLATIONS_PER_SCAN` translations are queued per cycle, shared between the series and movies scan (series is scanned first). `0` disables the cap. The cap is applied after the filters, so skipped and duplicate items do not consume budget; matches beyond the cap are deferred to the next cycle.
7. **Translate**: Worker threads (`NUM_WORKERS`) pick tasks from the queue and send a `PATCH /api/subtitles` request with `action=translate` to Bazarr. When `TRANSLATION_DELAY_SECONDS` is set, requests of all workers are spaced globally by at least that many seconds. The request carries the target language, the target forced/hi flags, the source file path, the video type (`episode`/`movie`) and id, and `original_format=True`.
8. **Bookkeeping**: A successful request clears the task's failure state and, when the cooldown is enabled, records a completion timestamp. A failed request increments the failure counter and records its time; the retry delay is `RETRY_BACKOFF_SECONDS` multiplied by the number of failures. The task becomes eligible again after that delay, until `MAX_RETRIES` is reached.

All state (queue, failure counters and timestamps, completion timestamps) is **kept in memory only**. Restarting the process resets retry counters, backoff, and cooldowns; translations that were queued but not yet processed are re-discovered on the next scan because Bazarr still reports them as missing.

---

## Configuration

The script is configured via environment variables, read from a `.env` file in the same directory (if present) and from the environment itself. Below is a list of supported variables with their descriptions and default values:

[Docker compose example](#docker-compose-example)

| Variable                      | Description                                                                                                                                                                              | Default          |
| ----------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------- |
| `BAZARR_BASE_URL`             | The full base URL of your Bazarr instance (e.g., `http://localhost:6767`). Trailing slashes are stripped automatically.                                                                 | **Required**     |
| `BAZARR_API_KEY`              | Your Bazarr API key. This is required to authenticate API calls.                                                                                                                         | **Required**     |
| `BASE_LANGUAGES`              | Comma-separated list of subtitle languages to use as source for translation in code2 (e.g., `en,fr`). Case-insensitive; values are normalized to lowercase.                             | required         |
| `TO_LANGUAGES`                | Comma-separated list of subtitle languages that should be present or translated to, in code2 (e.g., `en,fr`). Case-insensitive; values are normalized to lowercase.                     | required         |
| `TRANSLATION_REQUEST_TIMEOUT` | Time (in seconds) to wait for a translation request to complete before considering it failed (see [Note 2](#notes)).                                                                    | 900 (15 minutes) |
| `NUM_WORKERS`                 | Number of worker threads handling translation queue requests in parallel, i.e. how many translations can be processing at the same time. Must be at least 1.                            | 1                |
| `INTERVAL_BETWEEN_SCANS`      | Interval (in seconds) between each automatic scan of your Bazarr library. Must be at least 1.                                                                                            | 300 (5 minutes)  |
| `MIN_SUBTITLE_AGE_SECONDS`    | Minimum age (in seconds) of a source subtitle file before it may be queued for translation. Gives Bazarr time to obtain the subtitle from its providers first (see [Note 5](#notes)).    | 86400 (24 hours) |
| `MAX_RETRIES`                 | How often a failing translation is retried before it is skipped for the lifetime of the process. 0 disables the limit.                                                                   | 3                |
| `RETRY_BACKOFF_SECONDS`       | Base delay between retries. The wait is this value multiplied by the current failure count, so retries back off linearly. 0 disables backoff.                                           | 300              |
| `MAX_TRANSLATIONS_PER_SCAN`   | Maximum number of translation requests queued per scan cycle (series and movies combined). 0 disables the limit.                                                                         | 0 (unlimited)    |
| `TRANSLATION_DELAY_SECONDS`   | Minimum time (in seconds) to wait between two translation requests sent to Bazarr, enforced across all workers. A simple rate limiter that protects a (paid) translation service from bursts. `0` disables the delay. | 0 (disabled)     |
| `REQUEUE_COOLDOWN_SECONDS`    | Minimum time (in seconds) before a translation may be queued again after it completed, to avoid duplicate requests while Bazarr re-indexes the new subtitle. `0` disables the cooldown. | 300              |
| `SHUTDOWN_TIMEOUT_SECONDS`    | Maximum time to wait for queue draining and workers during shutdown after the current scan. `0` applies no application-level deadline.                                                | 0 (no deadline)  |
| `DRY_RUN`                     | When `true`, only log the translations that would be requested, without sending anything to Bazarr.                                                                                      | false            |
| `LOG_LEVEL`                   | Logging level. Options: `DEBUG`, `INFO`, `WARNING`, `ERROR`. An unknown value exits with an error.                                                                                       | INFO             |
| `LOG_DIRECTORY`               | Directory where logs will be saved. Will be created if it doesn't exist.                                                                                                                 | logs/            |
| `LOG_BACKUP_COUNT`            | Number of rotated (daily) log files to keep.                                                                                                                                             | 4                |
| `SERIES_SCAN`                 | Whether to scan TV series for missing subtitles (`true` or `false`).                                                                                                                     | true             |
| `MOVIES_SCAN`                 | Whether to scan movies for missing subtitles (`true` or `false`).                                                                                                                        | true             |

### Value parsing and validation

- Boolean variables (`DRY_RUN`, `SERIES_SCAN`, `MOVIES_SCAN`) accept `true`/`1`/`yes`/`on` and `false`/`0`/`no`/`off` (case-insensitive). Any other value exits with an error.
- Integer variables must parse as integers; invalid values exit with an error.
- At startup the script validates the configuration and exits with a clear message when: a required variable is missing, a language code is not exactly 2 characters, both `SERIES_SCAN` and `MOVIES_SCAN` are disabled, or a numeric value is out of its allowed range.
- After validation, the script verifies that Bazarr is reachable at `BAZARR_BASE_URL` and that `BAZARR_API_KEY` is valid, and exits immediately if not.
- With `LOG_LEVEL=DEBUG`, the full configuration is logged at startup (the API key is never logged), followed by a startup banner stating the version, dry-run status, worker count and scan interval.

### Notes

> **Note 1:**
> You must provide both `BAZARR_BASE_URL` and `BAZARR_API_KEY` for the script to interact with your Bazarr server.

> **Note 2 — avoid duplicate translation requests:**
> The `TRANSLATION_REQUEST_TIMEOUT` value **must be set to at least the longest time** it typically takes to complete a subtitle translation. The translate request is synchronous: the worker waits for Bazarr to finish. If the timeout fires, the request is counted as failed and becomes eligible for re-queueing after `RETRY_BACKOFF_SECONDS` — while Bazarr may still be translating server-side, which can still result in a duplicate (paid) translation. Backoff reduces immediate retries but does not replace a sufficient request timeout.

> **Note 3:**
> `BASE_LANGUAGES` determines which subtitle languages can be used as source material for translation.
> `TO_LANGUAGES` sets the target subtitle languages you want to ensure are available. The script will attempt to translate from any available `BASE_LANGUAGES` to any missing `TO_LANGUAGES`.
> Base languages can be repeated in to languages and vice versa; a subtitle is never used as a source for its own language.

> **Note 4:**
> If you want Lingarr to do the translation check the [Lingarr section](#lingarr).

> **Note 5 — media path mapping:**
> When the age gate is enabled, `MIN_SUBTITLE_AGE_SECONDS` checks the modification time of subtitle files on disk. This requires the media directory to be mounted in this container **at the exact same path Bazarr reports**. If the path is not mounted, every subtitle is skipped with a warning in the log. Setting `MIN_SUBTITLE_AGE_SECONDS=0` disables both the age check and file inspection, so media path mapping is not required in that case.

---

## Usage

1. Set the desired environment variables or use the defaults.
2. Run the script by executing `python main.py`.
3. The script will periodically scan Bazarr via API, detect missing subtitles, and queue translation tasks as needed.

Pass `--once` to run a single scan cycle and exit instead of scanning in a loop, for example to validate a configuration together with `DRY_RUN=true`, or to drive the scans from an external scheduler.

### Shutdown behavior

After a `--once` scan, the script waits until all translations queued by that cycle have finished before stopping the workers. On `SIGINT`/`SIGTERM` (e.g. `docker stop`), it finishes the current scan, interrupts waits and rate-limit delays, prevents workers from starting additional queued items, and lets active requests finish. Unstarted translations remain for the next run.

`SHUTDOWN_TIMEOUT_SECONDS` defaults to `0`, which applies no application-level deadline; individual requests are still bounded by `TRANSLATION_REQUEST_TIMEOUT`. A positive value sets a deadline, starting after the current scan, for queue draining and worker termination. Work still unfinished at that deadline is left for the next run or interrupted when the process exits. Container runtimes can enforce their own shorter deadline, so also configure Docker's `stop_grace_period` as shown below.

---

## Logging

Logs are written to the directory specified by `LOG_DIRECTORY` (rotated daily, keeping `LOG_BACKUP_COUNT` files) **and** to stdout, so `docker logs` shows the activity. The log level is set by `LOG_LEVEL`. Each scan logs a summary, including candidates skipped because they were already queued, waiting for retry backoff or cooldown, below the minimum source age, or without a usable source, as well as translations deferred by the scan budget.

The log directory lives inside the container filesystem, so mount it as a volume (see the [Docker Compose example](#docker-compose-example)) if the logs should survive a container recreation.

---

## Lingarr

For Lingarr to do the translation, make sure to have Lingarr set up correctly in Bazarr's settings as shown below (those settings will change for you, but Lingarr has to be selected)
`Settings -> Subtitles -> Translating`

![Lingarr translation settings in bazarr](assets/lingarr_settings.png)

## Translated Subtitle Upgrade

If you want the translated subtitle to be upgraded if Bazarr finds a subtitle in that language, you MUST have the upgrade setting on, see below (those settings may change for you but `Upgrade Manually Downloaded or Translated Subtitles` must be enabled)
`Settings -> Subtitles -> Upgrading Subtitles`

![Setting for upgrading subtitles](assets/upgrade_subs_settings.png)

If set up correctly, in Bazarr's history, translations should have the "Upgradable" icon

![Upgradable shown in bazarr's history](assets/bazarr_upgrade.png)

## Docker Compose Example

A new image is built and pushed to the GitHub Container Registry automatically whenever a release is published, and the `latest` tag always points at the newest stable release. Images can also be built manually via the workflow's `workflow_dispatch` trigger by providing a tag.

```yml
services:
    bazarr-autotranslate:
        image: ghcr.io/panic3564/bazarr_autotranslate:latest
        # Restart the container after a reboot or a crash; without a
        # restart policy the automation silently stops until manual action
        restart: unless-stopped
        # Allow the default 15-minute translation request to finish on stop
        stop_grace_period: 16m
        environment:
            - BAZARR_BASE_URL=<bazarr_url>
            - BAZARR_API_KEY=<bazarr_api_key>
            - BASE_LANGUAGES=<languages>
            - TO_LANGUAGES=<languages>
            - LOG_LEVEL=info
            # any other configuration needed
        volumes:
            # if logs are wanted (must be writable by the container user)
            - ./logs:/usr/src/app/logs
            # Mount the media directory at the exact same path Bazarr reports;
            # required for MIN_SUBTITLE_AGE_SECONDS to work, e.g.:
            # - /mnt/union/data/media:/mnt/union/data/media
```

The container runs as an unprivileged user. Increase `stop_grace_period` when using a longer `TRANSLATION_REQUEST_TIMEOUT` or when a `--once` backlog can take longer to drain, or set a positive `SHUTDOWN_TIMEOUT_SECONDS` to bound the application's wait. Note that all state is in-memory: a container restart (e.g. after a reboot, due to `restart: unless-stopped`) resets retry counters, backoff, and re-queue cooldowns.

---

## Development

```bash
pip install -r requirements.txt -r requirements-dev.txt
pytest          # run the test suite
ruff check .    # lint (line length 140, see pyproject.toml)
```

- Tests live in `tests/` and use `pytest` with `httpx.MockTransport` for API mocking; no live Bazarr instance is required.
- A [devcontainer](.devcontainer/devcontainer.json) with Python 3.12 is provided.
- CI (`.github/workflows/ci.yml`) runs ruff and pytest on pushes to `main` and on every pull request.
- The Docker workflow (`.github/workflows/docker.yml`) builds the image on pull requests (without pushing) and publishes multi-arch images (`linux/amd64`, `linux/arm64`) on release publication or manual dispatch. The `latest` tag is applied to the highest stable version tag; tags containing `alpha` or `beta` are excluded. The base image is pinned by digest in the `Dockerfile`; the PR build warns when the upstream tag has moved.

## Contributing

Feel free to open issues or submit pull requests to improve this tool!
