# SteamReviewsLive

Continuously catalogs Steam games and crawls their recent reviews into resumable SQLite batches.
The project can store everything locally or publish catalog, checkpoint, and review data to a HuggingFace dataset.

## What it does

- Fetches games and DLC from Steam PICS, plus release metadata from the public Store API.
- Crawls `IUserReviewsService/GetAppReviews` with cursor-based pagination.
- Reuses a per-app recent-review frontier to avoid downloading the same newest reviews repeatedly.
- Writes reviews into open SQLite batches, freezes batches above 3 GiB or on a safe exit, and optionally publishes them with additional information (checkpoint, info) atomically.
- Tracks priorities, run counts, completed appids, and incomplete crawl results for resumable scheduled runs.
- Runs calendar-based hot/tail scheduling and keeps per-week progress in `scheduler/progress.json`.

## Requirements

- Python 3.12+
- [`uv`](https://docs.astral.sh/uv/)
- A HuggingFace dataset and write authentication if remote publishing is needed

```bash
uv sync
```

## Local quick start

Catalog:

```bash
python -m PICS.info_fetcher --base-path data --release-scope unreleased
```

Reviews:

```bash
python -m pipeline.cli --base-path data --workspace local \
  --min-priority 0 --include-unprioritized \
  --continue-from-checkpoint
```

Crawl selected appids:

```bash
python -m pipeline.cli --base-path data --workspace local --appids 730,570
```

Crawl options:

- `--clear-run` resets completed appids for the selected checkpoint filter.
- `--clear-recent-entries` forces a fresh review fetch for selected or all apps.
- `--until-timestamp UNIX_SECONDS` applies a run-wide review timestamp cutoff.
- `--max-priority VALUE` can be combined with `--min-priority` to select a priority band, but at least one must be present.
- `--steam-maintenance-*` overrides the default UTC maintenance window.
- `OPEN_BATCH_BYTES` overrides the default 3 GiB batch size.

A Steam Web API key is optional. Set `STEAM_WEBAPI_KEY` to reduce rate-limit pressure.

## Data layout

Local workspace:

```text
data/
├── db/
│   ├── info/steam_apps_info.db
│   └── merged/<timestamp>.db.tmp
├── checkpoints/checkpoint.json
└── runlog/
```

Frozen files are `<timestamp>.db` under `db/merged/`. Remote HF datasets layout:

```text
info/steam_apps_info.db
checkpoints/checkpoint.json
merged/<timestamp>.db
```

In remote mode, the pipeline reconciles local and Hub state, retries unpublished frozen batches, and publishes the info database, checkpoint, and frozen batches in one atomic commit. Failed publishes leave local `.db` files for retry.

## Remote mode

Authenticate with `HF_TOKEN` or configure HuggingFace OIDC:

```bash
export HF_TOKEN=hf_...

python -m PICS.info_fetcher --base-path data --workspace remote \
  --hf-repo YOUR_USER/YOUR_DATASET

python -m pipeline.cli --base-path data --workspace remote \
  --hf-repo YOUR_USER/YOUR_DATASET \
  --min-priority 0 --include-unprioritized \
  --continue-from-checkpoint --auto-continue --max-minutes 10080
```

## Scheduling

Set the repository variable `HF_DATASET_REPO` to `user/dataset-name`.
Additionally configure HF OIDC or a fine-grained `HF_TOKEN` secret.

- `steam-reviews.yml` runs weekly at Wednesday 04:00 UTC.
- The rotation uses two stages: `hot` and `tail`.
- `hot` crawls the 1000 highest measured-priority released apps, plus new apps.
- `tail` distributes released appids evenly across 50 yearly crawl weeks using a stable hash.
- `pics-info.yml` refreshes the catalog every 14 days.

Each stage starts before the Tuesday/Wednesday Steam maintenance window and stops without starting a continuation if too little usable time remains.
A stage can re-dispatch its workflow, resuming from the Hub checkpoint up to six launches per week.

## Combine review batches

```bash
python -m db.combine_merged --base-path data --output all_reviews.db
```

`db.combine_merged` unions finished `db/merged/*.db` files and upserts on Steam IDs:
later sorted fragments win on conflicts.

For a standalone merge of files from a directory:

```bash
python tools/hf_merge_shards.py --output steam_reviews_all.db --dir merged
```

## Server deployment

The deployment script can install, configure, validate, and optionally run the crawler as a systemd service:

```bash
./deploy/deploy.sh
```

## Large app deep dump

Some extremely high-review titles can exhaust or stop a normal cursor walk before coverage is complete.
The dedicated .patch deep-dump helper modifies the project to split a time range into independent Recent-cursor windows; it uses a separate data root and does not publish to remote.

## Notes
_Currently used as the provider for [this](https://huggingface.co/datasets/PerrySquared/SteamReviewsLive) HF dataset in a separate cloned repo to not pollute commit history with state changes._
