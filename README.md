# SteamReviewsLive

Continuously crawl Steam store reviews into open-batch SQLite files, with optional Hugging Face remote storage and GitHub Actions scheduling.

## How it works

1. **PICS + Store API** maintain an app catalog in `steam_apps_info.db` (ids, types, release fields, priority).
2. **Reviews crawl** walks the Steam `appreviews` API with `filter=recent`, page by page, into a shared open batch (`db/merged/<ts>.db.tmp`).
3. **First pass** for an app goes from the newest review backward until the list ends. **Later passes** stop at a stored **RecentEntry** frontier (a few newest timestamps), so only new reviews are fetched.
4. **Trusted finishes** update priority, optional RunData, RecentEntry, and checkpoint. Aborts remove that app's rows from the open batch.
5. **Remote mode** treats Hub as source of truth: pull `info` + checkpoint → work locally → atomic commit of checkpoint + info [+ frozen `merged/*.db`]. Failed publish leaves local `*.db` for retry.
6. **Scheduling** runs PICS once per cadence, then review slices until the priority queue drains; budget hits continue from checkpoint without re-running PICS.

## Setup

```bash
uv sync
```

Requires Python 3.12+.

## Local crawl

```bash
# catalog (app list + metadata)
python -m PICS.info_fetcher --base-path . --release-scope unreleased

# reviews
python -m pipeline.cli --base-path . --workspace local \
  --min-priority '0+unprioritized' --max-minutes 350

# specific apps
python -m pipeline.cli --base-path . --workspace local --appids 730,570
```

Open batch: `db/merged/<ts>.db.tmp` → freeze to `*.db` on flush. Metadata: `db/info/steam_apps_info.db`.

## Remote (Hugging Face)

```bash
export HF_TOKEN=hf_...   # write token, or use GHA OIDC

python -m pipeline.cli --base-path . --workspace remote \
  --hf-repo YOUR_USER/YOUR_DATASET --min-priority '0.001+unprioritized'
```

Hub layout: `info/steam_apps_info.db`, `checkpoints/checkpoint.json`, `merged/<ts>.db`.

Auth: `HF_TOKEN` / `HUGGING_FACE_HUB_TOKEN`, or GitHub Actions OIDC (`permissions: id-token: write`).

## GitHub Actions

Workflow: `.github/workflows/workflows.yml`.

1. Set repository variable **`HF_DATASET_REPO`** to `user/dataset-name`.
2. Configure HF OIDC or a token secret as needed.
3. **Run workflow** → operation **`boot`** for a full first pass (`0+unprioritized`), or **`custom`** with a priority threshold.

Scheduled cadences (weekly → yearly) use decreasing `min_priority` filters and `+unprioritized`. Continuations resume from the Hub checkpoint without re-running PICS.

## Combine published batches

```bash
python -m db.combine_merged --base-path . --output all_reviews.db
```

Unions `db/merged/*.db` (or explicit paths). Upserts on `recommendationid` / `steamid` / etc.; later files win on conflict.

## Notes

- Updates use a RecentEntry timestamp frontier (not a full re-download).
- `total_reviews` from the API is a snapshot; small diffs vs counted rows are normal.