# SteamReviewsLive

Continuously crawl Steam store reviews into open-batch SQLite files, with optional Hugging Face remote storage and GitHub Actions scheduling.

## How it works

1. **PICS + Store API** maintain an app catalog in `steam_apps_info.db` (ids, types, release fields, priority).
2. **Reviews crawl** walks the Steam `appreviews` API with `filter=recent`, page by page, into a shared open batch (`db/merged/<ts>.db.tmp`).
3. **First pass** for an app goes from the newest review backward until the list ends. **Later passes** stop at a stored **RecentEntry** frontier (a few newest timestamps), so only new reviews are fetched.
4. **Trusted finishes** update priority, optional RunData, RecentEntry, and checkpoint. Aborts remove that app's rows from the open batch.
5. **Open batch size** defaults to **3 GiB** (`OPEN_BATCH_BYTES`). On flush, `*.db.tmp` is renamed to `*.db` and (in remote mode) published.
6. **Remote mode** treats Hub as source of truth: pull `info` + checkpoint → work locally → atomic commit of checkpoint + info [+ frozen `merged/*.db`]. Failed publish leaves local `*.db` for retry. Before freeze/publish, apps in the open batch that are not on the checkpoint are stripped (incomplete after kill/OOM).
7. **Scheduling** runs PICS once per cadence, then review slices until the priority queue drains; budget hits continue from checkpoint without re-running PICS.

## Setup

```bash
uv sync
```

Requires Python 3.12+.

## Local crawl

```bash
# catalog (app list + metadata)
python -m PICS.info_fetcher --base-path . --release-scope unreleased

# reviews (default wall-clock budget 350 minutes; maintenance alignment on by default)
python -m pipeline.cli --base-path . --workspace local \
  --min-priority '0+unprioritized' --max-minutes 350

# specific apps
python -m pipeline.cli --base-path . --workspace local --appids 730,570

# resume after interrupt / budget stop
python -m pipeline.cli --base-path . --workspace local \
  --min-priority '0+unprioritized' --continue-from-checkpoint
```

Open batch: `db/merged/<ts>.db.tmp` → freeze to `*.db` on flush. Metadata: `db/info/steam_apps_info.db`.

Optional env:

```bash
export OPEN_BATCH_BYTES=$((3 * 1024 * 1024 * 1024))   # e.g. freeze when above 3 GiB
```

## Remote (Hugging Face)

```bash
export HF_TOKEN=hf_...   # write token, or use GHA OIDC

# catalog → Hub
python -m PICS.info_fetcher --base-path . --release-scope unreleased \
  --workspace remote --hf-repo YOUR_USER/YOUR_DATASET

# reviews → Hub
python -m pipeline.cli --base-path . --workspace remote \
  --hf-repo YOUR_USER/YOUR_DATASET --min-priority '0.001+unprioritized'

# long run (large budget; still capped before weekly Steam maintenance by default)
python -m pipeline.cli --base-path . --workspace remote \
  --hf-repo YOUR_USER/YOUR_DATASET --min-priority '0+unprioritized' \
  --continue-from-checkpoint --max-minutes 10080
```

Disable maintenance alignment only if you intentionally crawl through the weekly blackout:

```bash
python -m pipeline.cli ... --no-align-to-steam-maintenance
```

Hub layout: `info/steam_apps_info.db`, `checkpoints/checkpoint.json`, `merged/<ts>.db`.

Auth: `HF_TOKEN` / `HUGGING_FACE_HUB_TOKEN`, or GitHub Actions OIDC (`permissions: id-token: write`). Never commit tokens.

## Deployment

Interactive bootstrap (prompts for paths, HF repo, token; writes `~/.config/steamreviews.env` with mode `600`):

```bash
git clone <this-repo> && cd SteamReviewsLive
./deploy/deploy.sh
```

Useful modes:

| Command | Purpose |
|---------|---------|
| `./deploy/deploy.sh` | Interactive setup + install |
| `./deploy/deploy.sh --check` | Validate env without crawling |

Required for remote work: **`HF_TOKEN`**, **`HF_DATASET_REPO`**, **`STEAM_BASE`**, **`REPO_DIR`**.  
Optional: `GIT_URL` (`skip` if the tree is already present), `MIN_PRIORITY`, `SMOKE_APPIDS`.

After setup, a typical long crawl under **tmux**:

```bash
tmux new -s crawl
source ~/.config/steamreviews.env
source "$REPO_DIR/.venv/bin/activate"
cd "$REPO_DIR"

python -m pipeline.cli \
  --base-path "$STEAM_BASE" \
  --workspace remote \
  --hf-repo "$HF_DATASET_REPO" \
  --min-priority '0+unprioritized' \
  --continue-from-checkpoint \
  --max-minutes 10080
```

## GitHub Actions

Workflow: `.github/workflows/steam-reviews.yml`.

1. Set repository variable **`HF_DATASET_REPO`** to `user/dataset-name`.
2. Configure HF OIDC or a token secret as needed.
3. **Run workflow** → operation **`boot`** for a full first pass (`0+unprioritized`), or **`custom`** with a priority threshold.

Scheduled cadences (weekly → yearly) use decreasing `min_priority` filters and `+unprioritized`. Continuations resume from the Hub checkpoint without re-running PICS. Default `max_minutes` in the workflow is **350**, with maintenance alignment available as in the CLI.

## Combine published batches

```bash
python -m db.combine_merged --base-path . --output all_reviews.db
```

Unions `db/merged/*.db` (or explicit paths). Upserts on `recommendationid` / `steamid` / etc.; later files win on conflict.

## Notes

- Updates use a RecentEntry timestamp frontier (not a full re-download).
- `total_reviews` from the API is a snapshot; small diffs vs counted rows are normal.
- HTTP 429 responses use exponential backoff (capped); large titles may pause for minutes.
- Prefer `--continue-from-checkpoint` after interrupts; avoid `--clear-run` unless you intentionally reset completed appids for that filter.
