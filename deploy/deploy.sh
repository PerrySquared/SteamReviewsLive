#!/usr/bin/env bash
# =============================================================================
# SteamReviewsLive - VPS deployment (remote workspace + Hugging Face)
# =============================================================================
# BEFORE FIRST BOOT: fill every field marked  >>> FILL <<<
# Then:
#   chmod +x deploy/vps_deploy.sh
#   ./deploy/vps_deploy.sh          # install + smoke (needs FILL vars)
#   ./deploy/vps_deploy.sh --check  # only validate config / syntax
#   ./deploy/vps_deploy.sh --smoke  # skip apt/git; run smoke crawl only
#   ./deploy/vps_deploy.sh --crawl  # production-style crawl once
# =============================================================================
set -euo pipefail

# -----------------------------------------------------------------------------
# MUST FILL BEFORE BOOT - every >>>FILL_*<<< below (script exits if any remain)
# -----------------------------------------------------------------------------

# Hugging Face write token (fine-grained write on the dataset, or classic write)
HF_TOKEN=">>>FILL_HF_TOKEN<<<"

# Dataset repo id on the Hub, e.g. yourname/steam-reviews-live
HF_DATASET_REPO=">>>FILL_HF_DATASET_REPO<<<"

# Absolute path for db/, checkpoints/, runlog/ on this machine
STEAM_BASE=">>>FILL_STEAM_BASE<<<"          # e.g. /home/ubuntu/data/steamreviews

# Path to this repo on the VPS (directory that contains pipeline/, db/, pyproject.toml)
REPO_DIR=">>>FILL_REPO_DIR<<<"              # e.g. /home/ubuntu/apps/SteamReviewsLive

# Optional: git URL to clone if REPO_DIR is empty / missing
# Leave as >>>FILL<<< to skip clone (you must copy the tree yourself)
GIT_URL=">>>FILL_GIT_URL_OR_SKIP<<<"        # e.g. https://github.com/you/SteamReviewsLive.git  or  skip

# Linux user that will own data + run crawls (usually your login)
RUN_USER="${SUDO_USER:-${USER:-steamcrawl}}"

# Smoke-test appids (small list) and how far back to crawl (days)
SMOKE_APPIDS="40,60,100"
SMOKE_UNTIL_DAYS=30

# Production queue filter for --crawl
MIN_PRIORITY="0.001+unprioritized"

# -----------------------------------------------------------------------------
# helpers
# -----------------------------------------------------------------------------

die() { echo "ERROR: $*" >&2; exit 1; }
info() { echo "==> $*"; }

need_fill() {
  local name="$1" val="$2"
  if [[ -z "$val" || "$val" == *">>>"* || "$val" == *"FILL"* ]]; then
    die "config field $name is not set (still a >>> FILL <<< placeholder)"
  fi
}

validate_config() {
  need_fill HF_TOKEN "$HF_TOKEN"
  need_fill HF_DATASET_REPO "$HF_DATASET_REPO"
  need_fill STEAM_BASE "$STEAM_BASE"
  need_fill REPO_DIR "$REPO_DIR"
  if [[ "$GIT_URL" == *">>>"* ]]; then
    info "GIT_URL left as placeholder — will not clone; REPO_DIR must already exist"
  fi
  if [[ "$HF_DATASET_REPO" != */* ]]; then
    die "HF_DATASET_REPO must look like user/dataset (got: $HF_DATASET_REPO)"
  fi
  if [[ "$HF_TOKEN" != hf_* ]]; then
    echo "WARNING: HF_TOKEN does not start with hf_ — double-check the token" >&2
  fi
}

export_env() {
  export HF_TOKEN
  export HUGGING_FACE_HUB_TOKEN="$HF_TOKEN"
  export HF_DATASET_REPO
  export STEAM_BASE
}

activate_venv() {
  if [[ -f "$REPO_DIR/.venv/bin/activate" ]]; then
    # shellcheck source=/dev/null
    source "$REPO_DIR/.venv/bin/activate"
  else
    die "venv not found at $REPO_DIR/.venv — run full deploy first"
  fi
}

# -----------------------------------------------------------------------------
# steps
# -----------------------------------------------------------------------------

install_system_packages() {
  info "installing system packages (sudo)"
  sudo apt-get update -y
  sudo apt-get install -y git curl build-essential python3 python3-venv python3-pip
}

ensure_repo() {
  if [[ -d "$REPO_DIR/pipeline" && -f "$REPO_DIR/pyproject.toml" ]]; then
    info "repo already present at $REPO_DIR"
    return
  fi
  if [[ "$GIT_URL" == *">>>"* || "$GIT_URL" == "skip" ]]; then
    die "REPO_DIR incomplete and GIT_URL not set — clone manually or set GIT_URL"
  fi
  info "cloning $GIT_URL -> $REPO_DIR"
  mkdir -p "$(dirname "$REPO_DIR")"
  git clone "$GIT_URL" "$REPO_DIR"
}

setup_python() {
  info "python venv + dependencies"
  cd "$REPO_DIR"
  if command -v uv >/dev/null 2>&1; then
    uv sync
  else
    if [[ ! -d .venv ]]; then
      python3 -m venv .venv
    fi
    # shellcheck source=/dev/null
    source .venv/bin/activate
    pip install -U pip
    if [[ -f pyproject.toml ]]; then
      pip install -e . 2>/dev/null || pip install \
        "aiohttp>=3.14" "aiosqlite>=0.21" "huggingface-hub>=0.20" \
        "sqlalchemy>=2.0" "python-dotenv>=1.0" "tqdm>=4.66" \
        "protobuf>=3.20,<4" || true
      # steam client optional for full PICS; reviews crawl needs the rest
      pip install "aiohttp>=3.14" "aiosqlite>=0.21" "huggingface-hub>=0.20" \
        "sqlalchemy>=2.0" "tqdm>=4.66" "python-dotenv>=1.0" || die "pip install failed"
    fi
  fi
}

setup_workspace() {
  info "workspace directories under $STEAM_BASE"
  mkdir -p "$STEAM_BASE"/{db/info,db/merged,checkpoints,runlog/logs}
}

write_env_file() {
  local envf="$HOME/.config/steamreviews.env"
  info "writing $envf (chmod 600)"
  mkdir -p "$(dirname "$envf")"
  umask 077
  cat >"$envf" <<EOF
# generated by deploy/vps_deploy.sh — do not commit
export HF_TOKEN=${HF_TOKEN}
export HUGGING_FACE_HUB_TOKEN=${HF_TOKEN}
export HF_DATASET_REPO=${HF_DATASET_REPO}
export STEAM_BASE=${STEAM_BASE}
EOF
  chmod 600 "$envf"
}

create_hf_dataset() {
  info "ensure HF dataset exists: $HF_DATASET_REPO"
  activate_venv
  export_env
  python - <<'PY'
import os
from huggingface_hub import HfApi
repo = os.environ["HF_DATASET_REPO"]
api = HfApi(token=os.environ.get("HF_TOKEN"))
api.create_repo(repo_id=repo, repo_type="dataset", exist_ok=True, private=True)
print("dataset ok:", repo)
PY
}

run_smoke() {
  info "smoke crawl (remote) appids=$SMOKE_APPIDS"
  activate_venv
  export_env
  cd "$REPO_DIR"
  local until
  until=$(( $(date +%s) - SMOKE_UNTIL_DAYS * 86400 ))
  python -m pipeline.cli \
    --base-path "$STEAM_BASE" \
    --workspace remote \
    --hf-repo "$HF_DATASET_REPO" \
    --appids "$SMOKE_APPIDS" \
    --until-timestamp "$until" \
    --clear-run
  info "smoke finished — check Hub for merged/*.db + checkpoint + info"
}

run_crawl() {
  info "production crawl (remote, continue-from-checkpoint)"
  activate_venv
  export_env
  cd "$REPO_DIR"
  python -m pipeline.cli \
    --base-path "$STEAM_BASE" \
    --workspace remote \
    --hf-repo "$HF_DATASET_REPO" \
    --min-priority "$MIN_PRIORITY" \
    --continue-from-checkpoint
}

install_systemd_unit() {
  info "writing systemd unit templates under $REPO_DIR/deploy/systemd/ (enable manually)"
  mkdir -p "$REPO_DIR/deploy/systemd"
  cat >"$REPO_DIR/deploy/systemd/steamreviews.service" <<EOF
[Unit]
Description=SteamReviewsLive crawl
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
User=${RUN_USER}
WorkingDirectory=${REPO_DIR}
EnvironmentFile=-/home/${RUN_USER}/.config/steamreviews.env
ExecStart=${REPO_DIR}/.venv/bin/python -m pipeline.cli \\
  --base-path ${STEAM_BASE} \\
  --workspace remote \\
  --hf-repo ${HF_DATASET_REPO} \\
  --min-priority ${MIN_PRIORITY} \\
  --continue-from-checkpoint
Nice=10
TimeoutStopSec=1800

[Install]
WantedBy=multi-user.target
EOF
  cat >"$REPO_DIR/deploy/systemd/steamreviews.timer" <<EOF
[Unit]
Description=Run SteamReviewsLive daily

[Timer]
OnCalendar=*-*-* 03:00:00
Persistent=true

[Install]
WantedBy=timers.target
EOF
  info "to enable: sudo cp $REPO_DIR/deploy/systemd/* /etc/systemd/system/ && sudo systemctl daemon-reload && sudo systemctl enable --now steamreviews.timer"
}

# -----------------------------------------------------------------------------
# main
# -----------------------------------------------------------------------------

MODE="${1:-all}"

case "$MODE" in
  --check|check)
    validate_config
    info "config OK"
    bash -n "$0"
    info "script syntax OK"
    ;;
  --smoke|smoke)
    validate_config
    setup_workspace
    write_env_file
    run_smoke
    ;;
  --crawl|crawl)
    validate_config
    run_crawl
    ;;
  --verify-local|verify-local)
    # no HF token required: local workspace smoke using REPO_DIR only
    need_fill REPO_DIR "$REPO_DIR"
    if [[ "$STEAM_BASE" == *">>>"* ]]; then
      STEAM_BASE="$(mktemp -d /tmp/steamreviews_verify.XXXXXX)"
      info "using temp STEAM_BASE=$STEAM_BASE"
    fi
    need_fill STEAM_BASE "$STEAM_BASE"
    setup_workspace
    activate_venv 2>/dev/null || setup_python
    activate_venv
    until=$(( $(date +%s) - SMOKE_UNTIL_DAYS * 86400 ))
    info "local verify crawl appids=$SMOKE_APPIDS"
    cd "$REPO_DIR"
    python -m pipeline.cli \
      --base-path "$STEAM_BASE" \
      --workspace local \
      --appids "$SMOKE_APPIDS" \
      --until-timestamp "$until" \
      --clear-run
    info "local verify finished under $STEAM_BASE"
    ;;
  --systemd|systemd)
    validate_config
    install_systemd_unit
    ;;
  all|"")
    validate_config
    install_system_packages
    ensure_repo
    setup_python
    setup_workspace
    write_env_file
    create_hf_dataset
    install_systemd_unit
    info "deploy complete. Next: run smoke with: $0 --smoke"
    info "Then production: $0 --crawl  (or enable systemd timer)"
    ;;
  -h|--help|help)
    sed -n '2,15p' "$0"
    ;;
  *)
    die "unknown mode: $MODE (use all|check|smoke|crawl|verify-local|systemd|help)"
    ;;
esac
