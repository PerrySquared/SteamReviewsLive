#!/usr/bin/env bash
# =============================================================================
# SteamReviewsLive - deployment (remote workspace)
# =============================================================================
# Config is collected interactively (or from env / existing env file).
#
#   chmod +x deploy/deploy.sh
#   ./deploy/deploy.sh              # interactive setup + full install
#   ./deploy/deploy.sh --check      # interactive (or env) + validate + bash -n
#   ./deploy/deploy.sh --smoke      # remote smoke crawl
#   ./deploy/deploy.sh --crawl      # production crawl once
#   ./deploy/deploy.sh --verify-local
#   ./deploy/deploy.sh --systemd
#
# Non-interactive (CI / automation): export vars then:
#   DEPLOY_NONINTERACTIVE=1 ./deploy/deploy.sh --check
# Required env: HF_TOKEN, HF_DATASET_REPO, STEAM_BASE, REPO_DIR
# Optional: GIT_URL, MIN_PRIORITY, MAX_PRIORITY, INCLUDE_UNPRIORITIZED,
#           MAX_MINUTES, AUTO_CONTINUE, STEAM_WEBAPI_KEY,
#           SMOKE_APPIDS, SMOKE_UNTIL_DAYS, RUN_USER
# =============================================================================
set -euo pipefail

# Defaults (empty = must come from env file, environment, or prompt)
HF_TOKEN="${HF_TOKEN:-${HUGGING_FACE_HUB_TOKEN:-}}"
HF_DATASET_REPO="${HF_DATASET_REPO:-}"
STEAM_BASE="${STEAM_BASE:-}"
REPO_DIR="${REPO_DIR:-}"
GIT_URL="${GIT_URL:-skip}"
RUN_USER="${RUN_USER:-${SUDO_USER:-${USER:-steamcrawl}}}"
SMOKE_APPIDS="${SMOKE_APPIDS:-40,60,100}"
SMOKE_UNTIL_DAYS="${SMOKE_UNTIL_DAYS:-30}"
MIN_PRIORITY="${MIN_PRIORITY:-0}"
MAX_PRIORITY="${MAX_PRIORITY:-}"
INCLUDE_UNPRIORITIZED="${INCLUDE_UNPRIORITIZED:-1}"
MAX_MINUTES="${MAX_MINUTES:-10080}"
AUTO_CONTINUE="${AUTO_CONTINUE:-1}"
STEAM_WEBAPI_KEY="${STEAM_WEBAPI_KEY:-}"

# Env file written by this script (chmod 600); also read on later runs
ENV_FILE="${STEAMREVIEWS_ENV_FILE:-$HOME/.config/steamreviews.env}"

die() { echo "ERROR: $*" >&2; exit 1; }
info() { echo "==> $*"; }

is_placeholder() {
  local val="${1:-}"
  [[ -z "$val" || "$val" == *">>>"* || "$val" == *"FILL"* ]]
}

# load prior deploy env if present (does not override already-exported vars)
load_env_file() {
  local f="${1:-$ENV_FILE}"
  if [[ -f "$f" ]]; then
    info "loading $f"
    set -a
    # shellcheck source=/dev/null
    source "$f"
    set +a
    HF_TOKEN="${HF_TOKEN:-${HUGGING_FACE_HUB_TOKEN:-}}"
    HF_DATASET_REPO="${HF_DATASET_REPO:-}"
    STEAM_BASE="${STEAM_BASE:-}"
    REPO_DIR="${REPO_DIR:-}"
    GIT_URL="${GIT_URL:-skip}"
    MIN_PRIORITY="${MIN_PRIORITY:-0}"
    MAX_PRIORITY="${MAX_PRIORITY:-}"
    INCLUDE_UNPRIORITIZED="${INCLUDE_UNPRIORITIZED:-1}"
    MAX_MINUTES="${MAX_MINUTES:-10080}"
    AUTO_CONTINUE="${AUTO_CONTINUE:-1}"
    STEAM_WEBAPI_KEY="${STEAM_WEBAPI_KEY:-}"
    SMOKE_APPIDS="${SMOKE_APPIDS:-40,60,100}"
    SMOKE_UNTIL_DAYS="${SMOKE_UNTIL_DAYS:-30}"
  fi
}

prompt_var() {
  # prompt_var NAME "Help text" [default] [--secret] [--optional]
  # --optional allows empty answer (MAX_PRIORITY, optional API key).
  local name="$1" help="$2" default="${3:-}"
  local secret=0 optional=0
  local a
  for a in "${@:4}"; do
    case "$a" in
      --secret) secret=1 ;;
      --optional) optional=1 ;;
    esac
  done

  local current="${!name:-}"
  if ! is_placeholder "$current"; then
    if [[ "$secret" -eq 1 ]]; then
      info "$name already set (hidden)"
    else
      info "$name=$current (from env/file; Enter keeps)"
    fi
    local reply
    if [[ "$secret" -eq 1 ]]; then
      read -r -s -p "  $name [Enter=keep existing]: " reply
      echo
    else
      read -r -p "  $name [$current]: " reply
    fi
    if [[ -n "$reply" ]]; then
      printf -v "$name" '%s' "$reply"
    fi
    return
  fi

  echo
  echo "  $help"
  local reply
  while true; do
    if [[ "$secret" -eq 1 ]]; then
      if [[ "$optional" -eq 1 ]]; then
        read -r -s -p "  $name [empty=skip]: " reply
      else
        read -r -s -p "  $name: " reply
      fi
      echo
    else
      if [[ -n "$default" ]]; then
        read -r -p "  $name [$default]: " reply
        reply="${reply:-$default}"
      elif [[ "$optional" -eq 1 ]]; then
        read -r -p "  $name [empty=ok]: " reply
      else
        read -r -p "  $name: " reply
      fi
    fi

    if [[ -n "$reply" ]]; then
      printf -v "$name" '%s' "$reply"
      break
    fi
    if [[ "$optional" -eq 1 ]]; then
      eval "${name}="
      break
    fi
    echo "  (required)"
  done
}


interactive_setup() {
  local need_hf="${1:-1}"  # 0 = skip HF token (local verify)

  if [[ "${DEPLOY_NONINTERACTIVE:-0}" == "1" ]]; then
    info "DEPLOY_NONINTERACTIVE=1 — skipping prompts"
    return
  fi

  if [[ ! -t 0 ]]; then
    info "stdin is not a TTY — using env / env file only"
    return
  fi

  echo
  echo "────────────────────────────────────────────────────────"
  echo " SteamReviewsLive deploy — interactive setup"
  echo " Secrets go to $ENV_FILE (chmod 600) when you save."
  echo "────────────────────────────────────────────────────────"

  local default_repo default_base
  default_repo="$(pwd)"
  if [[ -f "$default_repo/pyproject.toml" && -d "$default_repo/pipeline" ]]; then
    :
  else
    default_repo="${HOME}/apps/SteamReviewsLive"
  fi
  default_base="${default_repo}/data"

  prompt_var REPO_DIR \
    "Path to this repo (directory with pipeline/, db/, pyproject.toml)" \
    "$default_repo"

  prompt_var STEAM_BASE \
    "Data directory for db/, checkpoints/, runlog/" \
    "$default_base"

  prompt_var HF_DATASET_REPO \
    "Hugging Face dataset id (user/dataset-name)" \
    ""

  if [[ "$need_hf" == "1" ]]; then
    prompt_var HF_TOKEN \
      "Hugging Face write token (input hidden; fine-grained write on the dataset)" \
      "" \
      --secret
  fi

  prompt_var GIT_URL \
    "Git clone URL if REPO_DIR is missing, or 'skip' if code is already there" \
    "${GIT_URL:-skip}"

  prompt_var MIN_PRIORITY \
    "Production --min-priority (numeric; default 0 = all prioritized apps at/above 0)" \
    "${MIN_PRIORITY:-0}"

  prompt_var MAX_PRIORITY \
    "Optional --max-priority inclusive upper bound (empty = no upper bound / CLI default)" \
    "${MAX_PRIORITY:-}" \
    --optional

  prompt_var INCLUDE_UNPRIORITIZED \
    "Include unprioritized apps (priority IS NULL)? 1=yes 0=no" \
    "${INCLUDE_UNPRIORITIZED:-1}"

  prompt_var MAX_MINUTES \
    "Crawl wall-clock budget minutes (VPS long run default 10080)" \
    "${MAX_MINUTES:-10080}"

  prompt_var AUTO_CONTINUE \
    "Continue slices until queue drains? 1=yes 0=one shot" \
    "${AUTO_CONTINUE:-1}"

  prompt_var STEAM_WEBAPI_KEY \
    "Optional Steam WebAPI publisher key (empty = anonymous reviews API)" \
    "${STEAM_WEBAPI_KEY:-}" \
    --secret --optional

  prompt_var SMOKE_APPIDS \
    "Comma-separated appids for smoke test" \
    "${SMOKE_APPIDS:-40,60,100}"

  echo
  info "setup complete (token not echoed)"
}

need_fill() {
  local name="$1" val="$2"
  if is_placeholder "$val"; then
    die "config field $name is not set (export it, use env file, or run interactively on a TTY)"
  fi
}

validate_config() {
  local need_hf="${1:-1}"
  need_fill HF_DATASET_REPO "$HF_DATASET_REPO"
  need_fill STEAM_BASE "$STEAM_BASE"
  need_fill REPO_DIR "$REPO_DIR"
  if [[ "$need_hf" == "1" ]]; then
    need_fill HF_TOKEN "$HF_TOKEN"
    if [[ "$HF_TOKEN" != hf_* ]]; then
      echo "WARNING: HF_TOKEN does not start with hf_ — double-check the token" >&2
    fi
  fi
  if [[ "$HF_DATASET_REPO" != */* ]]; then
    die "HF_DATASET_REPO must look like user/dataset (got: $HF_DATASET_REPO)"
  fi
  if is_placeholder "$GIT_URL"; then
    GIT_URL="skip"
  fi
}

# Resolve config: env file -> interactive -> validate
resolve_config() {
  local need_hf="${1:-1}"
  load_env_file
  interactive_setup "$need_hf"
  # ENV_FILE path may depend on HOME only; STEAM_BASE is data root
  validate_config "$need_hf"
}

export_env() {
  export HF_TOKEN
  export HUGGING_FACE_HUB_TOKEN="$HF_TOKEN"
  export HF_DATASET_REPO
  export HF_REPO="${HF_REPO:-$HF_DATASET_REPO}"
  export STEAM_BASE
  export REPO_DIR
  export MIN_PRIORITY MAX_PRIORITY INCLUDE_UNPRIORITIZED MAX_MINUTES AUTO_CONTINUE
  export STEAM_WEBAPI_KEY
  export SMOKE_APPIDS SMOKE_UNTIL_DAYS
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
  if [[ "$GIT_URL" == "skip" ]] || is_placeholder "$GIT_URL"; then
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
      pip install -e . || pip install aiohttp aiosqlite "huggingface-hub" sqlalchemy python-dotenv tqdm "protobuf>=3.20,<4"
    else
      pip install aiohttp aiosqlite "huggingface-hub" sqlalchemy python-dotenv tqdm "protobuf>=3.20,<4"
    fi
  fi
}

setup_workspace() {
  info "workspace dirs under $STEAM_BASE"
  mkdir -p "$STEAM_BASE/db/info" "$STEAM_BASE/db/merged" "$STEAM_BASE/checkpoints"
  mkdir -p "$STEAM_BASE/runlog/logs" 2>/dev/null || true
}

write_env_file() {
  local dest="${ENV_FILE}"
  mkdir -p "$(dirname "$dest")"
  umask 077
  cat >"$dest" <<EOF
# generated by deploy/deploy.sh — do not commit
export HF_TOKEN=${HF_TOKEN}
export HUGGING_FACE_HUB_TOKEN=${HF_TOKEN}
export HF_DATASET_REPO=${HF_DATASET_REPO}
export HF_REPO=${HF_DATASET_REPO}
export STEAM_BASE=${STEAM_BASE}
export REPO_DIR=${REPO_DIR}
export MIN_PRIORITY=${MIN_PRIORITY}
export MAX_PRIORITY=${MAX_PRIORITY}
export INCLUDE_UNPRIORITIZED=${INCLUDE_UNPRIORITIZED}
export MAX_MINUTES=${MAX_MINUTES}
export AUTO_CONTINUE=${AUTO_CONTINUE}
export STEAM_WEBAPI_KEY=${STEAM_WEBAPI_KEY}
export SMOKE_APPIDS=${SMOKE_APPIDS}
export SMOKE_UNTIL_DAYS=${SMOKE_UNTIL_DAYS:-30}
EOF
  chmod 600 "$dest"
  info "wrote $dest (chmod 600)"
}

create_hf_dataset() {
  info "ensuring HF dataset exists: $HF_DATASET_REPO"
  activate_venv
  export_env
  python - <<'PY'
import os
from huggingface_hub import HfApi
repo = os.environ["HF_DATASET_REPO"]
api = HfApi(token=os.environ.get("HF_TOKEN"))
api.create_repo(repo_id=repo, repo_type="dataset", exist_ok=True, private=True)
print("ok", repo)
PY
}

run_smoke() {
  local until
  until=$(( $(date +%s) - SMOKE_UNTIL_DAYS * 86400 ))
  info "smoke crawl appids=$SMOKE_APPIDS until=$until"
  activate_venv
  export_env
  cd "$REPO_DIR"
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
  local cmd=(
    python -m pipeline.cli
    --base-path "$STEAM_BASE"
    --workspace remote
    --hf-repo "$HF_DATASET_REPO"
    --continue-from-checkpoint
  )
  if [[ -n "${MIN_PRIORITY}" ]]; then
    cmd+=(--min-priority "$MIN_PRIORITY")
  fi
  if [[ -n "${MAX_PRIORITY:-}" ]]; then
    cmd+=(--max-priority "$MAX_PRIORITY")
  fi
  if [[ "${INCLUDE_UNPRIORITIZED}" == "1" || "${INCLUDE_UNPRIORITIZED}" == "true" || "${INCLUDE_UNPRIORITIZED}" == "yes" ]]; then
    cmd+=(--include-unprioritized)
  fi
  if [[ -z "${MIN_PRIORITY}" && -z "${MAX_PRIORITY:-}" && "${INCLUDE_UNPRIORITIZED}" != "1" && "${INCLUDE_UNPRIORITIZED}" != "true" && "${INCLUDE_UNPRIORITIZED}" != "yes" ]]; then
    die "need MIN_PRIORITY and/or MAX_PRIORITY and/or INCLUDE_UNPRIORITIZED=1"
  fi
  if [[ -n "${MAX_MINUTES:-}" ]]; then
    cmd+=(--max-minutes "$MAX_MINUTES")
  fi
  if [[ "${AUTO_CONTINUE:-1}" == "1" || "${AUTO_CONTINUE}" == "true" || "${AUTO_CONTINUE}" == "yes" ]]; then
    cmd+=(--auto-continue)
  fi
  info "exec: ${cmd[*]}"
  info "STEAM_BASE=$STEAM_BASE HF_REPO=$HF_DATASET_REPO MIN_PRIORITY=$MIN_PRIORITY MAX_PRIORITY=${MAX_PRIORITY:-<none>} INCLUDE_UNPRIORITIZED=$INCLUDE_UNPRIORITIZED MAX_MINUTES=${MAX_MINUTES:-} AUTO_CONTINUE=${AUTO_CONTINUE:-} STEAM_WEBAPI_KEY=$([[ -n ${STEAM_WEBAPI_KEY:-} ]] && echo set || echo empty)"
  "${cmd[@]}"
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
EnvironmentFile=-${ENV_FILE}
ExecStart=${REPO_DIR}/.venv/bin/python -m pipeline.cli \\
  --base-path ${STEAM_BASE} \\
  --workspace remote \\
  --hf-repo ${HF_DATASET_REPO} \\
  --min-priority ${MIN_PRIORITY} \\
  --include-unprioritized \\
  --continue-from-checkpoint \\
  --max-minutes ${MAX_MINUTES}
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
    resolve_config 1
    info "config OK"
    bash -n "$0"
    info "script syntax OK"
    ;;
  --smoke|smoke)
    resolve_config 1
    setup_workspace
    write_env_file
    run_smoke
    ;;
  --crawl|crawl)
    resolve_config 1
    export_env
    run_crawl
    ;;
  --verify-local|verify-local)
    resolve_config 0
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
    resolve_config 1
    write_env_file
    install_systemd_unit
    ;;
  all|"")
    resolve_config 1
    install_system_packages
    ensure_repo
    setup_python
    setup_workspace
    write_env_file
    create_hf_dataset
    install_systemd_unit
    info "deploy complete. Next: $0 --smoke"
    info "Then production: $0 --crawl  (or enable systemd timer)"
    ;;
  -h|--help|help)
    sed -n '2,22p' "$0"
    ;;
  *)
    die "unknown mode: $MODE (use all|check|smoke|crawl|verify-local|systemd|help)"
    ;;
esac
