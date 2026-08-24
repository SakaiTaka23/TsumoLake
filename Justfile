# TsumoLake タスクランナー
# 使い方: just <recipe>

# デフォルト: レシピ一覧を表示
default:
    @just --list

# ── Dagster ────────────────────────────────────────────────

# Dagster Web UI を起動（Ctrl-C で停止）
# DAGSTER_HOME 未設定の場合は .dagster/ を使う
dev:
    #!/usr/bin/env bash
    export DAGSTER_HOME="${DAGSTER_HOME:-$(pwd)/.dagster}"
    mkdir -p "$DAGSTER_HOME"
    cd pipeline
    uv run --package pipeline dagster dev -m dagster_pipeline

# ── コード品質 ──────────────────────────────────────────────

# ruff lint（pipeline/ のみ）
lint:
    uv run ruff check pipeline/

# ruff lint + 自動修正（pipeline/ のみ）
lint-fix:
    uv run ruff check pipeline/ --fix

# ruff フォーマット確認（差分のみ表示）
fmt-check:
    uv run ruff format pipeline/ --check

# ruff フォーマット適用
fmt:
    uv run ruff format pipeline/

# lint + format を一括実行（CI 相当）
check: lint fmt-check

# lint-fix + fmt を一括実行
fix: lint-fix fmt

# ── テスト ──────────────────────────────────────────────────

# pipeline テスト
test:
    cd pipeline && uv run pytest tests/ -q

# pipeline テスト（詳細出力）
test-v:
    cd pipeline && uv run pytest tests/ -v

# mjai-py テスト
test-mjai:
    cd mjai-py && uv run pytest tests/ -q
