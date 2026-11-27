# 運用マニュアル

久しぶりにこのリポジトリを触るときに、**コマンドをコピペするだけで**データ取り込みから分析開始までたどり着くための手順書。

設計の背景・理由はここには書かない。以下を参照。

| 知りたいこと                                         | 参照先                                     |
| ---------------------------------------------------- | ------------------------------------------ |
| レイヤー設計・Silver スキーマ・Parquet書き込みの制約 | [`data-lake.md`](./data-lake.md)           |
| パイプライン全体構造・実装状況・ロードマップ         | [`pipeline.md`](./pipeline.md)             |
| Polars / DuckDB のクエリ例・分析上の注意点           | [`analysis-guide.md`](./analysis-guide.md) |
| 次にやる作業                                         | [`TODO.md`](./TODO.md)                     |

以下、リポジトリルートは `/Users/fumi/Downloads/TsumoLakeProject/TsumoLake` とする。

---

## 1. ディレクトリ配置の方針

| ディレクトリ   | 置くもの                                                 | 備考                                                                 |
| -------------- | --------------------------------------------------------- | --------------------------------------------------------------------- |
| `pipeline/`    | Dagster パイプライン（`pipeline/dagster_pipeline/`）      | uv workspace のメンバー。ライブラリ（`mjai-py`）には入れない          |
| `analysis/`    | Jupyter notebook（`.ipynb`）・分析用アドホックスクリプト | uv workspace のメンバー。**notebook はここに置く。`pipeline/` に置かない** |
| `lake/`        | Bronze / Silver / quarantine / meta のデータ               | git管理しない（`.gitignore` 済み・サイズ大）。再生成可能             |
| `doc/`         | 設計・運用ドキュメント                                   |                                                                       |
| `mjai-py/`     | パース・変換ライブラリ                                     | uv workspace のメンバー                                               |

**notebook を `pipeline/` と分ける理由**: notebook は実行順序に依存し差分も読みにくい「探索の成果物」であり、`pipeline/` は再現性が要求される「バージョン管理すべきコード」。同じ場所に置くと、パイプラインの改修時にどちらが正なのか分からなくなる。notebook で書いた処理を継続的に使いたくなったら `pipeline/` に昇格させる。

**リポジトリ構造**: TsumoLake のリポジトリルート自体が単一の git リポジトリ（`main` ブランチ）。`mjai-py` / `pipeline` / `analysis` はそれぞれ独立した git リポジトリではなく、**ルートの `pyproject.toml` が定義する uv workspace のメンバー**（`[tool.uv.workspace] members = ["mjai-py", "pipeline", "analysis"]`）。`pipeline/` `doc/` `analysis/` `mjai-py/` はすべてこの1つのリポジトリでバージョン管理されている。

---

## 2. 環境セットアップ

Python 依存はルートの `pyproject.toml` が uv workspace として束ねている。`mjai-py` / `pipeline` / `analysis` 各ディレクトリにも `pyproject.toml` があり、それぞれ workspace メンバーとして依存を持つ。

### 初回セットアップ

```bash
cd /Users/fumi/Downloads/TsumoLakeProject/TsumoLake
uv sync                    # workspace全体の依存をインストール
uv run pytest              # 動作確認（mjai-py のテスト）
```

### 分析用の依存を追加

`jupyterlab` / `matplotlib` はルートの `pyproject.toml` の `[dependency-groups] analysis` に定義されている。**`duckdb` / `altair` はこの workspace のどこにも依存として存在しない**（分析コード例で使う場合は別途 `uv add --group analysis duckdb altair` などで追加すること）。

```bash
cd /Users/fumi/Downloads/TsumoLakeProject/TsumoLake
uv sync --group analysis
```

### 動作確認

```bash
cd /Users/fumi/Downloads/TsumoLakeProject/TsumoLake
uv run python -c "import polars, pandera, pyarrow, tqdm; print('pipeline OK')"
uv run --group analysis python -c "import jupyterlab, matplotlib; print('analysis OK')"
```

---

## 3. パイプライン実行手順

パイプラインは Dagster ベース（`pipeline/dagster_pipeline/`）。旧 `pipeline/bronze_to_silver.py`（単発CLIスクリプト）は廃止されている。

### 起動（ローカル開発UI）

Dagster の定義は `pipeline/dagster_pipeline/__init__.py` の `defs` が export している。`pipeline/` ディレクトリから、モジュール名 `dagster_pipeline` を指定して起動する。

```bash
cd /Users/fumi/Downloads/TsumoLakeProject/TsumoLake/pipeline
uv run dagster dev -m dagster_pipeline
```

ブラウザで Dagster UI（webserver + daemon）が立ち上がる。アセット（`games` / `kyoku` / `hora` / `actions`）をパーティション単位でマテリアライズできる。

### アセットとパーティション

| アセット  | パーティション粒度 | パーティションキー形式 |
| --------- | ------------------- | ------------------------ |
| `actions` | daily                | `YYYY-MM-DD`              |
| `games`   | monthly              | `YYYY-MM`                 |
| `kyoku`   | monthly              | `YYYY-MM`                 |
| `hora`    | monthly              | `YYYY-MM`                 |

パーティションの開始日は2026-01-01（`pipeline/dagster_pipeline/partitions.py`）。

CLIからマテリアライズする場合:

```bash
cd /Users/fumi/Downloads/TsumoLakeProject/TsumoLake/pipeline
uv run dagster asset materialize -m dagster_pipeline --select games --partition 2026-01
```

### パスの設定（環境変数）

デフォルトはすべてリポジトリルートの `lake/` 配下。変える場合は環境変数で上書きする。

| 環境変数                   | デフォルト                                   | 用途                        |
| --------------------------- | --------------------------------------------- | --------------------------- |
| `TSUMOLAKE_BRONZE_ROOT`     | `lake/bronze/landing/tenhou/{year}/`           | Bronze MJSON の読み込み元   |
| `TSUMOLAKE_QUARANTINE_ROOT` | `lake/quarantine/`                             | バリデーション失敗行の退避先 |
| `TSUMOLAKE_LAKE_ROOT`       | `lake/`                                        | Silver Parquet の書き出し先 |

### 対象データソースは天鳳のみ

雀魂（Mahjong Soul）はログ取得の目処が立っていないため対応していない（理由は [`data-lake.md`](./data-lake.md) の「雀魂（Mahjong Soul）に対応しない理由」を参照）。

### 並行実行・再実行について

新しい `ParquetIOManager`（`pipeline/dagster_pipeline/io_managers.py`）は**パーティションごとに1ファイル**を書き出し、そのファイルを単純に上書きする設計。旧 `bronze_to_silver.py` の read-concat-write 方式（全体を読み直して書き直す）ではないため、以前発生した「130件消失」のような lost update はこのアーキテクチャでは構造的に起きない。同一パーティションへの同時実行は Dagster 側の run concurrency 設定で制御する想定だが、具体的な設定手順は未整備（要確認）。`processed_ids.txt` のような独自の処理済み管理ファイルはなく、どのパーティションが materialize 済みかは Dagster 自身が追跡する。

### 実行後の確認

変換後は Parquet の行数などを確認したいところだが、具体的なワンライナーは新アーキテクチャ（パーティションごとの月次/日次ファイル）に合わせて未整備（要確認）。確認する際は `pl.scan_parquet("lake/silver/<table>/**/*.parquet", hive_partitioning=True)` で対象パーティションを読み、件数を見るのが基本になる。

---

## 4. JupyterLab の起動と作業手順

### 起動

**リポジトリルートから起動する。**

```bash
cd /Users/fumi/Downloads/TsumoLakeProject/TsumoLake
uv run --group analysis jupyter lab
```

`--group analysis` は workspace のルートから `analysis` dependency-group（`jupyterlab` / `matplotlib`）込みで実行する指定。カレントディレクトリはルートのままなので、JupyterLab のファイルブラウザのルートがリポジトリルートになり、`lake/` と `analysis/` の両方が見える。

### notebook 冒頭のボイラープレート

**notebook のカレントディレクトリは notebook ファイルが置かれた場所**（＝`analysis/`）であり、JupyterLab を起動したディレクトリではない。そのため `lake/...` という相対パスは `analysis/` から見て解決されて失敗する。

`../lake/...` とハードコードしてもよいが、notebook をサブディレクトリに移動した瞬間に壊れる。**ルートを探索して絶対パスに解決する**以下を各 notebook の先頭セルに貼る。

```python
from pathlib import Path
import polars as pl


def find_repo_root(marker: str = "lake") -> Path:
    """cwd から上に遡って marker ディレクトリを持つ階層を探す。"""
    for d in [Path.cwd(), *Path.cwd().parents]:
        if (d / marker).is_dir():
            return d
    raise FileNotFoundError(f"{marker}/ が見つかりません。cwd={Path.cwd()}")


REPO = find_repo_root()
SILVER = REPO / "lake" / "silver"

# 全パーティションまとめて（source / year / month カラムが自動で付く）
kyoku_all = pl.scan_parquet(
    SILVER / "kyoku" / "**" / "*.parquet", hive_partitioning=True
).collect()

print(f"kyoku {kyoku_all.height:,} 行")
```

### スキーマは必ず実物で確認する

スキーマ表は [`data-lake.md`](./data-lake.md)（実測ベース）と [`analysis-guide.md`](./analysis-guide.md) にある。設計段階で想定されていた **`result_type` / `winner` / `loser` は存在しない。** 和了判定は `is_hora`、和了者は `hora_winners`（`List[Int64]`）を使う。

`han` / `fu` / `yaku` はイベント列から再計算されて `hora` テーブルの `outcome_hora_han` / `outcome_hora_fu` / `outcome_hora_yaku` として実装済み（[`yaku-recalculation.md`](./yaku-recalculation.md)）。`kyoku` テーブル自体には含まれない。

```python
print(kyoku_all.schema)   # 実際のカラムを確認するのが最も確実
```

より詳しいクエリ例は [`analysis-guide.md`](./analysis-guide.md) の「典型的な分析パターン」を参照。

### notebook の命名規則

`analysis/` 直下に連番プレフィックス付きで置く。実行順序と探索の流れが一目で分かるようにする。

```
analysis/
├── 01_explore_kyoku.ipynb      # まず眺める（スキーマ確認・件数把握）
├── 02_riichi_winrate.ipynb     # リーチ率と和了率
├── 03_rank_distribution.ipynb  # 順位分布
└── scratch_yyyymmdd.ipynb      # 使い捨て（連番を消費させない）
```

- 連番は「作った順」でよく、厳密な依存関係を表すものではない
- 使い捨ての試行は `scratch_` プレフィックスにして、後で消す前提にする
- 1つの notebook が長くなったら分割する。notebook 間でデータを渡したくなったら `pipeline/` のアセットか `lake/cache/` に切り出すサイン

### notebook の扱い

`analysis/` の `.ipynb` はリポジトリに含めてよいが、出力をクリアしてからコミットする（出力セルには数万行のデータが埋め込まれて差分が読めなくなる）。`scratch_*.ipynb` は `.gitignore` に加えてもよい。

出力クリアは以下で一括実行できる（`nbstripout` 導入前の簡易手段）。

```bash
cd /Users/fumi/Downloads/TsumoLakeProject/TsumoLake
uv run --group analysis jupyter nbconvert --clear-output --inplace analysis/*.ipynb
```

---

## 5. トラブルシューティング

| 症状                                                         | 原因                                                                                                 | 対処                                                                                                                             |
| ------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------- |
| `ModuleNotFoundError: No module named 'polars'`              | システムの python で実行している。`uv run` を通していない                                              | リポジトリルートで `uv run python ...` にする。notebook なら `uv run --group analysis jupyter lab` で起動したカーネルか確認       |
| `FileNotFoundError` で Parquet が見つからない                | カレントディレクトリが想定と違う                                                                       | リポジトリルートから `uv run --group analysis jupyter lab` を使う。notebook では [ボイラープレート](#notebook-冒頭のボイラープレート)で絶対パスに解決する |
| `KeyError: 'result_type'` / `ColumnNotFoundError: han` など  | 古い設計案のカラム名を使っている。`kyoku` テーブルには存在しない                                       | `print(df.schema)` で実カラムを確認。代替は [`data-lake.md`](./data-lake.md) の「欲しい情報 / 代わりに使うもの」表                 |
| `警告: KyokuSchema スキーマ検証失敗:` が出るが処理は続行する | Pandera の検証失敗。警告のみで書き出しは行われる                                                       | メッセージの列名・値域を確認し、`pipeline/dagster_pipeline/silver_schema.py` の定義かデータ側のどちらが誤りかを判断する            |
| `lake/quarantine/` にファイルが増えている                    | MJSON のパース失敗・不正行                                                                             | 中身を見て原因を確認                                                                                                              |
| notebook のカーネルに polars / matplotlib がない             | JupyterLab を `uv run --group analysis` 経由で起動していない                                           | 起動し直す。既存カーネルの選択も確認                                                                                              |

Dagster パイプライン実行時のエラー対処（マテリアライズ失敗時の調査方法など）は未整備（要確認）。Dagster UI の run ログを確認するのが基本になる。

---

## 6. 日常運用のチェックリスト

### 新しいデータを取り込むたび

- [ ] Bronze の MJSON を用意する（`tenhou-scraper` の手順は [`pipeline.md`](./pipeline.md)）
- [ ] Dagster UI または CLI で対象パーティションをマテリアライズする
- [ ] `lake/quarantine/` にファイルが増えていないか確認

具体的な試運転・全件実行・整合性確認の手順は新アーキテクチャに合わせて未整備（要確認）。

### 月次

- [ ] `lake/silver/` のファイルサイズを確認
- [ ] `analysis/` の `scratch_*.ipynb` を整理・削除
- [ ] 未コミットの変更を確認（`git status`、リポジトリルートで1回でよい）

### 年次 / 新しい年のデータを追加するとき

- [ ] 新しい年の Bronze を取得し、該当パーティションをマテリアライズする
- [ ] 新しいパーティションが `lake/silver/*/source=tenhou/year=YYYY/` にできたことを確認
- [ ] 複数年をまとめて読む notebook が `hive_partitioning=True` で新年度を拾えているか確認
- [ ] `mjai-py` のテストを実行（`uv run pytest`）。新年度データで未知のイベント列が出ていないか確認
- [ ] `lake/` のバックアップを取る（git 管理外のため）
