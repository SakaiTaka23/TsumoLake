# 運用マニュアル

久しぶりにこのリポジトリを触るときに、**コマンドをコピペするだけで**データ取り込みから分析開始までたどり着くための手順書。

設計の背景・理由はここには書かない。以下を参照。

| 知りたいこと                                         | 参照先                                     |
| ---------------------------------------------------- | ------------------------------------------ |
| レイヤー設計・Silver スキーマ・Parquet書き込みの制約 | [`data-lake.md`](./data-lake.md)           |
| パイプライン全体構造・実装状況・ロードマップ         | [`pipeline.md`](./pipeline.md)             |
| Polars / DuckDB のクエリ例・分析上の注意点           | [`analysis-guide.md`](./analysis-guide.md) |
| 次にやる作業                                         | [`TODO.md`](./TODO.md)                     |

以下、リポジトリルートは `/Users/fumi/Downloads/TsumoLake` とする。

---

## 1. ディレクトリ配置の方針

| ディレクトリ                   | 置くもの                                                 | git 管理                        | 備考                                                 |
| ------------------------------ | -------------------------------------------------------- | ------------------------------- | ---------------------------------------------------- |
| `pipeline/`                    | 変換スクリプト（`.py`）                                  | すべき                          | `mjai-py` の venv で実行する。ライブラリには入れない |
| `analysis/`                    | Jupyter notebook（`.ipynb`）・分析用アドホックスクリプト | 出力クリア後に入れる            | **notebook はここに置く。`pipeline/` に置かない**    |
| `lake/`                        | Bronze / Silver / quarantine / meta のデータ             | **しない**（サイズ大）          | 再生成可能。バックアップは別手段で                   |
| `doc/`                         | 設計・運用ドキュメント                                   | すべき                          |                                                      |
| `mjai-py/`                     | パース・変換ライブラリ + Python依存の定義                | 独立した git リポジトリ         | `pyproject.toml` はここだけ                          |
| `mjai-ts/` / `tenhou-to-mjai/` | TypeScript / Rust のサブリポジトリ                       | それぞれ独立した git リポジトリ |                                                      |

**notebook を `pipeline/` と分ける理由**: notebook は実行順序に依存し差分も読みにくい「探索の成果物」であり、`pipeline/` は再現性が要求される「バージョン管理すべきコード」。同じ場所に置くと、パイプラインの改修時にどちらが正なのか分からなくなる。notebook で書いた処理を継続的に使いたくなったら `pipeline/` のスクリプトに昇格させる。

**注意**: リポジトリルートは git リポジトリではない。`mjai-py/` `mjai-ts/` `tenhou-to-mjai/` がそれぞれ独立した git リポジトリになっている。したがって現状 `pipeline/` `doc/` `analysis/` はバージョン管理されていない（→ [notebook を git に入れるか](#notebook-を-git-に入れるか) 参照）。

---

## 2. 環境セットアップ

Python 依存は `mjai-py/pyproject.toml` に集約されている（uv 管理）。**`pipeline/` 用の別 venv は作らない。**

### 初回セットアップ

```bash
cd /Users/fumi/Downloads/TsumoLake/mjai-py
uv sync                    # dependencies + dev group をインストール
uv run pytest              # 動作確認
```

これで `pandera` / `polars` / `pyarrow` / `pydantic` / `tqdm`（＋dev: `pytest` / `pytest-cov` / `ruff`）が入る。

### 分析用の依存を追加（初回のみ・未実行）

`jupyterlab` / `duckdb` / `altair` は**まだインストールされていない**。分析を始めるときに追加する。

```bash
cd /Users/fumi/Downloads/TsumoLake/mjai-py
uv add --group analysis jupyterlab duckdb altair
```

**通常の dependency ではなく dependency-group にする理由**: `mjai-py` はパース・変換ライブラリであり、それを import する側に JupyterLab を持ち込みたくない。パイプライン実行だけの環境（CI や別マシン）では `uv sync --no-group analysis` で軽量に済ませられる。

追加後は以下で入る。

```bash
uv sync --group analysis
```

### 動作確認

```bash
cd /Users/fumi/Downloads/TsumoLake/mjai-py
uv run python -c "import polars, pandera, pydantic, tqdm; print('pipeline OK')"
uv run python -c "import jupyterlab, duckdb, altair; print('analysis OK')"
```

---

## 3. パイプライン実行手順

`pipeline/bronze_to_silver.py` はリポジトリルートの `pipeline/` にあるが、実行は `mjai-py` の venv で行う。

### CLI フラグ

| フラグ     | 説明                                                                    |
| ---------- | ----------------------------------------------------------------------- |
| `--input`  | Bronze ディレクトリ（`--repair` 時は不要）                              |
| `--output` | lake ルートディレクトリ（**必須**）                                     |
| `--source` | `tenhou` のみ（デフォルト `tenhou`）。Hive パーティションのパス構成要素 |
| `--year`   | 処理年。省略時は全年                                                    |
| `--limit`  | 処理ファイル数の上限（試運転用）                                        |
| `--repair` | Silver に存在しない game_id を `processed_ids.txt` から除去             |

### 試運転（まず少数で確認）

新しいデータや新しいソースを流す前に、必ず数件で試す。

```bash
cd /Users/fumi/Downloads/TsumoLake/mjai-py
uv run python ../pipeline/bronze_to_silver.py \
    --input ../2026-tenho-logs --output ../lake \
    --source tenhou --year 2026 --limit 5
```

`--limit` は「未処理ファイルの先頭N件」を処理する。処理済みIDは `lake/meta/processed_ids.txt` に記録されるので、同じコマンドを繰り返すと次のN件に進む。

### 通常の全件変換

```bash
cd /Users/fumi/Downloads/TsumoLake/mjai-py
uv run python ../pipeline/bronze_to_silver.py \
    --input ../2026-tenho-logs --output ../lake \
    --source tenhou --year 2026
```

すでに全件処理済みなら `処理するファイルがありません。` と出て何もしない（冪等）。

出力は `lake/silver/{games,kyoku,hora}/source=tenhou/year=2026/data.parquet` の3テーブル。

### hora テーブルを既処理ファイルから再生成したいとき

`bronze_to_silver.py` は `processed_ids.txt` に記録済みのファイルをスキップするため、hora テーブルが追加された後に全ファイルを再処理したい場合は processed_ids を一時クリアする。

```bash
cd /Users/fumi/Downloads/TsumoLake/mjai-py

# processed_ids を退避
cp ../lake/meta/processed_ids.txt ../lake/meta/processed_ids.txt.bak

# 空にして再実行（全件を再処理する）
> ../lake/meta/processed_ids.txt
uv run python ../pipeline/bronze_to_silver.py \
    --input ../2026-tenho-logs --output ../lake \
    --source tenhou --year 2026

# 完了後、バックアップは削除してよい
rm ../lake/meta/processed_ids.txt.bak
```

なお hora Parquet はゲームを重複処理しても `HORA_KEY = (game_id, bakaze, kyoku, honba, actor)` でユニーク制約がかかるので、既存データに重複行が混入しない。

### 新しい年を追加するとき

Bronze のディレクトリを指定し、`--year` を変える。`--year` を省略すると入力ディレクトリ内の全年を処理する。

```bash
# 2027年分の Bronze が ../2027-tenho-logs/ にある場合
uv run python ../pipeline/bronze_to_silver.py \
    --input ../2027-tenho-logs --output ../lake \
    --source tenhou --year 2027
```

出力は `lake/silver/{games,kyoku}/source=tenhou/year=2027/data.parquet` に自動で分かれる（年は `game_id` の先頭4桁から判定）。

### 対象データソースは天鳳のみ

`--source` は `tenhou` のみを受け付ける。雀魂（Mahjong Soul）はログ取得の目処が立っていないため対応していない（理由は [`data-lake.md`](./data-lake.md) の「雀魂（Mahjong Soul）に対応しない理由」を参照）。

`--source` フラグ自体は Hive パーティション（`source=tenhou/year=YYYY/`）のパス構成要素として残している。

### ファイル名が天鳳形式でない場合

日付・年は `game_id`（＝ファイル名）の先頭8桁を `YYYYMMDD` として取り出す。先頭8桁が数字でないファイルは**そのファイルだけスキップして処理を続行**し、末尾に一覧が表示される。

```
成功: 1 ゲーム, quarantine 行数: 0
スキップ: 1 ファイル（game_id が不正）
  a7d2bfbf-dac8-45b9-a667-861f82589725.mjson: 天鳳形式の game_id ではありません（先頭8桁が YYYYMMDD でない）: a7d2bfbf-...
```

スキップされたファイルは `processed_ids.txt` に記録されないので、原因を直して再実行すれば処理される。**スキップが出たら必ず内容を確認すること** — 意図せず別ソースのファイルが混入している可能性がある。

### ⚠️ 並行実行するな

同じパーティション（`source=*/year=*/data.parquet`）に対して**2つ以上のプロセスを同時に実行しないこと**。追記が read-concat-write 方式のため、後から書いたプロセスが前のプロセスの成果を消し、しかも消えたデータは「処理済み」扱いになって再処理されない。

過去に実際に130件のデータが消失している。詳細は [`data-lake.md`](./data-lake.md) の「Silver Parquet 書き込みの制約と注意点」を参照。

### 実行後の整合性確認

変換のあとは必ず行数を確認する。Bronze のファイル数と `games` の行数、`games.num_kyoku` の合計と `kyoku` の行数が一致していれば正常。

```bash
cd /Users/fumi/Downloads/TsumoLake/mjai-py
uv run python -c "
import polars as pl; from pathlib import Path
g = pl.read_parquet('../lake/silver/games/source=tenhou/year=2026/data.parquet')
k = pl.read_parquet('../lake/silver/kyoku/source=tenhou/year=2026/data.parquet')
n = len(list(Path('../2026-tenho-logs').glob('*.mjson')))
print(f'Bronze {n} / games {g.height} / kyoku {k.height}')
print('OK' if g.height == n and g['num_kyoku'].sum() == k.height else 'NG: 欠損あり → --repair')
"
```

2026年時点の正常値:

```
Bronze 12188 / games 12188 / kyoku 129179
OK
```

`NG` が出たら [トラブルシューティング](#5-トラブルシューティング) の「行数が少ない」を参照。

---

## 4. JupyterLab の起動と作業手順

### 起動

**リポジトリルートから起動する。**

```bash
cd /Users/fumi/Downloads/TsumoLake
uv run --project mjai-py jupyter lab
```

`--project mjai-py` は「依存は `mjai-py` の venv を使うが、カレントディレクトリはルートのまま」という意味。これにより JupyterLab のファイルブラウザのルートがリポジトリルートになり、`lake/` と `analysis/` の両方が見える。

**`uv --directory mjai-py run` は使わないこと。** `--directory` はカレントディレクトリを `mjai-py/` に移動してしまうため、`lake/` への相対パスが壊れる。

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

# 単一パーティション
games = pl.read_parquet(SILVER / "games" / "source=tenhou" / "year=2026" / "data.parquet")
kyoku = pl.read_parquet(SILVER / "kyoku" / "source=tenhou" / "year=2026" / "data.parquet")

# 全パーティションまとめて（source / year カラムが自動で付く）
kyoku_all = pl.scan_parquet(
    SILVER / "kyoku" / "**" / "*.parquet", hive_partitioning=True
).collect()

print(f"games {games.height:,} 行 / kyoku {kyoku.height:,} 行")
```

出力（2026年時点）:

```
games 12,188 行 / kyoku 129,179 行
```

### スキーマは必ず実物で確認する

スキーマ表は [`data-lake.md`](./data-lake.md)（実測ベース）と [`analysis-guide.md`](./analysis-guide.md) にある。設計段階で想定されていた **`result_type` / `han` / `fu` / `yaku` / `winner` / `loser` は存在しない。** 和了判定は `is_hora`、和了者は `hora_winners`（`List[Int64]`）を使う。

`han` / `fu` / `yaku` はイベント列から再計算して追加できる（[`yaku-recalculation.md`](./yaku-recalculation.md)）。現時点では未実装。

```python
print(kyoku.schema)   # 実際のカラムを確認するのが最も確実
```

実データで動く集計例:

```python
# 和了 / 流局の件数
kyoku.select(
    pl.col("is_hora").sum().alias("hora"),
    pl.col("is_ryukyoku").sum().alias("ryukyoku"),
)  # → hora 108866 / ryukyoku 20313

# 座席別の和了回数（hora_winners は List なので explode）
kyoku.filter("is_hora").explode("hora_winners").group_by("hora_winners").agg(
    pl.len().alias("n")
).sort("hora_winners")

# 局内リーチ人数の分布
kyoku.group_by("num_riichi_players").agg(pl.len().alias("n")).sort("num_riichi_players")

# 順位別の平均最終点数（games の List カラムを展開）
games.explode(["final_scores", "final_ranks"]).group_by("final_ranks").agg(
    pl.col("final_scores").mean().round(0)
).sort("final_ranks")
```

より詳しいクエリ例は [`analysis-guide.md`](./analysis-guide.md) の「典型的な分析パターン」にある（全て実データで動作確認済み）。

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
- 1つの notebook が長くなったら分割する。notebook 間でデータを渡したくなったら `pipeline/` のスクリプトか `lake/cache/` に切り出すサイン

### notebook を git に入れるか

現状ルートは git 管理外なので、`analysis/` も `pipeline/` も**バージョン管理されていない**。パイプラインのコードが失われるリスクがあるため、ルートで git を始めるのを推奨する（未実行・要判断）。

```bash
cd /Users/fumi/Downloads/TsumoLake
git init
cat > .gitignore <<'EOF'
# データ（再生成可能・サイズ大）
lake/
*-tenho-logs/

# サブリポジトリ（それぞれ独立した git リポジトリ）
mjai-py/
mjai-ts/
tenhou-to-mjai/

# Python
__pycache__/
.mypy_cache/
.venv/

# notebook の実行結果
.ipynb_checkpoints/
EOF
git add .gitignore pipeline doc analysis
```

方針:

- **`pipeline/` と `doc/` は必ず入れる** — 手で書いたコードとドキュメントであり、失うと痛い
- **`analysis/` の `.ipynb` は入れてよいが、出力をクリアしてから** — 出力セルには数万行のデータが埋め込まれて差分が読めなくなる。`scratch_*.ipynb` は `.gitignore` に加えてもよい
- **`lake/` は入れない** — Bronze から再生成できる。バックアップが必要なら別途コピーする
- サブリポジトリ3つは `.gitignore` に入れる。ルートから `git add` するとネストした git リポジトリとして扱われて扱いが煩雑になるため、それぞれのリポジトリで個別にコミットする

出力クリアは以下で一括実行できる（`nbstripout` 導入前の簡易手段）。**未検証** — `nbconvert` は `jupyterlab` に同梱されるため、上記の `uv add --group analysis` を実行するまでは使えない。

```bash
cd /Users/fumi/Downloads/TsumoLake
uv run --project mjai-py jupyter nbconvert --clear-output --inplace analysis/*.ipynb
```

---

## 5. トラブルシューティング

| 症状                                                         | 原因                                                                                                              | 対処                                                                                                                                                                         |
| ------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ModuleNotFoundError: No module named 'polars'`              | システムの python で実行している。`uv run` を通していない                                                         | `cd mjai-py && uv run python ...` にする。notebook なら `uv run --project mjai-py jupyter lab` で起動したカーネルか確認                                                      |
| `FileNotFoundError` で Parquet が見つからない                | カレントディレクトリが想定と違う。`uv --directory mjai-py run` は cwd を `mjai-py/` に移すため `lake/` が見えない | `uv run --project mjai-py ...` を使う（cwd はルートのまま）。notebook では [ボイラープレート](#notebook-冒頭のボイラープレート)で絶対パスに解決する                          |
| Parquet の行数が Bronze のファイル数より少ない               | 上書き事故（read-concat-write の lost update）。消えたデータが `processed_ids.txt` に残りスキップされている       | `uv run python ../pipeline/bronze_to_silver.py --output ../lake --repair` の後に通常の変換を再実行。詳細は [`data-lake.md`](./data-lake.md) の「事故が起きた場合の復旧手順」 |
| `処理するファイルがありません。` と出て何も処理されない      | 対象が全部 `processed_ids.txt` に載っている（正常な冪等動作）                                                     | 意図通りなら問題なし。再処理したいなら `--repair` を実行するか、`lake/meta/processed_ids.txt` から該当IDを手で削除する                                                       |
| `KeyError: 'result_type'` / `ColumnNotFoundError: han` など  | 古い設計案のカラム名を使っている。これらは Silver に存在しない（`han` / `fu` / `yaku` は Bronze 自体に無い）      | `print(df.schema)` で実カラムを確認。代替は [`data-lake.md`](./data-lake.md) の「欲しい情報 / 代わりに使うもの」表                                                           |
| `警告: KyokuSchema スキーマ検証失敗:` が出るが処理は続行する | Pandera の検証失敗。警告のみで書き出しは行われる                                                                  | メッセージの列名・値域を確認し、`pipeline/silver_schema.py` の定義かデータ側のどちらが誤りかを判断する                                                                       |
| `lake/quarantine/` にファイルが増えている                    | MJSON のパース失敗・不正行                                                                                        | 中身を見て原因を確認。修正後 `--repair` で `processed_ids` から外して再処理できる                                                                                            |
| notebook のカーネルに polars がない                          | JupyterLab を `uv run --project mjai-py` 経由で起動していない                                                     | 起動し直す。既存カーネルの選択も確認                                                                                                                                         |

---

## 6. 日常運用のチェックリスト

### 新しいデータを取り込むたび

- [ ] Bronze の MJSON を用意する（`tenhou-scraper` の手順は [`pipeline.md`](./pipeline.md)）
- [ ] `--limit 5` で試運転し、エラーが出ないことを確認
- [ ] 全件変換を実行（**並行実行しない**）
- [ ] [整合性確認のワンライナー](#実行後の整合性確認)で行数一致を確認
- [ ] `lake/quarantine/` にファイルが増えていないか確認

### 月次

- [ ] `--repair` を実行して不整合が出ないか確認（出なければ「修復対象なし」と表示される。冪等なので安全）
- [ ] `lake/silver/` のファイルサイズを確認。`kyoku` が数百MBに近づいてきたら日付単位のParquet分割へ移行する（[`pipeline.md`](./pipeline.md) のロードマップ参照）
- [ ] `analysis/` の `scratch_*.ipynb` を整理・削除
- [ ] 各サブリポジトリ（`mjai-py` / `mjai-ts` / `tenhou-to-mjai`）の未コミット変更を確認

```bash
cd /Users/fumi/Downloads/TsumoLake
for d in mjai-py mjai-ts tenhou-to-mjai; do echo "--- $d ---"; git -C $d status --short; done
```

### 年次 / 新しい年のデータを追加するとき

- [ ] 新しい年の Bronze を取得し `--year YYYY` で変換
- [ ] 新しいパーティションが `lake/silver/*/source=*/year=YYYY/` にできたことを確認
- [ ] 複数年をまとめて読む notebook が `hive_partitioning=True` で新年度を拾えているか確認
- [ ] `mjai-py` のテストを実行（`uv run pytest`）。新年度データで未知のイベント列が出ていないか確認
- [ ] `lake/` のバックアップを取る（git 管理外のため）
