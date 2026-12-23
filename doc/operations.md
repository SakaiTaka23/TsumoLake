# 運用・分析マニュアル

久しぶりにこのリポジトリを触るときに、**コマンドをコピペするだけで**データ取り込みから分析開始までたどり着くための手順書。「何をするときにどうするか」という手順を中心に書く。設計の背景・理由はここには書かない。

| 知りたいこと                                         | 参照先                                     |
| ----------------------------------------------------- | ------------------------------------------- |
| レイヤー設計・Silver スキーマ・Parquet書き込みの制約 | [`data-lake.md`](./data-lake.md)           |
| パイプライン全体構造・実装状況・ロードマップ         | [`pipeline.md`](./pipeline.md)             |
| 役計算（翻数・符・役名）の実装詳細・実測精度         | [`yaku-recalculation.md`](./yaku-recalculation.md) |

以下、リポジトリルートは `/Users/fumi/Downloads/TsumoLakeProject/TsumoLake` とする。

---

## 1. ディレクトリ配置の方針

| ディレクトリ | 置くもの                                                  | 備考                                                                       |
| ------------ | ----------------------------------------------------------- | ---------------------------------------------------------------------------- |
| `pipeline/`  | Dagster パイプライン（`pipeline/dagster_pipeline/`）       | uv workspace のメンバー。ライブラリ（`mjai-py`）には入れない                |
| `analysis/`  | Jupyter notebook（`.ipynb`）・分析用アドホックスクリプト  | uv workspace のメンバー。**notebook はここに置く。`pipeline/` に置かない** |
| `lake/`      | Bronze / Silver / quarantine のデータ                        | git管理しない（`.gitignore` 済み・サイズ大）。再生成可能                   |
| `doc/`       | 設計・運用ドキュメント                                     |                                                                              |
| `mjai-py/`   | パース・状態管理・再生（`mjai.replay`）ライブラリ（`pydantic` のみに依存） | uv workspace のメンバー。役計算・シャンテン計算・`process_game` は `pipeline/dagster_pipeline/` にある |

**notebook を `pipeline/` と分ける理由**: notebook は実行順序に依存し差分も読みにくい「探索の成果物」であり、`pipeline/` は再現性が要求される「バージョン管理すべきコード」。notebook で書いた処理を継続的に使いたくなったら `pipeline/` に昇格させる。

**リポジトリ構造**: TsumoLake のリポジトリルート自体が単一の git リポジトリ（`main` ブランチ）。`mjai-py` / `pipeline` / `analysis` はそれぞれ独立した git リポジトリではなく、**ルートの `pyproject.toml` が定義する uv workspace のメンバー**（`[tool.uv.workspace] members = ["mjai-py", "pipeline", "analysis"]`）。

---

## 2. 環境セットアップ（最初の1回）

Python 依存はルートの `pyproject.toml` が uv workspace として束ねている。`mjai-py` / `pipeline` / `analysis` 各ディレクトリにも `pyproject.toml` があり、それぞれ workspace メンバーとして依存を持つ。

```bash
cd /Users/fumi/Downloads/TsumoLakeProject/TsumoLake
uv sync --all-packages     # workspace全体（mjai-py / pipeline / analysis）の依存をインストール
uv run pytest              # 動作確認（ルートから実行すると mjai-py と pipeline の両方のテストが走る）
# 個別に実行する場合: cd mjai-py && uv run pytest / cd pipeline && uv run pytest（上の sync 済みであること）
```

注意: `--all-packages` なしの `uv sync` はルートパッケージの依存（`mjai-py` / `polars` など）しか入れず、`pipeline` の依存（`dagster` / `riichienv`）が入らない。この状態の `uv run pytest` は pipeline のテスト収集時に `ModuleNotFoundError: dagster` で失敗する。また `pipeline` には dev グループがなく、`pytest` はルートの dev グループから入るため、クリーン環境で sync なしに `cd pipeline && uv run pytest` を打つと `pytest` が見つからず失敗する（その場合は `uv run --all-packages pytest`）。

分析用の依存（`jupyterlab` / `matplotlib`）はルートの `[dependency-groups] analysis` に定義されている。**`duckdb` / `altair` はこの workspace のどこにも依存として存在しない**（SQLで書きたい場合は別途 `uv add --group analysis duckdb` などで追加すること）。

```bash
uv sync --group analysis
```

動作確認:

```bash
uv run python -c "import polars, pandera, pyarrow, tqdm; print('pipeline OK')"
uv run --group analysis python -c "import jupyterlab, matplotlib; print('analysis OK')"
```

---

## 3. よくある作業

### 新しいBronzeデータを取り込むとき

1. `tenhou-scraper`（外部の`tenhou-to-mjai`リポジトリのCLI、本リポジトリには含まれない）で取得した `.mjson` を `lake/bronze/landing/tenhou/{year}/` に配置する（`TSUMOLAKE_BRONZE_ROOT` で変更可。詳細は [`pipeline.md`](./pipeline.md)）。配置は `tenhou/<year>/`。`tenhou/` 直下に平置きする場合は `TSUMOLAKE_BRONZE_ROOT=<そのディレクトリ>` を指定する（ディレクトリが無いと0件のまま成功する。警告ログは出る）
2. Dagster UIまたはCLIで対象パーティションをマテリアライズする（下記「パイプラインを動かすとき」）
3. `lake/quarantine/` にファイルが増えていないか確認する。増えていたら中身（`.bad-json.jsonl`/`.parse-error.jsonl`）を見て原因を確認する

具体的な試運転・全件実行・整合性確認のワンライナーは新アーキテクチャに合わせて未整備（要確認）。確認する際は `pl.scan_parquet("lake/silver/<table>/**/*.parquet", hive_partitioning=True)` で対象パーティションを読み、件数を見るのが基本になる。

### パイプラインを動かすとき（Dagster）

パイプラインは Dagster ベース（`pipeline/dagster_pipeline/`）。旧 `pipeline/bronze_to_silver.py`（単発CLIスクリプト）は廃止されている。

ローカル開発UIを起動する場合（`pipeline/` ディレクトリから、モジュール名 `dagster_pipeline` を指定）:

```bash
cd /Users/fumi/Downloads/TsumoLakeProject/TsumoLake/pipeline
uv run dagster dev -m dagster_pipeline
```

ブラウザで Dagster UI（webserver + daemon）が立ち上がる。アセット（`games` / `kyoku` / `hora` / `actions` / `kawa` / `shanten`）をパーティション単位でマテリアライズできる。

| アセット  | パーティション粒度 | パーティションキー形式 |
| --------- | ------------------- | ------------------------ |
| `actions` | daily                | `YYYY-MM-DD`              |
| `games`   | monthly              | `YYYY-MM-01`（月初日）    |
| `kyoku`   | monthly              | `YYYY-MM-01`（月初日）    |
| `hora`    | monthly              | `YYYY-MM-01`（月初日）    |
| `kawa`    | monthly              | `YYYY-MM-01`（月初日）    |
| `shanten` | monthly              | `YYYY-MM-01`（月初日）    |

パーティションの開始日は2026-01-01（`pipeline/dagster_pipeline/partitions.py`）。

CLIからマテリアライズする場合:

```bash
cd /Users/fumi/Downloads/TsumoLakeProject/TsumoLake/pipeline
uv run dagster asset materialize -m dagster_pipeline --select silver/games --partition 2026-01-01
```

アセットキーには `silver/` プレフィックスが付く（`key_prefix="silver"`）ので、`--select games` ではなく `--select silver/games` と指定する。monthly パーティションのキーも `2026-01` ではなく月初日の `2026-01-01`。どちらも間違えると `DagsterInvalidSubsetError` になる。

```bash
uv run dagster asset materialize -m dagster_pipeline --select silver/kawa --partition 2026-01-01
uv run dagster asset materialize -m dagster_pipeline --select silver/shanten --partition 2026-01-01
```

パスは環境変数で上書きできる（デフォルトはすべてリポジトリルートの `lake/` 配下）。

| 環境変数                    | デフォルト                            | 用途                         |
| --------------------------- | -------------------------------------- | ----------------------------- |
| `TSUMOLAKE_BRONZE_ROOT`     | `lake/bronze/landing/tenhou/{year}/`   | Bronze MJSON の読み込み元    |
| `TSUMOLAKE_QUARANTINE_ROOT` | `lake/quarantine/`                     | バリデーション失敗行の退避先 |
| `TSUMOLAKE_LAKE_ROOT`       | `lake/`                                | Silver Parquet の書き出し先 |

対象データソースは天鳳のみ（雀魂は未対応。理由は [`data-lake.md`](./data-lake.md) の「雀魂（Mahjong Soul）に対応しない理由」参照）。

`ParquetIOManager`（`pipeline/dagster_pipeline/io_managers.py`）はパーティションごとに1ファイルを書き出し、そのファイルを単純に上書きする設計。同一パーティションへの同時実行は Dagster 側の run concurrency 設定で制御する想定だが、具体的な設定手順は未整備（要確認）。

### スキーマや役計算ロジックを変更したとき

1. `pipeline/dagster_pipeline/silver_schema.py` / `to_records.py` / `yaku/`（`dagster_pipeline.yaku`。旧 `mjai.yaku`）/ `shanten.py` / `processor.py` / `observers.py` を変更する。`mjai-py` の `mjai.replay` / `mjai.state` を変えた場合も、それを使う `to_records.py` の出力が変わりうる
2. （`uv sync --all-packages` 済みで）`cd pipeline && uv run pytest`（yaku / shanten / processor / observers / to_records のテストは `pipeline/tests/` にある）と `cd mjai-py && uv run pytest`（パーサー・State・replay）を実行してテストを通す。ルートで `uv run pytest` すれば両方走る
3. 変更が既存データの再計算を必要とする場合、対象パーティションを再マテリアライズする（`dagster asset materialize` で同じパーティションキーを指定すれば上書きされる）。どの変更がどのアセットに効くかは、`to_records.py` の各 `game_to_*_records` と `assets.py` の対応から次のとおり（`kyoku` / `games` は `processor.py` の `process_game` の結果、それ以外は `GameReplay` を `to_records.py` が直接再生して作る）:

   | 変更した箇所 | 再マテリアライズするアセット | 根拠（影響する列） |
   |---|---|---|
   | `yaku/`（役・翻・符・点数、`_score_han`、`verify_against_deltas`） | `silver/hora` **と `silver/actions`** | `game_to_hora_records` / `game_to_action_records` がどちらも `evaluate_hora` を呼ぶ。`hora` の `outcome_hora_*`（han / fu / yaku / points / verified。9 のドラ表示牌の補正削除で `outcome_hora_yaku` に「ドラ」が載るようになった変更も含む）と、`actions` の `action_type = hora` の行の `outcome_hora_*` |
   | `HoraEvent` の和了コンテキスト（`hora_tile` の決め方、海底・河底・槍槓・嶺上・一発、`tehai` / `fuuros` / ドラ・裏ドラ、`deltas`）を含む `mjai.replay` の変更 | `silver/hora` / `silver/actions` / **`silver/kyoku`** / `silver/games`（`ura_dora_markers` 等） | `hora_tile` は `hora` テーブルだけでなく `kyoku` テーブルの `hora_tile` / `hora_is_ron` / `hora_winners` も `process_game` が `HoraEvent` から作る。ダブロンの裏ドラも `kyoku.ura_dora_markers` に出る |
   | `processor.py`（最終順位の同点処理、ダブロンの `ura_dora_markers`、`KyokuResult` の集計列） | `silver/games` / `silver/kyoku` | `game_to_kyoku_records` は `GameResult.kyoku_results` だけを読む。`hora` は `events` があれば `processor` の結果を使わない |
   | `shanten.py` / `wait_core.py` | `silver/shanten`（`shanten.py`）/ `silver/hora`（`wait_core.py` は `hora_hand` / `wait_tiles` / `wait_type`） | `shanten.py` の `best_ukeire_*` の和了形の扱いを変えた場合、和了形（`shanten_before = -1`）の打牌前手牌で以前は `ValueError` になっていた対局が生成されるようになったため、旧版で作った月は再マテリアライズする |
   | `observers.py`（`KyokuStats` の `junme`（親の打牌回数）/ `riichi_index` / `naki_calls` など） | `silver/actions` / `silver/kawa`（`process_game` でも `KyokuStats` を使うため `silver/games` / `silver/kyoku` の `junme_final` 等にも影響しうる） | `actions` の `oya_junme` / `actor_riichi_index`（`actor_junme` は河の長さから計算するので `observers.py` に依存しない）、`kawa` の鳴き情報など |
   | `to_records.py` の `game_to_kawa_records` / `game_to_action_records` / `game_to_shanten_records` | それぞれ `silver/kawa` / `silver/actions` / `silver/shanten` | 1対1で対応 |
   | `mjai.state` / `mjai.replay` 全般（State の計算ミス修正など） | 影響を受ける列を持つアセットすべて（迷ったら全アセット） | 全アセットが `GameReplay` / `GameState` の上に構築されている |

   - **スキーマ変更（列の追加・改名・nullable 化）の後は、旧版で作った Silver を再マテリアライズする**。直近の変更: `actions.junme` → `oya_junme` への改名と `actor_junme` の追加（`actions`）、`outcome_hora_verified` の nullable 化（`hora` / `actions`）、`dora_count` / `aka_count` / `ura_count` / `hora_seq` の追加（`hora`）、`kyoku_seq` の追加（`kyoku` / `hora`）、`month` の追加（`games` / `hora`）。新旧のファイルが混在すると、列の有無・`verified` の意味が月ごとに食い違うため、全アセット・全期間をそろえて作り直す
   - `actions` は daily パーティション、それ以外は monthly パーティション。`yaku/` を直したのに `silver/hora` だけ再作成すると、同じ和了の `hora.outcome_hora_*` と `actions.outcome_hora_*` が食い違うので、必ず両方を同じ期間分作り直す。
4. 役計算を変えた場合は `pipeline/tests/test_yaku.py` の実ログ回帰テスト（`lake/bronze/landing/tenhou` の先頭300ファイルの単独和了で、`evaluate_hora` の error 0 件・`verify_against_deltas` 不一致 0 件）を再実行する（実データが無い環境では skip される）

### 分析を始めるとき

**リポジトリルートから起動する。**

```bash
cd /Users/fumi/Downloads/TsumoLakeProject/TsumoLake
uv run --group analysis jupyter lab
```

`--group analysis` は workspace のルートから `analysis` dependency-group（`jupyterlab` / `matplotlib`）込みで実行する指定。カレントディレクトリはルートのままなので、JupyterLab のファイルブラウザのルートがリポジトリルートになり、`lake/` と `analysis/` の両方が見える。

**notebook のカレントディレクトリは notebook ファイルが置かれた場所**（＝`analysis/`）であり、JupyterLab を起動したディレクトリではない。そのため `lake/...` という相対パスは `analysis/` から見て解決されて失敗する。`../lake/...` とハードコードしてもよいが、notebook をサブディレクトリに移動した瞬間に壊れる。**ルートを探索して絶対パスに解決する**以下を各 notebook の先頭セルに貼る。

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

**スキーマは必ず実物で確認する。** スキーマ表は [`data-lake.md`](./data-lake.md)（実測ベース）にある。設計段階で想定されていた `result_type` / `winner` / `loser` / `han` / `fu` / `yaku`（`kyoku` テーブル上）は存在しない。和了判定は `is_hora`、和了者は `hora_winners`（`List[Int64]`）、翻数・符・役名は別テーブル `hora` の `outcome_hora_*` を使う。

```python
print(kyoku_all.schema)   # 実際のカラムを確認するのが最も確実
```

#### notebook の命名規則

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

#### notebook をコミットするとき

`analysis/` の `.ipynb` はリポジトリに含めてよいが、**出力をクリアしてからコミットする**（出力セルに数万行のデータが埋め込まれると差分が読めなくなる）。`scratch_*.ipynb` は `.gitignore` に加えてもよい。

出力クリアは以下で一括実行できる（`nbstripout` 導入前の簡易手段）。

```bash
uv run --group analysis jupyter nbconvert --clear-output --inplace analysis/*.ipynb
```

### 新しい年のデータを追加するとき

1. 新しい年の Bronze を `lake/bronze/landing/tenhou/{year}/` に配置する
2. 該当パーティションをマテリアライズする
3. `lake/silver/*/source=tenhou/year=YYYY/` に新しいパーティションができたことを確認する
4. 複数年をまとめて読む notebook が `hive_partitioning=True` で新年度を拾えているか確認する
5. `uv run pytest`（ルートで実行。`uv sync --all-packages` 済みであること）を実行し、新年度データで未知のイベント列が出ていないか確認する

### 定期的にやること

- **月次**: `lake/silver/` のファイルサイズを確認する。`analysis/` の `scratch_*.ipynb` を整理・削除する。`git status`（リポジトリルートで1回）で未コミットの変更を確認する
- **バックアップ**: `lake/` は git 管理外なので、新しい年を取り込んだタイミングなどで別途バックアップを取る

---

## 4. 分析のやり方

### 分析方法の選択

| 方法                          | 使うレイヤー | 適用場面                             | 注意点                                                                     |
| ----------------------------- | ------------ | ------------------------------------ | -------------------------------------------------------------------------- |
| **Polars + Silver Parquet**   | Silver       | 局・対局粒度の集計・分析（主な起点） | Dagster パイプラインでのアセット生成が前提                                |
| **Polars + Bronze MJSON直接** | Bronze       | 探索・スキーマ開発・小サンプル確認   | 毎回全スキャン、遅い                                                       |
| **Polars + cache Parquet**    | cache        | ノートブックで作った重い中間テーブル | パイプライン管理外。シャンテン数は Silver の `shanten` テーブルを使う      |

**推奨**: Silver Parquetを Polars で分析するのが基本。探索段階は Bronze の MJSON で小サンプルを試す。**Gold レイヤーは設けない**方針（詳細は [`data-lake.md`](./data-lake.md) の「Goldレイヤーを作らない理由」）。

### Parquetから読み込む

```python
import polars as pl

# 全パーティションまとめて（source / year / month カラムが自動付与される）
kyoku = pl.read_parquet("lake/silver/kyoku/**/*.parquet", hive_partitioning=True)
games = pl.read_parquet("lake/silver/games/**/*.parquet", hive_partitioning=True)

# scan_parquet + filter で述語プッシュダウン（大テーブル向け）
# 注意: year は Int64。文字列と比較しないこと
kyoku_2026 = pl.scan_parquet("lake/silver/kyoku/**/*.parquet").filter(
    pl.col("year") == 2026
).collect()
```

notebook から読む場合は前述の「notebook 冒頭のボイラープレート」でパスを解決する。

### MJSONを直接読み込む（探索用）

```python
import json, polars as pl
from pathlib import Path

def load_mjson(path: str) -> list[dict]:
    """.mjson は JSON Lines のプレーンテキスト（gzip ではない場合が多い）。"""
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]

def load_game_events(path: str) -> pl.DataFrame:
    return pl.DataFrame(load_mjson(path), infer_schema_length=None)

# ディレクトリ一括（glob）
def load_mjson_dir(pattern: str) -> pl.DataFrame:
    frames = []
    for path in Path(".").glob(pattern):
        try:
            frames.append(load_game_events(str(path)))
        except Exception:
            pass  # 不正ファイルはスキップ
    return pl.concat(frames, how="diagonal_relaxed")
```

### 分析時の重要な注意点

1. **タイル表記**: Bronze（tenhou-to-mjai出力）は `5mr`/`5pr`/`5sr`、`mjai-ts` は `0m`/`0p`/`0s`。**Silver Parquet では `0m`系に統一済み**（`pipeline/dagster_pipeline/assets.py` の `RED_FIVE_MAP`）。Bronze を直接読むときだけ変換が必要:
   ```python
   pai_map = {"5mr": "0m", "5pr": "0p", "5sr": "0s"}
   df = df.with_columns(pl.col("pai").replace(pai_map).alias("pai"))
   ```
2. **`.mjson` の圧縮有無は混在しうる**。手元の `2026-tenho-logs/` は非圧縮だが、`tenhou-scraper package` が作る `.zip` 内のファイルは圧縮されている。判別できない場合はマジックバイトで両対応にする:
   ```python
   import gzip, json
   def open_mjson(path):
       with open(path, "rb") as f:
           head = f.read(2)
       return gzip.open(path, "rt", encoding="utf-8") if head == b"\x1f\x8b" else open(path, encoding="utf-8")
   ```
3. **`start_kyoku.tehais` は4人全員の配牌13枚が開示されている**（マスクされていない。houou 牌譜限定）。これにより手牌を復元して役を再計算できる
4. **点数情報は `deltas` から導出する**。`kyoku` テーブルに `hora_points`/`han`/`fu` は無い（`hora` テーブルの `outcome_hora_*` を使う）。`deltas` は供託・積み棒を含む実収支
5. **ダブロンで `hora_winners` が複数要素になる**（`List[Int64]`）。`explode` せずに `list.get(0)` で済ませると取りこぼす
6. **`ryukyoku` の種類は区別できない**。Bronzeの`ryukyoku`イベントは`type`/`deltas`の2キーのみで流局理由を持たない。`deltas`のパターンや`junme_final`から推定するしかない
7. **放銃者は `deltas` から特定する**（`loser`カラムは無い）。ロン時は`deltas`最小の座席。ツモ和了では意味を持たないので`hora_is_ron`で絞ること
8. **`kyotaku`（供託）は局をまたぐ**。流局が続くと積み上がり、次の和了者の`deltas`に回収分が含まれる
9. **結合キーは `(game_id, kyoku_seq)`**。`kyoku` / `hora` / `actions` / `kawa` / `shanten` はすべて同じ `kyoku_seq`（対局内の局の連番、0始まり）を持つ。`(bakaze, kyoku, honba)` は連荘・流局で同一対局内でも重複しうる。和了は `(game_id, kyoku_seq, hora_seq)` で一意（ダブロンで `hora_seq` が 0, 1）
10. **`kyoku.hora_tile` / `hora_is_ron` はダブロンでは最初の和了者（`hora_seq = 0`）のみ**。和了者ごとの値は `hora` テーブルを使う（`hora_winners` だけは全員分入る）
11. **巡目は2種類**。`actions.oya_junme` / `kyoku.junme_final` / `kyoku.riichi_junme` は「親の打牌回数」（親基準、全員共通）。`actions.actor_junme` は「イベントの actor 自身が何回目の打牌か」（自分基準）。リーチ巡目などプレイヤー視点の分析には `actor_junme`（`reach` 行）を使う
12. **`shanten` の `ukeire_tiles` / `best_ukeire_discards` は赤なし表記**（`0m` ではなく `5m`）。`kawa` / `actions` の牌（赤は `0m` 系）と文字列結合するときは赤五を `5m` に揃えること
13. **データの偏り**: 天鳳データは鳳凰卓のみ（最高位クラス）。`player_names`は名前の配列でプレイヤーIDが無いため、対局をまたいだ追跡は名前一致に頼るしかない（同名別人・改名のリスク）

### 典型的な分析パターン

以下はすべて実データ（2026年1月分・12,188対局 / 129,179局）で実行確認済み。

```python
import polars as pl

kyoku = pl.read_parquet("lake/silver/kyoku/**/*.parquet", hive_partitioning=True)
games = pl.read_parquet("lake/silver/games/**/*.parquet", hive_partitioning=True)
```

```python
# 終局理由の内訳（is_hora/is_ryukyokuは排他。合計が総局数に一致）
kyoku.select(
    pl.col("is_hora").sum().alias("hora"),          # 108,866
    pl.col("is_ryukyoku").sum().alias("ryukyoku"),  # 20,313
)

# 和了の内訳（ツモ/ロン）
kyoku.filter("is_hora").group_by("hora_is_ron").agg(pl.len().alias("n"))
# True(ロン) 64,563 / False(ツモ) 44,303

# 座席別の和了回数（hora_winnersはList。explodeしてダブロンを取りこぼさない）
(
    kyoku.filter("is_hora")
    .explode("hora_winners")
    .group_by("hora_winners")
    .agg(pl.len().alias("n"))
    .sort("hora_winners")
)

# 座席別の放銃回数
(
    kyoku.filter(pl.col("is_hora") & pl.col("hora_is_ron"))
    .with_columns(pl.col("deltas").list.arg_min().alias("loser"))
    .group_by("loser")
    .agg(pl.len().alias("n"))
    .sort("loser")
)

# 和了打点の分布（翻数がないのでdeltasから実収支を見る）
h = kyoku.filter("is_hora").explode("hora_winners")
h = h.with_columns(pl.col("deltas").list.get(pl.col("hora_winners")).alias("win_delta"))
h.select(
    pl.col("win_delta").mean().round(0).alias("mean"),      # 6373.0
    pl.col("win_delta").median().alias("median"),           # 5200.0
    pl.col("win_delta").max().alias("max"),                 # 50600
)

# 親の和了率
(
    kyoku.filter("is_hora")
    .with_columns(pl.col("hora_winners").list.contains(pl.col("oya")).alias("oya_won"))
    .select(pl.col("oya_won").mean().round(3))
)
# 0.277（4人中1人なので25%が基準）

# リーチ人数と和了率
(
    kyoku.group_by("num_riichi_players")
    .agg(pl.col("is_hora").mean().round(3).alias("hora_rate"), pl.len().alias("n"))
    .sort("num_riichi_players")
)

# 順位別の平均最終点数（gamesのListカラムを展開）
(
    games.explode(["final_scores", "final_ranks"])
    .group_by("final_ranks")
    .agg(pl.col("final_scores").mean().round(0))
    .sort("final_ranks")
)
# 1位: 42,852 / 2位: 29,539 / 3位: 20,252 / 4位: 7,304

# プレイヤー名での集計（プレイヤーIDが無いため名前で紐付ける）
(
    games.explode(["player_names", "final_ranks"])
    .group_by("player_names")
    .agg(pl.len().alias("games"), pl.col("final_ranks").mean().round(3).alias("avg_rank"))
    .filter(pl.col("games") >= 50)
    .sort("avg_rank")
)

# 計算結果のキャッシュ（Goldレイヤーは作らないので重い集計はlake/cache/に保存）
result.write_parquet("lake/cache/my_agg.parquet")
```

### 翻数・符・役名の再計算

**Bronze の MJSON には翻数・符・役名が無い**が、`hora` Silver テーブルには `dagster_pipeline.yaku`（[RiichiEnv](https://github.com/smly/RiichiEnv) 連携。旧 `mjai.yaku`）による再計算済みの値が実装済みで入っている。通常の分析では自前で再計算する必要はなく、`hora` テーブルの `outcome_hora_han`/`_fu`/`_yaku`/`_points` を `outcome_hora_verified == True` で絞って使う（`outcome_hora_verified` は三値: `True` 一致 / `False` 不一致 / `null` 未検証＝ダブロン。`filter(== True)` で `null` は除かれる）。ドラ・赤ドラ・裏ドラの**枚数**は役リストからは分からないので、`hora` の `dora_count` / `aka_count` / `ura_count` を使う（一致率は、実データ12,188対局の単独和了108,140件の全件検証で100%。過去の測定では約99.76%だった。詳細は [`yaku-recalculation.md`](./yaku-recalculation.md) §3-C）。

実測一致率・既知の制約・非対応ケースは [`yaku-recalculation.md`](./yaku-recalculation.md)。自分で再計算ロジックを触る場合は `pipeline/dagster_pipeline/yaku/`（API: [`mjai-py/yaku-interface-contract.md`](./mjai-py/yaku-interface-contract.md)。再生プリミティブ `GameReplay` は [`mjai-py/README.md`](../mjai-py/README.md)）を使う。

### 推奨ライブラリ

実際にインストールされているのは `polars` / `matplotlib`（ルート `pyproject.toml` の `analysis` 依存グループ）。`duckdb`/`altair` はどの `pyproject.toml` にも入っていないので、SQLで書きたい場合は別途追加が必要。

```python
import polars as pl               # データフレーム処理
import matplotlib.pyplot as plt   # グラフ描画
from pathlib import Path
import json
```

---

## 5. トラブルシューティング

| 症状                                                          | 原因                                                                                        | 対処                                                                                                                                |
| ------------------------------------------------------------- | --------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `ModuleNotFoundError: No module named 'polars'`               | システムの python で実行している。`uv run` を通していない                                     | リポジトリルートで `uv run python ...` にする。notebook なら `uv run --group analysis jupyter lab` で起動したカーネルか確認          |
| `FileNotFoundError` で Parquet が見つからない                 | カレントディレクトリが想定と違う                                                              | リポジトリルートから `uv run --group analysis jupyter lab` を使う。notebook では「notebook 冒頭のボイラープレート」で絶対パスに解決する |
| `KeyError: 'result_type'` / `ColumnNotFoundError: han` など   | 古い設計案のカラム名を使っている。`kyoku` テーブルには存在しない                              | `print(df.schema)` で実カラムを確認。代替は [`data-lake.md`](./data-lake.md) の「欲しい情報 / 代わりに使うもの」表                   |
| `警告: KyokuSchema スキーマ検証失敗:` が出るが処理は続行する  | Pandera の検証失敗。警告のみで書き出しは行われる                                              | メッセージの列名・値域を確認し、`pipeline/dagster_pipeline/silver_schema.py` の定義かデータ側のどちらが誤りかを判断する              |
| `lake/quarantine/` にファイルが増えている                     | MJSON のパース失敗・不正行                                                                    | 中身（`.bad-json.jsonl`/`.parse-error.jsonl`）を見て原因を確認                                                                       |
| notebook のカーネルに polars / matplotlib がない              | JupyterLab を `uv run --group analysis` 経由で起動していない                                  | 起動し直す。既存カーネルの選択も確認                                                                                                 |

Dagster パイプライン実行時のエラー対処（マテリアライズ失敗時の調査方法など）は未整備（要確認）。Dagster UI の run ログを確認するのが基本になる。
