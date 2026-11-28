# データ変換パイプライン

MJAIデータレイクへの変換パイプラインの全体構造。

実際に手を動かす手順（環境セットアップ・コマンド例・トラブルシューティング）は [`operations.md`](./operations.md) を参照。Silverスキーマの詳細は [`data-lake.md`](./data-lake.md) を参照。

## 天鳳 (Tenhou) パイプライン

```
tenhou.net/sc/raw/       HTMLインデックスページ（日別）
        ↓  fetch
  SQLite: logs テーブル（対局ID一覧）
        ↓  download
  SQLite: logs.xml_data（XML BLOB）
        ↓  convert (convlog クレート)
  .mjson ファイル（未圧縮）
        ↓  package
  YYYY.zip（gzip圧縮された .mjson ファイル群）
```

**コマンド**（外部の `tenhou-to-mjai` リポジトリのCLI。このリポジトリには含まれない）:
```bash
tenhou-scraper fetch --start YYYYMMDD --end YYYYMMDD
tenhou-scraper download [--concurrent 4] [--limit 1000]
tenhou-scraper convert --output mjai/ --players 4 --hanchan
tenhou-scraper package --input mjai/ --output houou-YYYY.zip
```

天鳳が唯一の対象データソース。雀魂（Mahjong Soul）には対応しない（理由は [`data-lake.md`](./data-lake.md) の「雀魂（Mahjong Soul）に対応しない理由」を参照）。

変換後の `.mjson` は `lake/bronze/landing/tenhou/{year}/` に配置し、そこから先は `pipeline/dagster_pipeline` が読む（起動方法は [`operations.md`](./operations.md) 参照）。

## 変換コアロジック（convlog クレート）の注意点

`tenhou-to-mjai/crates/convlog/` が変換ロジックを実装している。

- 入力: tenhou.net/6 JSON形式（`crates/mjlog2json-core/` でXMLをJSONに変換）
- 出力: MJAI JSON Lines
- タイル表記の差異:
  - MJAI形式（tenhou-to-mjaiの出力。mjai-pyの入力）: `5mr`, `5pr`, `5sr`（赤五）
  - mjai-tsの表記: `0m`, `0p`, `0s`（赤五）
  - Silver では `0m` 系に正規化する（`pipeline/dagster_pipeline/assets.py` の `RED_FIVE_MAP`）。詳細は [`data-lake.md`](./data-lake.md) の「タイル正規化」を参照

## スクリプト配置方針

変換スクリプトはリポジトリルートの `pipeline/` ディレクトリに配置する。`mjai-py` ライブラリ内には含めない。

理由: パス設計・パーティション構成・バリデーション戦略はプロジェクト固有の設定であり、汎用ライブラリ（mjai-py）に埋め込むべきでない。ライブラリはパース・変換ロジックのみを担い、I/O は pipeline/ スクリプト側が責任を持つ。

```
TsumoLake/
├── mjai-py/                              # パーサー・変換ロジック（ライブラリ）
├── pipeline/                             # Bronze→Silver 変換（Dagster, パッケージ名 dagster_pipeline）
│   └── dagster_pipeline/
│       ├── assets.py                     # games/kyoku/hora/actions/kawa/shanten の @asset 定義
│       ├── to_records.py                 # mjai-py の状態 → list[dict] 変換
│       ├── silver_schema.py              # Pandera DataFrameModel 定義
│       ├── io_managers.py                # Parquet 書き出し（パーティションごとに個別ファイル）
│       ├── partitions.py                 # daily/monthly パーティション定義
│       └── wait_core.py                  # 待ち形計算
├── lake/
│   ├── bronze/                           # 生データ（削除・変更しない）
│   ├── silver/                           # 変換済み Parquet
│   ├── quarantine/                       # バリデーション失敗行
│   └── cache/                            # ノートブックの中間テーブル（パイプライン管理外）
└── doc/
```
