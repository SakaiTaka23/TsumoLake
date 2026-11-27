# TsumoLake

麻雀対局データレイク — 天鳳・雀魂の対局ログをMJAI形式で収集・蓄積し、データ分析を行うためのモノレポ。

## データパイプライン全体像

Bronze / Silver の二層構造をベースとする。都度集計できるものはノートブックで計算し、計算コストが高い派生値のみ `cache/` にParquetとしてキャッシュする。

```mermaid
flowchart TD
    subgraph SOURCE["データソース"]
        TH["天鳳 tenhou.net\n鳳凰卓ログ（XML）"]
    end

    subgraph SCRAPER["tenhou-scraper（外部プロジェクト, Rust）"]
        FETCH["fetch — 日別ログID収集"]
        DOWNLOAD["download — XML取得"]
        CONVERT["convert — MJAI変換\n（convlog クレート）"]
        PACKAGE["package — 年別 .zip 生成"]
        SQLITE[("SQLite tenhou.db\n変換進捗管理")]
    end

    subgraph BRONZE["Bronze   lake/bronze/   ← 削除・変更しない"]
        B_FILES["{game_id}.mjson"]
    end

    subgraph PIPELINE["pipeline/dagster_pipeline（Dagster assets, mjai-py利用）"]
        VALIDATE["① Pydantic v2\n行バリデーション"]
        NORMALIZE["② タイル表記正規化\n5mr → 0m など"]
        PANDERA["③ Pandera\nDataFrame スキーマ検証"]
    end

    QUARANTINE[("lake/quarantine/\n検証失敗行を退避")]

    subgraph SILVER["Silver   lake/silver/   — Hive パーティション Parquet"]
        S_GAMES["games/\n対局粒度（monthly）"]
        S_KYOKU["kyoku/\n局粒度（monthly）"]
        S_HORA["hora/\n和了粒度（monthly, mjai.yaku連携）"]
        S_ACTIONS["actions/\n行動粒度（daily）"]
    end

    subgraph ANALYSIS["分析"]
        JUPYTER["JupyterLab\nPolars\n都度集計"]
        CACHE[("lake/cache/\n計算コストが高い\n派生値のみ保存")]
    end

    TH -->|"HTML インデックス"| FETCH
    FETCH <--> SQLITE
    SQLITE <--> DOWNLOAD
    DOWNLOAD --> CONVERT
    CONVERT --> PACKAGE
    PACKAGE --> B_FILES

    B_FILES --> VALIDATE
    VALIDATE -->|"失敗行"| QUARANTINE
    VALIDATE -->|"正常行"| NORMALIZE
    NORMALIZE --> PANDERA
    PANDERA --> S_GAMES & S_KYOKU & S_HORA & S_ACTIONS

    S_GAMES & S_KYOKU & S_HORA & S_ACTIONS --> JUPYTER
    JUPYTER -.->|"高コスト計算のみ"| CACHE
    CACHE -.-> JUPYTER
```

## MJAIフォーマット

1ファイル = 1対局、1行 = 1イベントのJSON Lines形式（gzip圧縮）。

主なイベント:

| イベント                    | 説明                                 |
| --------------------------- | ------------------------------------ |
| `start_game`                | 対局開始（プレイヤー名、ルール情報） |
| `start_kyoku`               | 局開始（場風、局数、配牌、ドラ）     |
| `tsumo`                     | ツモ                                 |
| `dahai`                     | 打牌                                 |
| `pon` / `chi` / `daiminkan` | 鳴き                                 |
| `ankan` / `kakan`           | 暗槓・加槓                           |
| `reach` / `reach_accepted`  | リーチ・リーチ棒受理                 |
| `hora`                      | 和了（役・翻数・点数変動付き）       |
| `ryukyoku`                  | 流局                                 |

詳細は [`doc/pipeline.md`](./doc/pipeline.md) を参照。

## ドキュメント

| ドキュメント                                                             | 内容                                                  |
| ------------------------------------------------------------------------ | ------------------------------------------------------ |
| [`doc/pipeline.md`](./doc/pipeline.md)                                   | 変換パイプラインの詳細と必要な追加実装                |
| [`doc/data-lake.md`](./doc/data-lake.md)                                 | データレイクのストレージ設計                          |
| [`doc/analysis-guide.md`](./doc/analysis-guide.md)                       | JupyterLab + Polarsによる分析手順と注意点             |
| [`doc/operations.md`](./doc/operations.md)                               | 運用手順（コマンド集・トラブルシューティング）        |
| [`doc/TODO.md`](./doc/TODO.md)                                           | 次にやる作業の一覧                                    |
| [`doc/yaku-recalculation.md`](./doc/yaku-recalculation.md)               | 役・翻・符の再計算（RiichiEnv連携）の設計・実測精度   |
| [`doc/mjai-py/yaku-interface-contract.md`](./doc/mjai-py/yaku-interface-contract.md) | `mjai.yaku` モジュールのAPIリファレンス  |

## 既存のデータセット

[tenhou-to-mjai GitHub Releases](https://github.com/NikkeTryHard/tenhou-to-mjai/releases) に天鳳鳳凰卓の年別アーカイブが公開されています。

| 期間      | 総サイズ | 対局数      |
| --------- | -------- | ----------- |
| 2009–2026 | 約12GB   | 250万局以上 |

## 技術スタック

- **Rust** — スクレイピング・変換パイプライン（高速、型安全）
- **SQLite** — 変換進捗管理
- **Parquet** — 分析用カラムナフォーマット（予定）
- **Python / Polars** — データ分析
- **JupyterLab** — インタラクティブ分析環境
