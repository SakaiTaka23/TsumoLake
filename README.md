# TsumoLake

麻雀対局データレイク — 天鳳・雀魂の対局ログをMJAI形式で収集・蓄積し、データ分析を行うためのモノレポ。

## データパイプライン全体像

Bronze / Silver の二層構造をベースとする。都度集計できるものはノートブックで計算し、計算コストが高い派生値のみ `cache/` にParquetとしてキャッシュする。

```mermaid
flowchart TD
    subgraph SOURCE["データソース"]
        TH["天鳳 tenhou.net\n鳳凰卓ログ（XML）"]
    end

    subgraph SCRAPER["tenhou-scraper（Rust）"]
        FETCH["fetch — 日別ログID収集"]
        DOWNLOAD["download — XML取得"]
        CONVERT["convert — MJAI変換\n（convlog クレート）"]
        PACKAGE["package — 年別 .zip 生成"]
        SQLITE[("SQLite tenhou.db\n変換進捗管理")]
    end

    subgraph BRONZE["Bronze   lake/bronze/   ← 削除・変更しない"]
        B_FILES["{game_id}.mjson\ngzip 圧縮済み"]
    end

    subgraph PIPELINE["pipeline/bronze_to_silver.py（Python + mjai-py）"]
        VALIDATE["① Pydantic v2\n行バリデーション"]
        NORMALIZE["② タイル表記正規化\n5mr → 0m など"]
        PANDERA["③ Pandera\nDataFrame スキーマ検証"]
    end

    QUARANTINE[("lake/quarantine/\n検証失敗行を退避")]

    subgraph SILVER["Silver   lake/silver/   — Hive パーティション Parquet"]
        S_GAMES["games/\n対局粒度"]
        S_KYOKU["kyoku/\n局粒度"]
        S_HORA["hora/\n和了粒度"]
        S_EVENTS["events/\nイベント粒度\n大容量・必要時のみ"]
    end

    subgraph ANALYSIS["分析"]
        JUPYTER["JupyterLab\nPolars / DuckDB\n都度集計"]
        MJAITS["mjai-py（Python）\nシャンテン数・有効牌計算"]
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
    PANDERA --> S_GAMES & S_KYOKU & S_HORA
    PANDERA -.->|"必要時のみ"| S_EVENTS

    S_GAMES & S_KYOKU & S_HORA --> JUPYTER
    JUPYTER -.->|"高コスト計算"| MJAITS
    MJAITS -.-> CACHE
    CACHE -.-> JUPYTER
```

### Dagster ベースの全体像（別バージョン）

運用側の見通しを重視して、データソースから分析までを「Asset / Op / Job」として見えるようにした簡略版です。細かい変換ロジックや個別イベントは省略しています。

```mermaid
flowchart TD
    subgraph SOURCE["Data sources"]
        T["Tenhou XML logs"]
    end

    subgraph DAGSTER["Dagster orchestration"]
        F["fetch"]
        D["download"]
        C["convert to MJAI"]
        B["bronze assets"]
        V["validate / quarantine"]
        S["bronze_to_silver"]
        A["silver analysis assets"]
    end

    subgraph LAKE["Lake storage"]
        BR["lake/bronze/"]
        SR["lake/silver/"]
        CA["lake/cache/"]
    end

    subgraph OUT["Consumers"]
        J["Jupyter / Polars / DuckDB"]
        P["analysis / reporting"]
    end

    T --> F
    F --> D --> C --> B
    B --> BR
    BR --> V
    V --> S
    S --> SR
    SR --> A
    A --> J
    J --> P
    A --> CA
    CA --> J
```

この図では、Dagster が「どの依存関係でどこからどこへ流れるか」を見せることを重視しています。実装の細部を詰め込まず、全体像の把握とジョブ分割のイメージを伝える用途に向いています。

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

| ドキュメント                                       | 内容                                      |
| -------------------------------------------------- | ----------------------------------------- |
| [`doc/pipeline.md`](./doc/pipeline.md)             | 変換パイプラインの詳細と必要な追加実装    |
| [`doc/data-lake.md`](./doc/data-lake.md)           | データレイクのストレージ設計              |
| [`doc/analysis-guide.md`](./doc/analysis-guide.md) | JupyterLab + Polarsによる分析手順と注意点 |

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
