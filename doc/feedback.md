# Feedback

## 1. doc/data-lake.md

- tenhou-to-mjaiからデータをzipで持ってきた時の変換が未実装見に見える
- パイプラインについてはdagsterとか使えそう
  - https://dagster.io/
- games/のgame_dateこれDate型にした方が利便性が効きそう
- events/, hora/の実装を進める/riichiとかも設計して良いかも
  - 2回同じクエリを書いたらシルバーに昇格させることを心がける
- quarantineに配置したものは再処理ロジックだったりメタデータ付与をしておきたい

## 2. doc/pipeline.md

- kyoku / hora / dahai / action / kawa は全部 game*to*\*\_records() があるのに game だけないのは、単純に実装時に見落とされた可能性が高いです。
- スキーマドキュメント未更新

```
  スキーマ一覧の記載漏れについて

  そうです、data-lake.md は event-records-design.md の設計進化についていけていません。

  data-lake.md の Silver テーブル一覧：
  games/   ✓
  kyoku/   ✓
  events/  △ （シンプルなイベント粒度として設計）

  event-records-design.md で定義された実態：
  action_records  （events/ の代替・より詳細）
  dahai_records
  kawa_records
  kyoku_summary_records  （kyoku/ の拡張）

  data-lake.md の events/ テーブルは初期設計のもので、その後 event-records-design.md で action_records / dahai_records / kawa_records に分化・精緻化されたのに data-lake.md が更新されていない状態です。

  ドキュメント間の関係を図にするとこうなります：

  data-lake.md（古い）          event-records-design.md（新しい）
    events/ △          →   action_records  （より詳細、実装済み）
                            dahai_records   （実装済み）
                            kawa_records    （実装済み）
    kyoku/  ✓          →   kyoku_summary_records （拡張版）
    games/  ✓              game_to_game_record() が欠落

  まとめると、data-lake.md の更新と game_to_game_record() の追加は、将来的に直すべき小さな技術的負債と言えます。
```

- 現状は export/to_records.py が「Silver アダプター」として機能しているにもかかわらず、mjai-py の内部に置かれています。このモジュールは pipeline 側に移動するのが筋です。

# MJAI-PY

- Yakuのテストがほとんどスキップされてそう
  - 実データとかを見つけて実行が丸い気がする
