# コードレビュー: mjai-ts

## 概要

`mjai-ts` は mjai イベント形式を使った麻雀ゲーム状態管理ライブラリ（TypeScript）です。Zod でゲームログをパースし、局ごとの状態（手牌・河・ドラ・スコア）を管理し、役・点数計算エンジンも備えています。アーキテクチャは全体的に整理されており、状態管理のドメイン分割は明確で、ユニットレベルのテストカバレッジも十分です。

---

## 重大なバグ

### 1. `isDoubleReach` の初期化パターンが意図を伝えにくい

**ファイル:** `src/core/KyokuState.ts:33–38`

初期値 `true` → 捨て牌で `false` に落としていく「有罪推定」パターンは**実装としては正しい**ですが、読んだ人がバグと誤認しやすいです（実際にこのレビューで一度誤判定しました）。

また、正しさが **「`dahai` が必ず `reach_accepted` より先に来る」というイベント順序の暗黙的な前提** に依存しています。この前提が崩れると `isDoubleReach` が誤って `true` のまま残ります。`isTenChiho` も同じ構造です。

**改善案1: 型で「未確定」状態を表現する**

```ts
// boolean の代わりに 3 値で表現
type DoubleReachStatus = 'possible' | 'confirmed' | 'impossible';
let isDoubleReach: [DoubleReachStatus, ...] = ['possible', 'possible', 'possible', 'possible'];
```

`reach_accepted` 時に `'possible'` なら確定、`dahai` 時に `'impossible'` にする。読み手に意図が明確に伝わります。

**改善案2: 捨て牌カウントで導出する（ステートレスに）**

```ts
// isDoubleReach を保持せず、捨て牌数ゼロかどうかで都度計算
const isDoubleReach = (actor: PlayerID): boolean => dahaiCount[actor] === 0;
```

状態を持つ変数を一つ減らせます。`isTenChiho` にも同じアプローチが使えます。

---

### 2. `Shanten.ts` の配列比較 `>` が文字列比較になっている

**ファイル:** `src/core/yaku/Shanten.ts:35–55`

`tmp > max`（どちらも `number[]`）は JavaScript の文字列変換による比較（`"1,0,0" > "0,2,1"` のような形）になります。典型的な値では偶然正しい結果になりますが、意味的に誤りであり壊れやすいコードです。明示的な辞書順比較関数が必要です。

```ts
// 現在（誤り）
if (tmp > max) {
  max = tmp;
}

// 正しくは
function lexGt(a: number[], b: number[]): boolean {
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return a[i] > b[i];
  }
  return false;
}
if (lexGt(tmp, max)) {
  max = tmp;
}
```

---

### 3. `Hora` に `pai` フィールドがなく、和了牌を直前イベントから再構成している

**ファイル:** `src/core/KyokuState.ts:95` / `src/types/Hora.ts`

`horaTile: lastDahaiTsumo.pai` で和了牌を再構成しています。mjai 仕様では `hora` イベント自体に `pai` が含まれているため、イベント順に想定外のものが挟まると誤った牌を返す可能性があります。`Hora` 型に `pai` フィールドを追加して直接参照すべきです。

---

### 4. カカン処理で `tsumo` への非 null アサーション

**ファイル:** `src/core/TehaiState.ts:214`

```ts
tehai.tehai.push(tehai.tsumo!);
```

不正なイベント列でカカンの前にツモが来ない場合、`null` が手牌配列に混入し状態が無言のまま壊れます。ランタイムのガードがありません。

---

### 5. `Agari.ts` の `_check` 関数で配列の範囲外アクセス

**ファイル:** `src/core/yaku/Agari.ts:56–58`

`arr[i+1]`・`arr[i+2]` に対して境界チェックがありません。9 要素の配列で `i = 7` の場合 `arr[9]` は `undefined` となり、`undefined - n = NaN`、`NaN < 0` は `false` になるためガードをすり抜け配列が `NaN` で汚染されます。

---

## 型安全性の問題

### 6. `numberToKaze` のフォールバックが `Kaze` 型でない漢字 `'東'` を返す

**ファイル:** `src/core/yaku/Riichi.ts:55–56`

```ts
return kazeMap[num] || '東';
```

`num` が範囲外のとき `'東'` を返しますが、`Kaze` 型（`'E' | 'S' | 'W' | 'N'`）のメンバーではありません。役判定の比較がすべてサイレントに失敗します。

---

### 7. `fuuros()`・`reachPlayers()`・`horaPlayers()` が内部状態への直接参照を返す

**ファイル:** `src/core/TehaiState.ts:90–95` 等

`get()` は `structuredClone` を使っていますが、これらのアクセサは内部配列・Set への直接参照を返します。呼び出し元が変更すると内部状態が壊れます。

---

## 仕様上の欠落

### 8. `Ryukyoku` 型に `reason` フィールドがない

**ファイル:** `src/types/Ryukyoku.ts`

mjai 仕様では `reason`（例: `"kyushu"`・`"reach4"`・`"suufon_renda"`・通常流局は `null`）が含まれます。現在は `deltas` しかなく流局種別の区別ができません。

---

### 9. `ScoreState` がホーラ・流局の点数変動を反映しない

**ファイル:** `src/core/ScoreState.ts`

`reach_accepted` のみ減点処理があり、`hora` や `ryukyoku` の点数変動は未実装です。`ScoreState.get()` が実際のスコアとズレていきます。意図的な設計であればドキュメント化が必要です。

---

## アーキテクチャ・結合度

### 状態管理層は疎結合でよい設計

`State.ts` では各サブステート（`TehaiState`・`KawaState`・`DoraState` 等）が互いを知らず、全員が同じ `Event` を独立して受け取る構造になっています。これは **Observer / Event Bus パターン** に近く、責務の分離として適切です。

```
Event → TehaiState
      → KawaState
      → DoraState   （それぞれ独立）
      → ScoreState
      → KyokuState
```

---

### 14. `GameState.ts` の型定義に重複がある

**ファイル:** `src/core/GameState.ts`

`KyokuState` インターフェース内の `reachPlayers`・`horaPlayers` の匿名オブジェクト型が、`KyokuState`・`InternalKyokuState`・`get()` 戻り値の 3 箇所にベタ書きされています。named type として一箇所に切り出すべきです。

```ts
// 改善案
type ReachPlayer = { playerId: PlayerID; isIpatsu: boolean; isDoubleReach: boolean };
type HoraPlayer = { playerId: PlayerID; targetPlayerId: PlayerID; isRon: boolean; horaTile: Tile; uraDora: Tile[]; deltas: [number, number, number, number] };
```

---

### 15. `RiichiBuilder` が `GameState` の内部詳細に依存している（層をまたいだ密結合）

**ファイル:** `src/core/yaku/RiichiBuilder.ts`

`createRiichiFromState` は `GameState` を受け取り、各サブステートから直接値を引き抜いています。役計算層が状態管理層の内部構造を知ってしまっており、`GameState` の構造変更が `RiichiBuilder` に波及します。

**改善案:** `GameState` 側に役計算用のデータをまとめる専用 DTO を用意し、`RiichiBuilder` はそれだけを受け取るようにする。

```ts
// GameState 側
type RiichiInput = { tehai: HandState; fuuros: Fuuro[]; dora: Tile[]; /* ... */ };
getRiichiInput(playerID: PlayerID): RiichiInput;

// RiichiBuilder 側
createRiichiFromState(input: RiichiInput): Riichi;
```

これにより `RiichiBuilder` のテストも `GameState` のモックなしに書けるようになります。

---

## 軽微な問題

### 10. `parse()` 内の変数 `res` がデッドコード

**ファイル:** `src/core/yaku/Riichi.ts:100–120`

`res` を構築しているのに `tmp` を返しています。`res` は使われません。

---

### 11. 命名の不統一: `bakaaze`/`zikaze` vs `bakaze`/`jikaze`

**ファイル:** `src/core/yaku/RiichiBuilder.ts:133–134`

コードベースの他の箇所と表記が異なります。

---

### 12. `Riichi` クラスの内部フィールドがすべて `public`

**ファイル:** `src/core/yaku/Riichi.ts`

`rawData`・`haiArray`・`furo`・`agari`・`tmpResult` 等がすべて公開されており、意図しない公開 API サーフェスになっています。

---

### 13. `StartKyoku` スキーマが無効な局数（0・11）を受け入れる

**ファイル:** `src/parser/input/MjaiLog.ts:138`

`z.number().min(0).max(11)` は実際には存在しない局数（0局目、5局目以降）を許容します。

---

## テストカバレッジの不足

| 項目 | 詳細 |
|---|---|
| `isDoubleReach` テスト | バグの挙動を正しいとして検証している（バグ修正と同時に直す必要あり） |
| `createRiichiFromState` | テストが**皆無** |
| ドラ計算 | 風牌・三元牌のドラ繰り上がり（`北→東`・`中→白`）のテストなし |
| カカン | `tsumo === null` のクラッシュパスのテストなし |
| `wind()` | 全座席パターンのテストなし |
| ルール設定 | `disableKuitan`・`disableWyakuman` のテストなし |
| 複合役・点数 | 複合役の組み合わせ・親子の支払い計算のテストなし |

---

## 修正の優先順位

| 優先度 | 対象 | ファイル |
|---|---|---|
| 1 | `isDoubleReach` の初期値を `[false, false, false, false]` に修正 | `src/core/KyokuState.ts:33` |
| 2 | `Hora` 型に `pai` を追加し直接参照に変更 | `src/types/Hora.ts` + `src/core/KyokuState.ts:95` |
| 3 | `Shanten.ts` の配列比較を明示的な辞書順比較に修正 | `src/core/yaku/Shanten.ts:35–55` |
| 4 | カカン処理の `tsumo!` にガードを追加 | `src/core/TehaiState.ts:214` |
| 5 | `numberToKaze` のフォールバック修正 | `src/core/yaku/Riichi.ts:55` |
| 6 | `Agari.ts` の `_check` に境界チェック追加 | `src/core/yaku/Agari.ts:56–58` |
