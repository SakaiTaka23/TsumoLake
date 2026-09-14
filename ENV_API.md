# RiichiEnv Instance API

Complete reference for everything callable or readable on a `RiichiEnv` instance.

Tile values are **136-based tile IDs (TID, 0–135)** unless noted otherwise; see
[DATA_REPRESENTATION.md](DATA_REPRESENTATION.md). This holds for 3-player mode too — the
compact 27-tile encoding appears only in `Observation3P.encode_*()` outputs, never in the
state attributes below.

Per-player attributes are lists indexed by **absolute seat** (`0..num_players`), not by
relative position.

Source of truth: `riichienv-python/src/env.rs` (`#[pymethods] impl RiichiEnv`), plus
`get_viewer()` which is attached in `src/riichienv/__init__.py`.

## Constructor

```python
RiichiEnv(
    game_mode: str | int | None = None,
    skip_mjai_logging: bool = False,
    seed: int | None = None,
    round_wind: int | None = None,
    rule: GameRule | None = None,
)
```

| Argument            | Notes                                                                                                                     |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| `game_mode`         | String preset or raw int 0–5. **Unrecognized strings silently fall back to `0`** (`4p-red-single`) — no error is raised.  |
| `skip_mjai_logging` | Suppresses MJAI event logging. Leaves `mjai_log` empty, so `get_viewer()` will have nothing to render. Not readable back. |
| `seed`              | Wall shuffle seed. Not readable back; can be overridden per `reset()`.                                                    |
| `round_wind`        | Initial round wind (0=East, 1=South, 2=West).                                                                             |
| `rule`              | `GameRule`; defaults to `GameRule::default()`. See [RULES.md](RULES.md).                                                  |

`game_mode` string → int mapping:

| String          | int |
| --------------- | --- |
| `4p-red-single` | 0   |
| `4p-red-east`   | 1   |
| `4p-red-half`   | 2   |
| `3p-red-single` | 3   |
| `3p-red-east`   | 4   |
| `3p-red-half`   | 5   |

## Game loop

### `reset(oya=None, wall=None, round_wind=None, scores=None, honba=None, kyotaku=None, seed=None) -> dict[int, Observation]`

Starts a **new game**, not a new round. Clears logs, emits a fresh `start_game`, and
resets to initial state. Omitted parameters default to the _initial_ game state (`oya=0`,
`round_wind=0`, `honba=0`, `kyotaku=0`, starting scores 25000/4P or 35000/3P) — **not** to
the previous round's values. To re-initialize a single round mid-game (e.g. replay
validation), pass explicit values for every parameter.

Returns observations for `active_players` only. Raises `ValueError` if `scores` length
does not match the player count.

### `step(actions: dict[int, Action | Action3P]) -> dict[int, Observation]`

Applies one action per acting player and advances until the next decision point. Returns
observations for the new `active_players`.

> **Gotcha:** on an illegal action the state records an internal error and `step()` returns
> an **empty dict** rather than raising. Since `last_error` has no Python getter, the reason
> is unreadable from Python. Guard against `{}` when `not env.done()`.

### `done() -> bool`

Whether the game has ended. Equivalent to the `is_done` attribute.

## Event-driven API

### `apply_event(event: dict) -> None`

Applies one MJAI event to advance state. Observations must be fetched separately via
`get_observation()`. Use for replay parsing and training-data generation.

The dict is round-tripped through `json.dumps` internally, so it must be JSON-serializable.
Raises `ValueError` on malformed JSON or unparseable event shape. Unknown `type` values
parse as a no-op `Other` event rather than raising.

### `observe_event(event: dict, player_id: int) -> Observation | None`

Applies the event and returns an `Observation` **only if `player_id` has legal actions**.
Recommended for online inference.

Always returns `None` — without even checking for actions — for these event types:
`start_game`, `start_kyoku`, `reach_accepted`, `dora`, `hora`, `ryukyoku`, `end_kyoku`,
`end_game`, and unrecognized types. (Note `reach_accepted` is in this list but is not
mentioned in the README's list.)

## Observations

| Method                                                | Returns                                                       |
| ----------------------------------------------------- | ------------------------------------------------------------- |
| `get_observation(player_id: int)`                     | `Observation` (4P) or `Observation3P` (3P) for one seat.      |
| `get_observations(players: list[int] \| None = None)` | `dict[int, Observation]`; all seats when `players` is `None`. |
| `get_obs_py(players: list[int] \| None = None)`       | Alias of `get_observations`.                                  |

Opponents' hands are masked to empty lists; rivers, melds and discard flags are not masked.
See `GameState::get_observation` in `riichienv-core/src/state/mod.rs`.

> **Cost:** each call rebuilds a `HandEvaluator` to compute the caller's waits/tenpai and
> generates legal actions. For bulk replay scanning, read the state attributes below instead.

## State attributes

### Per-player (length = `num_players`)

| Attribute                  | Type                   | R/W | Description                                                                         |
| -------------------------- | ---------------------- | --- | ----------------------------------------------------------------------------------- |
| `hands`                    | `list[list[int]]`      | R/W | Every player's concealed hand — **unmasked**.                                       |
| `discards`                 | `list[list[int]]`      | R/W | River, in discard order.                                                            |
| `discard_from_hand`        | `list[list[bool]]`     | R/W | Parallel to `discards`: `True` = tedashi, `False` = tsumogiri.                      |
| `discard_is_riichi`        | `list[list[bool]]`     | R/W | Parallel to `discards`: riichi declaration tile.                                    |
| `melds`                    | `list[list[Meld]]`     | R/W | Calls, incl. concealed kan.                                                         |
| `riichi_declaration_index` | `list[int \| None]`    | R/W | Index into `discards` where riichi was declared.                                    |
| `riichi_declared`          | `list[bool]`           | R/W | Riichi is live.                                                                     |
| `riichi_stage`             | `list[bool]`           | R/W | Mid-declaration (awaiting the discard). Note: the `.pyi` types this as `list[int]`. |
| `kita_tiles`               | `list[list[int]]`      | R   | Declared kita (3P only).                                                            |
| `pao`                      | `list[dict[int, int]]` | R/W | Pao (liability) mapping per player.                                                 |
| `missed_agari_doujun`      | `list[bool]`           | R/W | Temporary furiten for the current go-around.                                        |
| `score_deltas`             | `list[int]`            | R   | Point change from the most recent settlement.                                       |

### Table and wall

| Attribute                | Type        | R/W | Description                           |
| ------------------------ | ----------- | --- | ------------------------------------- |
| `wall`                   | `list[int]` | R/W | Full wall including undrawn tiles.    |
| `dora_indicators`        | `list[int]` | R/W | Revealed dora indicators.             |
| `riichi_sticks`          | `int`       | R/W | Riichi sticks on the table (kyotaku). |
| `honba`                  | `int`       | R/W | Repeat counter.                       |
| `oya`                    | `int`       | R/W | Dealer seat.                          |
| `round_wind`             | `int`       | R/W | 0=East, 1=South, 2=West.              |
| `kyoku_idx`              | `int`       | R   | Hand index within the game.           |
| `turn_count`             | `int`       | R/W | Turns elapsed in the current hand.    |
| `rinshan_draw_count`     | `int`       | R/W | Replacement draws taken.              |
| `pending_kan_dora_count` | `int`       | R/W | Kan dora awaiting reveal.             |

### Turn flow

| Attribute                     | Type                      | R/W | Description                                                             |
| ----------------------------- | ------------------------- | --- | ----------------------------------------------------------------------- |
| `current_player`              | `int`                     | R/W | Seat to act in `WaitAct`.                                               |
| `phase`                       | `Phase`                   | R/W | `WaitAct` (0) or `WaitResponse` (1). Setter also accepts a plain `int`. |
| `active_players`              | `list[int]`               | R/W | Seats that must submit an action to the next `step()`.                  |
| `current_claims`              | `dict[int, list[Action]]` | R/W | Pending calls during `WaitResponse`.                                    |
| `drawn_tile`                  | `int \| None`             | R/W | Tile just drawn.                                                        |
| `last_discard`                | `tuple[int, int] \| None` | R/W | **`(player_id, tile_id)`** — seat first. See note below.                |
| `needs_tsumo`                 | `bool`                    | R/W | A draw is pending.                                                      |
| `is_first_turn`               | `bool`                    | R/W | Still within the first go-around.                                       |
| `is_rinshan_flag`             | `bool`                    | R/W | Next/current draw is from the dead wall.                                |
| `is_done`                     | `bool`                    | R/W | Game over.                                                              |
| `needs_initialize_next_round` | `bool`                    | R/W | Next round has not been initialized yet.                                |

> **Note on `last_discard` ordering.** The tuple is `(player_id, tile_id)`; every consumer in
> `state/mod.rs` destructures it that way (e.g. lines 1176, 1429). But
> `GameState::get_observation` reads it as `(tile, _pid)`
> (`riichienv-core/src/state/mod.rs:252`, and `state_3p/mod.rs:220` for 3P), so
> **`Observation.last_discard` holds the discarder's seat index, not a tile ID**. This also
> feeds `encode_pass_context()` / the pass-context channels of `encode_extended()`, where the
> value is divided by 4 to derive a tile type. Prefer `env.last_discard` over
> `obs.last_discard`.

### Configuration (read-only)

| Attribute            | Type        | Description                                                                                                                                                                                                                                            |
| -------------------- | ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `game_mode`          | `int`       | Resolved mode as an int 0–5, never the original string.                                                                                                                                                                                                |
| `num_players`        | `int`       | 3 or 4.                                                                                                                                                                                                                                                |
| `action_space_size`  | `int`       | Encoded action space size for the player count.                                                                                                                                                                                                        |
| `state`              | `GameState` | **4P only**; raises `AttributeError` on 3P. Returns a _clone_, so mutating it does not affect the env. `GameState` is declared `#[pyclass]` without `get_all` and has no `#[pymethods]`, so it exposes no readable fields — of little use from Python. |
| `_custom_round_wind` | `int`       | Same value as `round_wind`.                                                                                                                                                                                                                            |

### Logging

| Attribute  | Type         | Description                                 |
| ---------- | ------------ | ------------------------------------------- |
| `mjai_log` | `list[dict]` | Every MJAI event so far, parsed into dicts. |

> **Cost:** the getter runs `json.loads` over the _entire_ log on every access. Bind it once
> (`log = env.mjai_log`) rather than indexing `env.mjai_log[i]` in a loop.

## Results and scoring

| Method                      | Returns                | Description                                                                                                                                                  |
| --------------------------- | ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `scores()`                  | `list[int]`            | Current point totals by seat.                                                                                                                                |
| `set_scores(v: list[int])`  | `None`                 | Overwrite point totals. Silently ignored if the length mismatches.                                                                                           |
| `ranks()`                   | `list[int]`            | 1-based rank per seat; ties broken by lower seat index.                                                                                                      |
| `points(rule_name: str)`    | `list[float]`          | Final points with uma/oka applied. **`rule_name` is required.** 4P: `basic`, `ouza-tyoujyo`, `ouza-normal`. 3P: `basic` only. Raises `ValueError` otherwise. |
| `win_results` _(attribute)_ | `dict[int, WinResult]` | Win results for the most recent settlement, keyed by seat.                                                                                                   |

`set_state(oya=None, honba=None, riichi_sticks=None, scores=None, round_wind=None) -> None`
patches table state in place. Passing `oya` also sets `kyoku_idx` to the same value. A
`scores` list of the wrong length is ignored silently.

## Copying

| Method                                  | Description                                                   |
| --------------------------------------- | ------------------------------------------------------------- |
| `clone()`                               | Deep copy of the full game state.                             |
| `copy.copy(env)` / `copy.deepcopy(env)` | Both delegate to `clone()`; `deepcopy` ignores the memo dict. |

Useful for rollouts and search: clone, play forward, discard.

## Visualization

`get_viewer() -> GameViewer` — attached in Python (`src/riichienv/__init__.py:44`), not in
Rust. Constructs `GameViewer(self.mjai_log)`. Returns an empty viewer when
`skip_mjai_logging=True`. See [demos/README.md](../riichienv-ui/demos/README.md).

## Internal / underscore members

Exposed but not part of the stable surface.

| Member                         | Returns        | Description                                                                               |
| ------------------------------ | -------------- | ----------------------------------------------------------------------------------------- |
| `_get_legal_actions(pid: int)` | `list[Action]` | Legal actions for a seat, bypassing `Observation`.                                        |
| `_get_ura_markers()`           | `list[str]`    | Ura dora indicators as **MJAI strings**, not TIDs (the `.pyi` types this as `list[int]`). |
| `_reveal_kan_dora()`           | `None`         | Force-reveal the next kan dora.                                                           |

## `.pyi` discrepancies

`src/riichienv/_riichienv.pyi` is not in sync with `env.rs`. Verify against the Rust source
before relying on it.

**Declared in the `.pyi` but absent at runtime** — these raise `AttributeError`:
`_custom_honba`, `salt`, `seed`, `wall_digest`, `game_type`, `agari_results`,
`last_agari_results`, `forbidden_discards`, `ippatsu_cycle`, `nagashi_eligible`,
`missed_agari_riichi`, `pending_kan`, `pending_is_draw`, `pending_oya_won`,
`round_end_scores`, `riichi_pending_acceptance`, `double_riichi_declared`,
`player_event_counts`, `skip_mjai_logging`, `_check_midway_draws()`,
`_get_ura_markers_u8()`, `_get_waits()`, `_is_furiten()`.

**Present at runtime but missing from the `.pyi`:** `get_observation()`, `set_state()`,
`clone()`, `set_scores()`, `num_players`, `action_space_size`, `discard_from_hand`,
`discard_is_riichi`, `riichi_declaration_index`, `kita_tiles`, `win_results`,
`rinshan_draw_count`, `state`.

**Wrong signatures:**

| `.pyi`                                                            | Actual                                                                                          |
| ----------------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| `points(self) -> list[int]`, plus a `points: list[int]` attribute | `points(rule_name: str) -> list[float]`; no such attribute                                      |
| `reset(oya=None, honba=None, *args, **kwargs)`                    | `reset(oya=None, wall=None, round_wind=None, scores=None, honba=None, kyotaku=None, seed=None)` |
| `get_obs_py(player_id: int)`                                      | `get_obs_py(players: list[int] \| None = None)`                                                 |
| `riichi_stage: list[int]`                                         | `list[bool]`                                                                                    |
| `_get_ura_markers() -> list[int]`                                 | `list[str]`                                                                                     |

**Name collision.** `scores` is registered twice: as a method
(`#[pyo3(name = "scores")]`, `env.rs:401`) and as a property (`#[getter] get_scores`,
`env.rs:416`). Methods are installed into the type dict before getsets, and CPython's
`type_add_getset` does not overwrite existing entries, so the **method wins** and the
property is dead code — consistent with the test suite, which calls `env.scores()`. Same
applies to `set_scores`. The duplicate getter/setter pair is worth removing.
