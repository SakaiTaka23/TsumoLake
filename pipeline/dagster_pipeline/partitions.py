from __future__ import annotations

from dagster import DailyPartitionsDefinition, MonthlyPartitionsDefinition

# 天鳳鳳凰卓ログは日付単位で Bronze に配置される。
# 2026-01-01 を開始日として日別パーティションを定義する。
daily_partitions = DailyPartitionsDefinition(start_date="2026-01-01")
monthly_partitions = MonthlyPartitionsDefinition(start_date="2026-01-01")
