from __future__ import annotations

from dagster import (
    DailyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    StaticPartitionsDefinition,
)

# 天鳳鳳凰卓ログの年別 tar アーカイブ（lake/bronze/landing/tenhou/tenhou-houou-{year}.tar）用
tenhou_year_partitions = StaticPartitionsDefinition([str(y) for y in range(2009, 2027)])

# 雀魂王座の間ログの年別 tar アーカイブ（lake/bronze/landing/mjsoul/majsoul-throne-{year}.tar）用
mjsoul_throne_year_partitions = StaticPartitionsDefinition([str(y) for y in range(2019, 2027)])

# 天鳳鳳凰卓ログは日付単位で Bronze に配置される。
# tar アーカイブの開始年（2009）に合わせて日別・月別パーティションを定義する。
daily_partitions = DailyPartitionsDefinition(start_date="2009-01-01")
monthly_partitions = MonthlyPartitionsDefinition(start_date="2009-01-01")
