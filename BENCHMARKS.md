# Benchmarks

Before and after the performance work, measured together on one machine.

| | |
|---|---|
| Machine | Apple M2 Pro, 10 cores, Go 1.27.5, darwin/arm64 |
| Before | commit `26d52fd` |
| After | commit `bb638fa` plus the regression fixes of 2026-12-22 |
| Method | every benchmark run 3 times per side, alternating sides; the table shows the median |
| Comparison engine | SQLite through `github.com/mattn/go-sqlite3` (CGO), same run |
| Noise | the machine was not idle; treat time differences under about 10% as noise. Memory and allocation counts are stable |

## Summary

263 benchmarks exist on both sides (SQLite's own are not counted). A change over 10% counts as better or worse.

| Measure | Better | About the same | Worse |
|---|---:|---:|---:|
| Time per operation | 194 | 65 | 4 |
| Memory per operation | 190 | 72 | 1 |
| Allocations per operation | 226 | 36 | 1 |

## Worse than before

Everything where time grew more than 10%, memory more than 20% or allocations more than 10%.

| Benchmark | Time before | Time after | Time | Memory before → after | Allocs before → after |
|---|---:|---:|:---|---:|---:|
| ChangePKUpdateMovesRow | 1.6 ms | 2.15 ms | **1.34× worse** | 3.3 MiB → 1.3 MiB | 1,558 → 1,030 |
| columnar: Analytics/sum/rowstore | 7.63 ms | 9.61 ms | **1.26× worse** | 2.1 KiB → 1.7 KiB | 24 → 13 |
| lsm: PutBatch1000 | 739 µs | 885 µs | **1.2× worse** | 1007.2 KiB → 919.1 KiB | 8,593 → 2,166 |
| CoreColumnarSQL/sum/rf | 3.44 ms | 3.91 ms | **1.14× worse** | 1.9 KiB → 1.5 KiB | 24 → 13 |
| TraditionalInsertRelationship | 226 µs | 127 µs | 1.78× better | 62.7 KiB → 84.5 KiB | 93 → 107 |

## Largest improvements in time

| Benchmark | Time before | Time after | Time | Memory before → after | Allocs before → after |
|---|---:|---:|:---|---:|---:|
| shard: ShardGatherFallback/single | 432 ms | 696 µs | 620× better | 915.1 MiB → 374.6 KiB | 166,545 → 78 |
| SecSessionPointQuery | 5.22 ms | 9.99 µs | 523× better | 6.5 MiB → 6.3 KiB | 41,440 → 83 |
| EventsConsume1Worker | 579 ms | 1.74 ms | 332× better | 630.9 MiB → 1.5 MiB | 4,071,394 → 7,592 |
| EventsConsume4Workers | 643 ms | 1.96 ms | 329× better | 645.5 MiB → 1.9 MiB | 4,161,023 → 8,002 |
| ScaleSmallTx/rows=200000 | 20.3 ms | 151 µs | 135× better | 49.9 MiB → 195.9 KiB | 26,699 → 249 |
| LiveUpdateLatencyIncremental20k | 13.4 ms | 101 µs | 132× better | 24.4 MiB → 3.4 KiB | 80,672 → 37 |
| TemporalQueryAsOfPoint | 1.35 ms | 13.5 µs | 100× better | 1.1 MiB → 11.3 KiB | 11,821 → 80 |
| TemporalHistoryOfRow | 1.23 ms | 12.6 µs | 98× better | 1.7 MiB → 10.2 KiB | 23,756 → 87 |
| Scale/rows=100000/path_lookup/cqlite | 16 ms | 192 µs | 84× better | 11.5 MiB → 133.6 KiB | 200,408 → 1,837 |
| graph: Match/filter-count | 130 ms | 2.17 ms | 60× better | 102.3 MiB → 133.4 KiB | 1,877,707 → 36 |
| ScaleUpdateByPK/rows=200000 | 1.57 ms | 34.7 µs | 45× better | 10.7 MiB → 560 B | 83 → 8 |
| ScaleSmallTx/rows=20000 | 2.2 ms | 53.6 µs | 41× better | 5.2 MiB → 56.2 KiB | 2,795 → 98 |
| graph: Match/reach-1..3 | 62.7 ms | 1.59 ms | 40× better | 70.9 MiB → 1.4 MiB | 1,066,003 → 15,141 |
| Scale/rows=100000/multi_hop/cqlite | 28.9 ms | 826 µs | 35× better | 5.5 MiB → 474.1 KiB | 45,688 → 9,050 |
| shard: ShardGatherFallback/router | 527 ms | 16.3 ms | 32× better | 974.0 MiB → 9.3 MiB | 443,233 → 979 |
| Scale/rows=10000/multi_hop/cqlite | 2.92 ms | 91.6 µs | 32× better | 562.8 KiB → 61.6 KiB | 4,829 → 1,107 |
| SyncReplicate1000Changes | 34.7 ms | 1.28 ms | 27× better | 14.2 MiB → 1.7 MiB | 188,296 → 10,745 |
| SecSessionScan10k | 5.25 ms | 256 µs | 21× better | 6.5 MiB → 4.8 KiB | 41,463 → 45 |
| Scale/rows=10000/path_lookup/cqlite | 777 µs | 38.9 µs | 20× better | 243.9 KiB → 28.0 KiB | 2,232 → 379 |
| CacheWriteInvalidationOverhead | 676 µs | 33.9 µs | 20× better | 1.3 MiB → 2.1 KiB | 4,149 → 18 |
| Scale/rows=10000/group_where/cqlite | 4.23 ms | 230 µs | 18× better | 3.0 MiB → 93.8 KiB | 47,118 → 446 |
| Scale/rows=100000/group_where/cqlite | 43.6 ms | 2.39 ms | 18× better | 29.1 MiB → 815.3 KiB | 452,276 → 480 |
| SyncBidirectional500Each | 38.9 ms | 2.16 ms | 18× better | 17.7 MiB → 2.9 MiB | 230,842 → 18,575 |
| SyncCounterMerge500 | 23.5 ms | 1.35 ms | 17× better | 11.3 MiB → 1.7 MiB | 166,784 → 13,227 |
| CoreScriptThreeStatements | 569 µs | 41.4 µs | 14× better | 1.0 MiB → 10.5 KiB | 811 → 96 |

## Final: against SQLite, 1,000-row workload

| Operation | SQLite | cQlite before | cQlite after | cQlite after vs SQLite | Memory SQLite / cQlite | Allocs SQLite / cQlite |
|---|---:|---:|---:|:---|---:|---:|
| insert tx | 899 ns | 1.07 µs | 962 ns | 1.1× slower | 288 B / 839 B | 8 / 11 |
| insert autocommit | 34 µs | 30.1 µs | 29.9 µs | 1.1× faster | 255 B / 1022 B | 8 / 12 |
| insert batch | 101 µs | 116 µs | 96.6 µs | 1.1× faster | 25.8 KiB / 115.2 KiB | 920 / 824 |
| point lookup pk | 2.3 µs | 2.7 µs | 2.33 µs | about the same | 624 B / 1013 B | 22 / 8 |
| indexed lookup | 4.13 µs | 3.08 µs | 2.87 µs | 1.4× faster | 643 B / 1.2 KiB | 33 / 12 |
| range scan | 20.6 µs | 21.9 µs | 12.9 µs | 1.6× faster | 1.9 KiB / 3.7 KiB | 188 / 26 |
| full scan | 312 µs | 92.7 µs | 53.3 µs | 5.9× faster | 61.1 KiB / 55.4 KiB | 4,764 / 12 |
| update by pk | 34.7 µs | 28.6 µs | 29.3 µs | 1.2× faster | 133 B / 808 B | 5 / 6 |
| update by index | 33.8 µs | 9.34 µs | 8.13 µs | 4.2× faster | 152 B / 1.2 KiB | 7 / 21 |
| delete by pk | 6.29 µs | 7.12 µs | 6.49 µs | about the same | 135 B / 821 B | 5 / 7 |
| delete by index | 9.64 µs | 7.95 µs | 7.01 µs | 1.4× faster | 167 B / 877 B | 7 / 11 |
| join aggregate | 163 µs | 27.2 µs | 26 µs | 6.3× faster | 1.2 KiB / 4.6 KiB | 75 / 48 |
| reopen recovery | 365 µs | 181 µs | 177 µs | 2.1× faster | 2.8 KiB / 59.3 KiB | 66 / 226 |
| large payload | 59.8 µs | 88.1 µs | 58.9 µs | about the same | 303 B / 67.5 KiB | 8 / 17 |
| concurrent mixed | 4.3 µs | 4.33 µs | 3.97 µs | 1.1× faster | 642 B / 975 B | 19 / 8 |

## Final: same questions at 10,000 rows

| Question | SQLite | cQlite before | cQlite after | Sambandha before | Sambandha after | cQlite after vs SQLite |
|---|---:|---:|---:|---:|---:|:---|
| path lookup | 39.1 µs | 777 µs | 38.9 µs | 31.5 µs | 24.9 µs | about the same |
| group doctor | 756 µs | 350 µs | 371 µs | 196 µs | 175 µs | 2× faster |
| group drug avg | 741 µs | 258 µs | 275 µs | 154 µs | 135 µs | 2.7× faster |
| group where | 174 µs | 4.23 ms | 230 µs | 56.8 µs | 53.8 µs | 1.3× slower |
| sum all | 684 µs | 332 µs | 348 µs | 18.7 µs | 17.9 µs | 2× faster |
| having | 488 µs | 306 µs | 274 µs | 205 µs | 140 µs | 1.8× faster |
| multi hop | 33.5 µs | 2.92 ms | 91.6 µs | 2.77 µs | 2.38 µs | 2.7× slower |
| insert one | 8.31 µs | 11.5 µs | 9.82 µs | 10.7 µs | 7.7 µs | 1.2× slower |

## Final: same questions at 100,000 rows

| Question | SQLite | cQlite before | cQlite after | Sambandha before | Sambandha after | cQlite after vs SQLite |
|---|---:|---:|---:|---:|---:|:---|
| path lookup | 381 µs | 16 ms | 192 µs | 303 µs | 241 µs | 2× faster |
| group doctor | 20.5 ms | 2.93 ms | 2.98 ms | 768 µs | 799 µs | 6.9× faster |
| group drug avg | 6.5 ms | 2.32 ms | 2.39 ms | 958 µs | 1 ms | 2.7× faster |
| group where | 1.57 ms | 43.6 ms | 2.39 ms | 398 µs | 366 µs | 1.5× slower |
| sum all | 5.91 ms | 3.27 ms | 3.44 ms | 149 µs | 151 µs | 1.7× faster |
| having | 15.3 ms | 2.26 ms | 2.2 ms | 753 µs | 594 µs | 7× faster |
| multi hop | 331 µs | 28.9 ms | 826 µs | 8.15 µs | 7.79 µs | 2.5× slower |
| insert one | 9.12 µs | 14.5 µs | 10.9 µs | 11.1 µs | 8.37 µs | 1.2× slower |

## All results, before and after

### Core engine

| Benchmark | Time before | Time after | Time | Memory before → after | Allocs before → after |
|---|---:|---:|:---|---:|---:|
| CoreInsertAutocommit | 26.9 µs | 27.6 µs | same | 1.5 KiB → 870 B | 13 → 7 |
| CoreInsertBatch100InTx | 102 µs | 82.4 µs | 1.24× better | 62.2 KiB → 43.9 KiB | 351 → 345 |
| CoreSelectByPK | 2.42 µs | 2.17 µs | 1.12× better | 903 B → 935 B | 11 → 8 |
| CoreScanFilter10k | 930 µs | 555 µs | 1.68× better | 321.5 KiB → 321.5 KiB | 15 → 12 |
| CoreGroupBy10k | 4.09 ms | 2.12 ms | 1.92× better | 3.9 MiB → 82.8 KiB | 31,276 → 677 |
| CoreGroupByAlias10k | 4.68 ms | 2.35 ms | 2× better | 3.9 MiB → 13.2 KiB | 40,209 → 119 |
| CoreJoin1k | 1.07 ms | 276 µs | 3.88× better | 623.2 KiB → 194.3 KiB | 11,921 → 685 |
| CoreUpdateByPK | 135 µs | 27.3 µs | 4.94× better | 562.0 KiB → 764 B | 88 → 7 |
| CoreUpdateSubqueryWhere | 2.29 ms | 808 µs | 2.84× better | 2.4 MiB → 190.9 KiB | 39,187 → 2,036 |
| CoreUpsert | 42.6 µs | 36.5 µs | 1.17× better | 12.8 KiB → 11.6 KiB | 68 → 56 |
| CoreUpsertWithTrigger | 81.2 µs | 60.2 µs | 1.35× better | 19.3 KiB → 16.0 KiB | 108 → 96 |
| CoreScriptThreeStatements | 569 µs | 41.4 µs | 14× better | 1.0 MiB → 10.5 KiB | 811 → 96 |
| CoreFunctionCalls | 199 µs | 131 µs | 1.52× better | 210.1 KiB → 47.6 KiB | 3,188 → 776 |
| CoreTinyQuery | 3.06 µs | 2.66 µs | 1.15× better | 1.1 KiB → 1011 B | 22 → 11 |
| CoreRecursiveCTE1000 | 1.09 ms | 439 µs | 2.49× better | 1.5 MiB → 212.4 KiB | 23,813 → 4,813 |
| CoreTriggeredInsert | 345 µs | 54.6 µs | 6.31× better | 492.4 KiB → 7.9 KiB | 550 → 76 |
| CorePrepareAndRun | 2.4 µs | 2.16 µs | 1.11× better | 901 B → 933 B | 11 → 8 |
| CoreFTSMatch | 331 µs | 255 µs | 1.3× better | 413.3 KiB → 342.5 KiB | 4,734 → 1,272 |
| CoreGeoContains | 3.95 µs | 2.98 µs | 1.33× better | 1.7 KiB → 1.1 KiB | 23 → 12 |
| CoreGeoDistanceToPolygon | 4.96 µs | 3.95 µs | 1.26× better | 1.8 KiB → 1.2 KiB | 27 → 14 |
| CoreFileCommit | 29.9 µs | 27.6 µs | 1.08× better | 1.7 KiB → 1.0 KiB | 14 → 8 |
| CoreJoinPointFilter | 21.9 µs | 11.5 µs | 1.89× better | 13.1 KiB → 7.1 KiB | 200 → 103 |
| CoreColumnarSQL/sum/cf | 3.26 ms | 1.44 ms | 2.27× better | 8.2 MiB → 236.3 KiB | 416,979 → 104 |
| CoreColumnarSQL/sum/rf | 3.44 ms | 3.91 ms | **1.14× worse** | 1.9 KiB → 1.5 KiB | 24 → 13 |
| CoreColumnarSQL/group-by/cf | 2.28 ms | 1.64 ms | 1.39× better | 6.7 MiB → 237.1 KiB | 117,427 → 123 |
| CoreColumnarSQL/group-by/rf | 175 ms | 63.8 ms | 2.75× better | 137.9 MiB → 15.6 KiB | 900,186 → 87 |
| CoreColumnarSQL/range/cf | 1.33 ms | 984 µs | 1.35× better | 934.8 KiB → 236.0 KiB | 17,598 → 107 |
| CoreColumnarSQL/range/rf | 87.7 ms | 31.4 ms | 2.79× better | 77.8 MiB → 9.1 KiB | 2,000,062 → 57 |

### Application features

| Benchmark | Time before | Time after | Time | Memory before → after | Allocs before → after |
|---|---:|---:|:---|---:|---:|
| LogInsertWithoutLog | 44.1 µs | 36.4 µs | 1.21× better | 7.8 KiB → 5.6 KiB | 61 → 55 |
| LogInsertWithLog | 126 µs | 67 µs | 1.88× better | 35.1 KiB → 17.2 KiB | 175 → 169 |
| LogUpdateWithLog | 174 µs | 68.5 µs | 2.55× better | 333.8 KiB → 37.0 KiB | 241 → 214 |
| LogReadLog1000 | 1.16 ms | 252 µs | 4.62× better | 1.5 MiB → 540.9 KiB | 20,522 → 3,506 |
| LogConsumeThroughput | 2.97 ms | 868 µs | 3.42× better | 3.5 MiB → 1.5 MiB | 42,102 → 7,939 |
| EventsEmit | 80 µs | 45 µs | 1.78× better | 22.4 KiB → 17.9 KiB | 107 → 99 |
| EventsOutboxInTx | 358 µs | 48.9 µs | 7.33× better | 448.0 KiB → 29.6 KiB | 2,257 → 150 |
| EventsPollAck | 1.03 ms | 270 µs | 3.81× better | 995.7 KiB → 217.4 KiB | 6,128 → 268 |
| EventsConsume1Worker | 579 ms | 1.74 ms | 332× better | 630.9 MiB → 1.5 MiB | 4,071,394 → 7,592 |
| EventsConsume4Workers | 643 ms | 1.96 ms | 329× better | 645.5 MiB → 1.9 MiB | 4,161,023 → 8,002 |
| WorkflowThreeSteps | 304 µs | 230 µs | 1.32× better | 190.3 KiB → 119.6 KiB | 779 → 548 |
| JobsRunDue | 125 µs | 94.6 µs | 1.33× better | 32.5 KiB → 22.3 KiB | 223 → 198 |
| SecRawPointQuery | 2.57 µs | 2.35 µs | 1.09× better | 903 B → 935 B | 11 → 8 |
| SecSessionPointQuery | 5.22 ms | 9.99 µs | 523× better | 6.5 MiB → 6.3 KiB | 41,440 → 83 |
| SecRawScan10k | 352 µs | 252 µs | 1.4× better | 1.4 KiB → 1.4 KiB | 20 → 17 |
| SecSessionScan10k | 5.25 ms | 256 µs | 21× better | 6.5 MiB → 4.8 KiB | 41,463 → 45 |
| SecRawUpdate | 44.2 µs | 35.5 µs | 1.24× better | 7.7 KiB → 5.2 KiB | 63 → 51 |
| SecSessionUpdateVerified | 2.67 ms | 883 µs | 3.02× better | 4.3 MiB → 625.9 KiB | 16,965 → 415 |
| SecEnforceGuardOverhead | 5.62 µs | 4.91 µs | 1.14× better | 3.7 KiB → 2.5 KiB | 41 → 28 |
| SecEnforceOffBaseline | 3.82 µs | 3.44 µs | 1.11× better | 1.3 KiB → 1.3 KiB | 21 → 18 |
| TemporalUpdateWithoutHistory | 76.4 µs | 29 µs | 2.63× better | 288.7 KiB → 737 B | 84 → 7 |
| TemporalUpdateWithHistory | 258 µs | 121 µs | 2.13× better | 976.8 KiB → 59.6 KiB | 189 → 172 |
| TemporalQueryAsOfPoint | 1.35 ms | 13.5 µs | 100× better | 1.1 MiB → 11.3 KiB | 11,821 → 80 |
| TemporalQueryAsOfAggregate | 1.33 ms | 738 µs | 1.8× better | 1.1 MiB → 14.1 KiB | 11,846 → 83 |
| TemporalHistoryOfRow | 1.23 ms | 12.6 µs | 98× better | 1.7 MiB → 10.2 KiB | 23,756 → 87 |
| BranchCreateHardlink1k | 29.1 ms | 21.9 ms | 1.33× better | 623.3 KiB → 451.7 KiB | 2,279 → 1,963 |
| BranchCreateHardlink10k | 28.3 ms | 23.3 ms | 1.21× better | 3.5 MiB → 2.2 MiB | 12,581 → 11,057 |
| BranchCreateHardlink20k | 30.9 ms | 22.9 ms | 1.35× better | 6.9 MiB → 4.3 MiB | 24,015 → 21,172 |
| BranchCreateBackupRestore1k | 27.2 ms | 26.1 ms | same | 601.7 KiB → 601.5 KiB | 651 → 634 |
| BranchCreateBackupRestore10k | 34.4 ms | 35 ms | same | 745.9 KiB → 745.5 KiB | 1,578 → 1,561 |
| BranchCreateBackupRestore20k | 40.5 ms | 42.8 ms | **1.06× worse** | 806.4 KiB → 805.6 KiB | 2,547 → 2,532 |
| BranchDiffAndMerge | 56.6 ms | 18.2 ms | 3.11× better | 29.0 MiB → 5.9 MiB | 637,954 → 7,824 |
| ViewFullRecomputeGroupBy | 4.5 ms | 2.47 ms | 1.82× better | 4.2 MiB → 237.7 KiB | 34,294 → 2,477 |
| ViewMatViewRefreshOneRowChanged | 5.27 ms | 2.3 ms | 2.29× better | 5.5 MiB → 199.6 KiB | 38,165 → 1,551 |
| ViewAggregateIncrementalApply | 1.15 ms | 240 µs | 4.81× better | 1.9 MiB → 240.8 KiB | 5,595 → 559 |
| SyncReplicate1000Changes | 34.7 ms | 1.28 ms | 27× better | 14.2 MiB → 1.7 MiB | 188,296 → 10,745 |
| SyncBidirectional500Each | 38.9 ms | 2.16 ms | 18× better | 17.7 MiB → 2.9 MiB | 230,842 → 18,575 |
| SyncCounterMerge500 | 23.5 ms | 1.35 ms | 17× better | 11.3 MiB → 1.7 MiB | 166,784 → 13,227 |
| LiveSnapshot10k | 3.99 ms | 1.87 ms | 2.13× better | 6.1 MiB → 4.6 MiB | 50,183 → 20,081 |
| LiveUpdateLatencyIncremental20k | 13.4 ms | 101 µs | 132× better | 24.4 MiB → 3.4 KiB | 80,672 → 37 |
| LiveUpdateLatencyRerun2k | 5.01 ms | 1.01 ms | 4.94× better | 5.8 MiB → 1020.3 KiB | 53,967 → 2,178 |
| AdvisorStatsOff | 2.57 µs | 2.27 µs | 1.13× better | 901 B → 933 B | 11 → 8 |
| AdvisorStatsOn | 2.62 µs | 2.34 µs | 1.12× better | 901 B → 933 B | 11 → 8 |
| AdvisorRecommend500Shapes | 384 µs | 29.7 µs | 13× better | 538.0 KiB → 16.6 KiB | 4,030 → 22 |
| CacheUncachedAggregate10k | 3.67 ms | 1.69 ms | 2.17× better | 3.9 MiB → 73.7 KiB | 31,070 → 575 |
| CacheHitAggregate10k | 2.84 µs | 1.52 µs | 1.87× better | 5.9 KiB → 6.1 KiB | 104 → 4 |
| CacheWriteInvalidationOverhead | 676 µs | 33.9 µs | 20× better | 1.3 MiB → 2.1 KiB | 4,149 → 18 |
| AutoIndexPass | 107 µs | 106 µs | same | 72.0 KiB → 32.8 KiB | 507 → 353 |
| SearchTextScan5k | 4.43 ms | 1.84 ms | 2.41× better | 3.7 MiB → 204.6 KiB | 50,057 → 42 |
| SearchSimilarity32dScan5k | 20.4 ms | 16.7 ms | 1.22× better | 12.0 MiB → 206.9 KiB | 69,470 → 43 |
| SearchHybridTop10of5k | 29.8 ms | 18 ms | 1.65× better | 15.4 MiB → 52.6 KiB | 149,484 → 77 |
| SearchFuzzyScan5k | 19.4 ms | 3.31 ms | 5.88× better | 10.9 MiB → 260.6 KiB | 135,063 → 54 |
| SearchTimeBucketGroup5k | 2.83 ms | 1.75 ms | 1.62× better | 2.5 MiB → 464.8 KiB | 51,347 → 15,685 |
| KVPutGet | 270 µs | 175 µs | 1.54× better | 300.2 KiB → 36.1 KiB | 2,195 → 597 |
| UpdateVersioned | 44.1 µs | 39.1 µs | 1.13× better | 9.0 KiB → 6.6 KiB | 93 → 76 |
| ImportCSV10k | 24.1 ms | 5.31 ms | 4.55× better | 26.9 MiB → 6.6 MiB | 204,136 → 1,779 |
| ExportCSV10k | 1.53 ms | 882 µs | 1.74× better | 2.2 MiB → 668.9 KiB | 38,923 → 23 |
| ChangeAmbiguityCheckJoin | 285 µs | 53.3 µs | 5.34× better | 234.3 KiB → 43.4 KiB | 3,202 → 292 |
| ChangeLazyRecursiveLimit | 409 µs | 124 µs | 3.29× better | 643.7 KiB → 77.3 KiB | 8,991 → 1,486 |
| ChangeScriptWithParams | 59.9 µs | 33.8 µs | 1.77× better | 301.2 KiB → 8.1 KiB | 70 → 75 |
| ChangePKUpdateMovesRow | 1.6 ms | 2.15 ms | **1.34× worse** | 3.3 MiB → 1.3 MiB | 1,558 → 1,030 |

### Cost against table size

| Benchmark | Time before | Time after | Time | Memory before → after | Allocs before → after |
|---|---:|---:|:---|---:|---:|
| ScaleUpdateByPK/rows=1000 | 96.6 µs | 44.9 µs | 2.15× better | 67.0 KiB → 560 B | 80 → 8 |
| ScaleUpdateByPK/rows=20000 | 215 µs | 32.7 µs | 6.55× better | 1.1 MiB → 560 B | 84 → 8 |
| ScaleUpdateByPK/rows=200000 | 1.57 ms | 34.7 µs | 45× better | 10.7 MiB → 560 B | 83 → 8 |
| ScaleIncrementByPK/rows=1000 | 30.9 µs | 30.7 µs | same | 941 B → 528 B | 11 → 6 |
| ScaleIncrementByPK/rows=20000 | 29.4 µs | 28.7 µs | same | 940 B → 528 B | 11 → 6 |
| ScaleIncrementByPK/rows=200000 | 35.5 µs | 34 µs | same | 940 B → 528 B | 11 → 6 |
| ScaleInsertAutocommit/rows=1000 | 33 µs | 31 µs | 1.06× better | 2.0 KiB → 1.1 KiB | 17 → 12 |
| ScaleInsertAutocommit/rows=20000 | 32.5 µs | 31.1 µs | same | 8.5 KiB → 1008 B | 17 → 12 |
| ScaleInsertAutocommit/rows=200000 | 35.3 µs | 37 µs | same | 70.0 KiB → 1.1 KiB | 17 → 12 |
| ScalePointRead/rows=1000 | 2.88 µs | 2.38 µs | 1.21× better | 896 B → 928 B | 11 → 8 |
| ScalePointRead/rows=20000 | 2.93 µs | 2.31 µs | 1.27× better | 896 B → 928 B | 11 → 8 |
| ScalePointRead/rows=200000 | 2.78 µs | 2.35 µs | 1.18× better | 896 B → 928 B | 11 → 8 |
| ScaleFilteredScan/rows=1000 | 386 µs | 230 µs | 1.68× better | 363.9 KiB → 9.2 KiB | 4,062 → 49 |
| ScaleFilteredScan/rows=20000 | 7.07 ms | 4.39 ms | 1.61× better | 7.1 MiB → 36.4 KiB | 80,612 → 51 |
| ScaleFilteredScan/rows=200000 | 72.1 ms | 44.5 ms | 1.62× better | 71.2 MiB → 260.4 KiB | 807,448 → 54 |
| ScaleGroupBy/rows=1000 | 476 µs | 292 µs | 1.63× better | 428.3 KiB → 83.3 KiB | 3,965 → 677 |
| ScaleGroupBy/rows=20000 | 8.48 ms | 4.73 ms | 1.79× better | 7.9 MiB → 83.2 KiB | 61,379 → 677 |
| ScaleGroupBy/rows=200000 | 99.1 ms | 47.2 ms | 2.1× better | 80.5 MiB → 84.0 KiB | 601,889 → 777 |
| ScaleCountFiltered/rows=1000 | 43.2 µs | 31.1 µs | 1.39× better | 1.2 KiB → 1.2 KiB | 19 → 16 |
| ScaleCountFiltered/rows=20000 | 698 µs | 495 µs | 1.41× better | 1.2 KiB → 1.2 KiB | 19 → 16 |
| ScaleCountFiltered/rows=200000 | 6.95 ms | 4.9 ms | 1.42× better | 1.2 KiB → 1.2 KiB | 20 → 17 |
| ScaleLoadIndexed/rows=1000 | 41.3 ms | 34.1 ms | 1.21× better | 2.0 MiB → 1.7 MiB | 9,888 → 6,729 |
| ScaleLoadIndexed/rows=20000 | 63.6 ms | 55.7 ms | 1.14× better | 32.8 MiB → 29.4 MiB | 183,651 → 121,161 |
| ScaleLoadIndexed/rows=100000 | 199 ms | 163 ms | 1.22× better | 166.0 MiB → 147.6 MiB | 914,829 → 602,467 |
| ScaleTopN/rows=1000 | 1.89 ms | 347 µs | 5.46× better | 838.0 KiB → 6.8 KiB | 5,059 → 63 |
| ScaleTopN/rows=20000 | 37.2 ms | 6.58 ms | 5.65× better | 17.7 MiB → 6.8 KiB | 100,081 → 63 |
| ScaleTopN/rows=200000 | 389 ms | 65.9 ms | 5.91× better | 181.6 MiB → 6.8 KiB | 1,000,101 → 63 |
| ScaleSmallTx/rows=1000 | 223 µs | 47.3 µs | 4.7× better | 452.8 KiB → 39.5 KiB | 267 → 78 |
| ScaleSmallTx/rows=20000 | 2.2 ms | 53.6 µs | 41× better | 5.2 MiB → 56.2 KiB | 2,795 → 98 |
| ScaleSmallTx/rows=200000 | 20.3 ms | 151 µs | 135× better | 49.9 MiB → 195.9 KiB | 26,699 → 249 |

### Sub-packages

| Benchmark | Time before | Time after | Time | Memory before → after | Allocs before → after |
|---|---:|---:|:---|---:|---:|
| cluster: ClusterExecSingleNode | 177 µs | 56.2 µs | 3.14× better | 326.8 KiB → 23.4 KiB | 373 → 185 |
| cluster: ClusterExec3NodesMemoryLog | 244 µs | 88.4 µs | 2.76× better | 865.8 KiB → 70.3 KiB | 1,019 → 550 |
| cluster: ClusterExec3NodesDurableLog | 516 µs | 203 µs | 2.55× better | 1.4 MiB → 108.5 KiB | 1,442 → 806 |
| cluster: ClusterExec5NodesMemoryLog | 325 µs | 136 µs | 2.39× better | 1.3 MiB → 116.2 KiB | 1,611 → 914 |
| cluster: ClusterLinearizableRead | 129 µs | 129 µs | same | 1.8 KiB → 1.9 KiB | 22 → 19 |
| cluster: ClusterStaleRead | 2.55 µs | 2.43 µs | same | 1.1 KiB → 1.1 KiB | 11 → 8 |
| shard: ShardPointRead/router | 5.78 µs | 4.92 µs | 1.18× better | 12.1 KiB → 11.5 KiB | 49 → 25 |
| shard: ShardPointRead/single | 2.54 µs | 2.25 µs | 1.13× better | 928 B → 912 B | 10 → 7 |
| shard: ShardPointJoin/router | 312 µs | 219 µs | 1.42× better | 68.6 KiB → 65.4 KiB | 281 → 213 |
| shard: ShardPointJoin/single | 1.16 ms | 802 µs | 1.44× better | 173.8 KiB → 172.4 KiB | 209 → 185 |
| shard: ShardScatterOrderLimit/router | 10.4 ms | 1.2 ms | 8.63× better | 10.5 MiB → 48.6 KiB | 60,458 → 345 |
| shard: ShardScatterOrderLimit/single | 40.2 ms | 4.31 ms | 9.31× better | 10.9 MiB → 9.0 KiB | 60,083 → 78 |
| shard: ShardAggregateGroupBy/router | 3.33 ms | 1.73 ms | 1.93× better | 8.1 MiB → 112.3 KiB | 60,765 → 564 |
| shard: ShardAggregateGroupBy/single | 8.7 ms | 5.23 ms | 1.66× better | 8.2 MiB → 17.2 KiB | 60,151 → 106 |
| shard: ShardColocatedJoinAggregate/router | 6.6 ms | 628 µs | 11× better | 19.9 MiB → 1.1 MiB | 307,663 → 16,573 |
| shard: ShardColocatedJoinAggregate/single | 18.6 ms | 2.04 ms | 9.11× better | 20.2 MiB → 1.1 MiB | 307,048 → 16,146 |
| shard: ShardGatherFallback/router | 527 ms | 16.3 ms | 32× better | 974.0 MiB → 9.3 MiB | 443,233 → 979 |
| shard: ShardGatherFallback/single | 432 ms | 696 µs | 620× better | 915.1 MiB → 374.6 KiB | 166,545 → 78 |
| shard: ShardAggregateScaling/shards=1 | 75.1 ms | 32.6 ms | 2.3× better | 40.6 MiB → 22.8 KiB | 488,865 → 96 |
| shard: ShardAggregateScaling/shards=2 | 39.9 ms | 16.5 ms | 2.42× better | 40.9 MiB → 37.0 KiB | 489,083 → 238 |
| shard: ShardAggregateScaling/shards=4 | 22.2 ms | 8.48 ms | 2.62× better | 39.8 MiB → 62.6 KiB | 489,346 → 418 |
| shard: ShardAggregateScaling/shards=8 | 17.1 ms | 6.88 ms | 2.48× better | 39.3 MiB → 113.3 KiB | 489,841 → 779 |
| shard: ShardPointWrite/router | 681 µs | 225 µs | 3.02× better | 915.0 KiB → 56.4 KiB | 9,116 → 976 |
| shard: ShardPointWrite/single | 2.26 ms | 665 µs | 3.4× better | 2.8 MiB → 59.7 KiB | 35,070 → 2,418 |
| shard: ShardTwoShardTransaction/two-phase | 2.64 ms | 806 µs | 3.27× better | 5.5 MiB → 564.7 KiB | 38,371 → 3,586 |
| shard: ShardTwoShardTransaction/one-shard | 1.17 ms | 381 µs | 3.06× better | 1.5 MiB → 72.5 KiB | 17,698 → 1,066 |
| shard: ShardBulkInsert/shards=1 | 1.53 ms | 537 µs | 2.85× better | 2.3 MiB → 251.7 KiB | 3,219 → 1,780 |
| shard: ShardBulkInsert/shards=4 | 2.72 ms | 1.02 ms | 2.67× better | 6.8 MiB → 1.4 MiB | 11,304 → 7,469 |
| graph: Match/neighbours-by-id | 59.8 µs | 24.7 µs | 2.43× better | 44.5 KiB → 16.1 KiB | 633 → 244 |
| graph: Match/two-hop-by-id | 346 µs | 51.5 µs | 6.72× better | 296.3 KiB → 36.7 KiB | 5,369 → 450 |
| graph: Match/reach-1..3 | 62.7 ms | 1.59 ms | 40× better | 70.9 MiB → 1.4 MiB | 1,066,003 → 15,141 |
| graph: Match/filter-count | 130 ms | 2.17 ms | 60× better | 102.3 MiB → 133.4 KiB | 1,877,707 → 36 |
| graph: Match/shortest-path | 11.8 ms | 11.7 ms | same | 6.9 MiB → 4.3 MiB | 97,857 → 45,986 |
| lsm: PutSequential | 2.96 µs | 2.68 µs | 1.11× better | 719 B → 774 B | 10 → 6 |
| lsm: PutRandom | 3.24 µs | 3.05 µs | 1.06× better | 711 B → 767 B | 10 → 6 |
| lsm: PutBatch1000 | 739 µs | 885 µs | **1.2× worse** | 1007.2 KiB → 919.1 KiB | 8,593 → 2,166 |
| lsm: GetHit | 6.35 µs | 1.02 µs | 6.22× better | 18.1 KiB → 1.2 KiB | 141 → 4 |
| lsm: GetMiss | 275 ns | 194 ns | 1.41× better | 328 B → 200 B | 7 → 3 |
| lsm: Scan1000 | 153 µs | 38.4 µs | 3.97× better | 382.5 KiB → 91.2 KiB | 5,295 → 27 |
| columnar: Analytics/sum/columnar | 4.24 ms | 1.03 ms | 4.11× better | 18.8 MiB → 5.0 KiB | 958,947 → 22 |
| columnar: Analytics/sum/rowstore | 7.63 ms | 9.61 ms | **1.26× worse** | 2.1 KiB → 1.7 KiB | 24 → 13 |
| columnar: Analytics/filter-sum/columnar | 1.5 ms | 625 µs | 2.41× better | 16.4 MiB → 4.7 KiB | 53,975 → 21 |
| columnar: Analytics/filter-sum/rowstore | 33.6 ms | 22.3 ms | 1.5× better | 3.8 KiB → 2.6 KiB | 32 → 19 |
| columnar: Analytics/group-by-text/columnar | 1.92 ms | 1.66 ms | 1.16× better | 7.4 MiB → 5.2 KiB | 460,300 → 37 |
| columnar: Analytics/group-by-text/rowstore | 255 ms | 135 ms | 1.89× better | 211.9 MiB → 19.3 KiB | 1,500,289 → 98 |
| columnar: Analytics/group-by-two/columnar | 20.5 ms | 2.45 ms | 8.37× better | 55.5 MiB → 34.2 KiB | 2,812,396 → 176 |
| columnar: Analytics/group-by-two/rowstore | 468 ms | 152 ms | 3.08× better | 393.2 MiB → 72.7 KiB | 4,001,730 → 545 |
| columnar: Analytics/range-prune/columnar | 178 µs | 121 µs | 1.48× better | 375.0 KiB → 4.6 KiB | 2,020 → 22 |
| columnar: Analytics/range-prune/rowstore | 236 ms | 104 ms | 2.26× better | 194.6 MiB → 16.8 KiB | 5,000,081 → 61 |
| columnar: Append | 1.64 ms | 1 ms | 1.64× better | 3.0 MiB → 363.5 KiB | 47,368 → 54 |
| server/httpapi: HTTPQueryPoint | 59.1 µs | 57.1 µs | same | 10.9 KiB → 10.5 KiB | 144 → 129 |
| server/httpapi: HTTPQueryPointViaSession | 151 µs | 67 µs | 2.25× better | 101.4 KiB → 17.1 KiB | 756 → 179 |
| server/httpapi: HTTPEventsEmit | 128 µs | 94.8 µs | 1.36× better | 35.9 KiB → 31.4 KiB | 233 → 225 |
| server/httpapi: HTTPEventsPollAck | 1.78 ms | 397 µs | 4.49× better | 1.6 MiB → 258.3 KiB | 9,716 → 526 |
| server/httpapi: HTTPSyncPush100Entries | 6.44 ms | 3.87 ms | 1.66× better | 4.2 MiB → 1.1 MiB | 33,468 → 14,192 |
| server/httpapi: HTTPAsOf | 336 µs | 68.6 µs | 4.9× better | 255.4 KiB → 21.1 KiB | 2,634 → 195 |
| internal/geo: GeoParsePolygon | 1.27 µs | 1.28 µs | same | 720 B → 720 B | 9 → 9 |
| internal/geo: GeoContainsPolygon | 26 ns | 26 ns | same | 0 B → 0 B | 0 → 0 |
| internal/geo: GeoDistanceOutsidePolygon | 1.28 µs | 1.27 µs | same | 0 B → 0 B | 0 → 0 |
| internal/geo: GeoDistanceLargeRing | 190 µs | 188 µs | same | 0 B → 0 B | 0 → 0 |
| internal/geo: GeoDistanceNearPole | 11.6 µs | 11.5 µs | same | 0 B → 0 B | 0 → 0 |
| internal/geo: GeoAntimeridianParse | 1.58 µs | 1.58 µs | same | 1.6 KiB → 1.6 KiB | 24 → 24 |
| internal/geo: GeoAntimeridianContains | 10 ns | 10 ns | same | 0 B → 0 B | 0 → 0 |
| internal/geo: ContainsBigRing/slab | 28 ns | 28 ns | same | 0 B → 0 B | 0 → 0 |
| internal/geo: ContainsBigRing/naive | 66.7 µs | 66.9 µs | same | 0 B → 0 B | 0 → 0 |
| internal/btree: Delete100k | 23.5 ms | 22 ms | 1.07× better | 0 B → 0 B | 0 → 0 |

### Sambandha package

| Benchmark | Time before | Time after | Time | Memory before → after | Allocs before → after |
|---|---:|---:|:---|---:|---:|
| SambandhaSumAll | 23.3 µs | 22.8 µs | same | 10.0 KiB → 9.7 KiB | 70 → 57 |
| TraditionalSumAll | 323 µs | 332 µs | same | 2.1 KiB → 1.9 KiB | 19 → 16 |
| SambandhaGroupWhere | 54.8 µs | 50.3 µs | 1.09× better | 98.6 KiB → 105.8 KiB | 260 → 158 |
| TraditionalGroupWhere | 3.95 ms | 511 µs | 7.73× better | 2.3 MiB → 57.7 KiB | 43,020 → 328 |
| SambandhaGroupDrug | 126 µs | 120 µs | same | 51.5 KiB → 56.4 KiB | 867 → 350 |
| TraditionalGroupDrug | 296 µs | 295 µs | same | 14.0 KiB → 13.7 KiB | 141 → 138 |
| SambandhaGroupHaving | 175 µs | 113 µs | 1.55× better | 359.9 KiB → 135.6 KiB | 2,872 → 454 |
| TraditionalGroupHaving | 284 µs | 292 µs | same | 277.0 KiB → 276.4 KiB | 263 → 60 |
| TraditionalJoinQuery | 213 µs | 30.8 µs | 6.93× better | 143.2 KiB → 21.4 KiB | 1,973 → 206 |
| SambandhaPathQuery | 22.8 µs | 16.4 µs | 1.39× better | 39.4 KiB → 24.9 KiB | 326 → 212 |
| TraditionalJoinAggregate | 370 µs | 378 µs | same | 281.0 KiB → 280.8 KiB | 260 → 257 |
| SambandhaAggregate | 141 µs | 130 µs | 1.09× better | 163.3 KiB → 143.0 KiB | 1,671 → 849 |
| TraditionalMultiHopJoin | 1.88 ms | 773 µs | 2.43× better | 404.7 KiB → 29.3 KiB | 4,329 → 248 |
| SambandhaMultiHop | 17 µs | 7.17 µs | 2.37× better | 12.6 KiB → 11.2 KiB | 146 → 64 |
| TraditionalInsertRelationship | 226 µs | 127 µs | 1.78× better | 62.7 KiB → 84.5 KiB | 93 → 107 |
| SambandhaInsertRelationship | 7.85 µs | 5.44 µs | 1.44× better | 5.6 KiB → 5.1 KiB | 94 → 63 |
| PathQuery | 1.91 µs | 1.5 µs | 1.28× better | 2.0 KiB → 1.7 KiB | 50 → 46 |

### SQLite comparison suite

| Benchmark | Time before | Time after | Time | Memory before → after | Allocs before → after |
|---|---:|---:|:---|---:|---:|
| SQLiteComparison/custom/insert_tx | 1.07 µs | 962 ns | 1.11× better | 982 B → 839 B | 11 → 11 |
| SQLiteComparison/custom/insert_autocommit | 30.1 µs | 29.9 µs | same | 1.6 KiB → 1022 B | 17 → 12 |
| SQLiteComparison/custom/insert_batch | 116 µs | 96.6 µs | 1.2× better | 124.0 KiB → 115.2 KiB | 840 → 824 |
| SQLiteComparison/custom/point_lookup_pk | 2.7 µs | 2.33 µs | 1.16× better | 1.0 KiB → 1013 B | 11 → 8 |
| SQLiteComparison/custom/indexed_lookup | 3.08 µs | 2.87 µs | 1.07× better | 1.3 KiB → 1.2 KiB | 15 → 12 |
| SQLiteComparison/custom/range_scan | 21.9 µs | 12.9 µs | 1.69× better | 3.7 KiB → 3.7 KiB | 29 → 26 |
| SQLiteComparison/custom/full_scan | 92.7 µs | 53.3 µs | 1.74× better | 55.5 KiB → 55.4 KiB | 15 → 12 |
| SQLiteComparison/custom/update_by_pk | 28.6 µs | 29.3 µs | same | 1.0 KiB → 808 B | 11 → 6 |
| SQLiteComparison/custom/update_by_index | 9.34 µs | 8.13 µs | 1.15× better | 1.5 KiB → 1.2 KiB | 24 → 21 |
| SQLiteComparison/custom/delete_by_pk | 7.12 µs | 6.49 µs | 1.1× better | 1.1 KiB → 821 B | 12 → 7 |
| SQLiteComparison/custom/delete_by_index | 7.95 µs | 7.01 µs | 1.13× better | 1.4 KiB → 877 B | 19 → 11 |
| SQLiteComparison/custom/join_aggregate | 27.2 µs | 26 µs | same | 4.9 KiB → 4.6 KiB | 51 → 48 |
| SQLiteComparison/custom/reopen_recovery | 181 µs | 177 µs | same | 59.8 KiB → 59.3 KiB | 245 → 226 |
| SQLiteComparison/custom/large_payload | 88.1 µs | 58.9 µs | 1.5× better | 148.6 KiB → 67.5 KiB | 35 → 17 |
| SQLiteComparison/custom/concurrent_mixed | 4.33 µs | 3.97 µs | 1.09× better | 1005 B → 975 B | 11 → 8 |
| SQLiteFTSMatch/custom | 6.36 µs | 6.26 µs | same | 4.1 KiB → 3.8 KiB | 70 → 64 |
| SQLiteThroughputComparison/custom_fast/insert_autocommit | 7.7 µs | 7.04 µs | 1.09× better | 1.7 KiB → 1.0 KiB | 17 → 12 |
| SQLiteThroughputComparison/custom_fast/update_by_pk | 7.16 µs | 6.63 µs | 1.08× better | 1.0 KiB → 834 B | 11 → 6 |
| SQLiteConcurrentFull/custom | 6.95 µs | 6.02 µs | 1.15× better | 1.6 KiB → 1.5 KiB | 25 → 22 |
| SQLiteSyncNormalComparison/custom/insert_autocommit | 7.88 µs | 6.88 µs | 1.14× better | 1.7 KiB → 1.0 KiB | 17 → 12 |
| SQLitePreparedFullInsert/custom | 31 µs | 32.7 µs | **1.06× worse** | 2.0 KiB → 1.3 KiB | 19 → 14 |
| SambandhaPathQueryVsSQLite | 22.3 µs | 16.1 µs | 1.39× better | 39.4 KiB → 24.9 KiB | 326 → 212 |
| SambandhaAggregateVsSQLite | 139 µs | 126 µs | 1.1× better | 156.9 KiB → 136.6 KiB | 1,663 → 841 |
| SambandhaMultiHopVsSQLite | 2.6 µs | 2.25 µs | 1.15× better | 3.6 KiB → 3.5 KiB | 47 → 45 |
| SambandhaInsertRelationshipVsSQLite | 7.49 µs | 5.44 µs | 1.38× better | 5.4 KiB → 4.9 KiB | 91 → 60 |

### Sambandha against SQLite

| Benchmark | Time before | Time after | Time | Memory before → after | Allocs before → after |
|---|---:|---:|:---|---:|---:|
| SambandhaPathQueryVsSQLite | 21 µs | 14.2 µs | 1.47× better | 39.4 KiB → 24.9 KiB | 326 → 212 |
| SambandhaAggregateVsSQLite | 153 µs | 137 µs | 1.11× better | 164.6 KiB → 144.3 KiB | 1,694 → 872 |
| SambandhaMultiHopVsSQLite | 49.5 µs | 16.4 µs | 3.02× better | 18.5 KiB → 14.3 KiB | 378 → 110 |
| SambandhaInsertRelationshipVsSQLite | 7.39 µs | 5.29 µs | 1.4× better | 5.4 KiB → 4.9 KiB | 91 → 60 |

### Same questions at 10k and 100k rows

| Benchmark | Time before | Time after | Time | Memory before → after | Allocs before → after |
|---|---:|---:|:---|---:|---:|
| Scale/rows=10000/path_lookup/sambandha | 31.5 µs | 24.9 µs | 1.26× better | 45.1 KiB → 30.6 KiB | 485 → 371 |
| Scale/rows=10000/path_lookup/cqlite | 777 µs | 38.9 µs | 20× better | 243.9 KiB → 28.0 KiB | 2,232 → 379 |
| Scale/rows=10000/group_doctor/sambandha | 196 µs | 175 µs | 1.12× better | 196.8 KiB → 174.4 KiB | 2,952 → 1,848 |
| Scale/rows=10000/group_doctor/cqlite | 350 µs | 371 µs | **1.06× worse** | 309.8 KiB → 309.6 KiB | 1,072 → 1,069 |
| Scale/rows=10000/group_drug_avg/sambandha | 154 µs | 135 µs | 1.14× better | 69.8 KiB → 60.4 KiB | 1,700 → 647 |
| Scale/rows=10000/group_drug_avg/cqlite | 258 µs | 275 µs | **1.06× worse** | 21.7 KiB → 21.4 KiB | 398 → 395 |
| Scale/rows=10000/group_where/sambandha | 56.8 µs | 53.8 µs | 1.06× better | 95.7 KiB → 102.7 KiB | 384 → 255 |
| Scale/rows=10000/group_where/cqlite | 4.23 ms | 230 µs | 18× better | 3.0 MiB → 93.8 KiB | 47,118 → 446 |
| Scale/rows=10000/sum_all/sambandha | 18.7 µs | 17.9 µs | same | 3.6 KiB → 3.0 KiB | 80 → 56 |
| Scale/rows=10000/sum_all/cqlite | 332 µs | 348 µs | same | 2.2 KiB → 2.1 KiB | 26 → 23 |
| Scale/rows=10000/having/sambandha | 205 µs | 140 µs | 1.46× better | 377.6 KiB → 153.4 KiB | 3,473 → 1,055 |
| Scale/rows=10000/having/cqlite | 306 µs | 274 µs | 1.12× better | 368.5 KiB → 303.0 KiB | 1,274 → 873 |
| Scale/rows=10000/multi_hop/sambandha | 2.77 µs | 2.38 µs | 1.16× better | 3.6 KiB → 3.6 KiB | 52 → 50 |
| Scale/rows=10000/multi_hop/cqlite | 2.92 ms | 91.6 µs | 32× better | 562.8 KiB → 61.6 KiB | 4,829 → 1,107 |
| Scale/rows=10000/insert_one/sambandha | 10.7 µs | 7.7 µs | 1.39× better | 7.6 KiB → 7.0 KiB | 123 → 85 |
| Scale/rows=10000/insert_one/cqlite | 11.5 µs | 9.82 µs | 1.18× better | 2.3 KiB → 1.2 KiB | 36 → 15 |
| Scale/rows=100000/path_lookup/sambandha | 303 µs | 241 µs | 1.26× better | 449.8 KiB → 306.7 KiB | 4,105 → 3,085 |
| Scale/rows=100000/path_lookup/cqlite | 16 ms | 192 µs | 84× better | 11.5 MiB → 133.6 KiB | 200,408 → 1,837 |
| Scale/rows=100000/group_doctor/sambandha | 768 µs | 799 µs | same | 199.6 KiB → 177.0 KiB | 3,167 → 2,048 |
| Scale/rows=100000/group_doctor/cqlite | 2.93 ms | 2.98 ms | same | 2.0 MiB → 2.0 MiB | 1,440 → 1,437 |
| Scale/rows=100000/group_drug_avg/sambandha | 958 µs | 1 ms | same | 72.2 KiB → 61.3 KiB | 1,843 → 697 |
| Scale/rows=100000/group_drug_avg/cqlite | 2.32 ms | 2.39 ms | same | 22.5 KiB → 22.2 KiB | 448 → 445 |
| Scale/rows=100000/group_where/sambandha | 398 µs | 366 µs | 1.09× better | 1.1 MiB → 896.3 KiB | 431 → 289 |
| Scale/rows=100000/group_where/cqlite | 43.6 ms | 2.39 ms | 18× better | 29.1 MiB → 815.3 KiB | 452,276 → 480 |
| Scale/rows=100000/sum_all/sambandha | 149 µs | 151 µs | same | 3.7 KiB → 3.0 KiB | 83 → 56 |
| Scale/rows=100000/sum_all/cqlite | 3.27 ms | 3.44 ms | **1.05× worse** | 2.3 KiB → 2.1 KiB | 26 → 23 |
| Scale/rows=100000/having/sambandha | 753 µs | 594 µs | 1.27× better | 2.0 MiB → 158.1 KiB | 4,473 → 1,655 |
| Scale/rows=100000/having/cqlite | 2.26 ms | 2.2 ms | same | 2.1 MiB → 2.0 MiB | 1,842 → 1,441 |
| Scale/rows=100000/multi_hop/sambandha | 8.15 µs | 7.79 µs | same | 19.4 KiB → 19.3 KiB | 61 → 59 |
| Scale/rows=100000/multi_hop/cqlite | 28.9 ms | 826 µs | 35× better | 5.5 MiB → 474.1 KiB | 45,688 → 9,050 |
| Scale/rows=100000/insert_one/sambandha | 11.1 µs | 8.37 µs | 1.32× better | 7.3 KiB → 7.3 KiB | 123 → 85 |
| Scale/rows=100000/insert_one/cqlite | 14.5 µs | 10.9 µs | 1.33× better | 5.5 KiB → 1.8 KiB | 56 → 23 |

## Only in the current code

Benchmarks of features that did not exist before, so there is nothing to compare.

| Benchmark | Time/op | Memory/op | Allocs/op |
|---|---:|---:|---:|
| HeavyTextScores5k | 574 µs | 0 B | 0 |
| HeavySimilarities5k | 8 ms | 0 B | 0 |
| HeavyLiveTypedSnapshot10k | 1.05 ms | 1.8 MiB | 82 |
| Spill/point-read | 146 µs | 478.3 KiB | 5,676 |
| Spill/update | 193 µs | 628.8 KiB | 6,166 |
| Spill/group-by | 68 ms | 82.9 MiB | 1,007,520 |

## Follow-up on the "worse" rows

Fixed after the full run. Only these benchmarks were run again (medians of 5 or 6 alternating repeats), so the tables
above still show their earlier figures.

| Benchmark | Time before → now | Memory before → now | Allocs before → now |
|---|---:|---:|---:|
| CoreColumnarSQL/sum/rf | 3.48 → 3.18 ms | 1.8 → 1.4 KiB | 24 → 13 |
| columnar: Analytics/sum/rowstore | 9.14 → 7.57 ms | 1.8 → 1.4 KiB | 24 → 13 |
| ChangePKUpdateMovesRow | 1.81 → 1.02 ms | 3.3 MiB → 662 KiB | 1,587 → 247 |
| TraditionalInsertRelationship | 225 → 120 µs | 62.7 → 62.9 KiB | 93 → 86 |

`lsm: PutBatch1000` was noise: 13% faster over 6 repeats.

## Known limits

1. **Primary-key change** that also changes an indexed value, or moves more than a quarter of the table, still
   rebuilds the table's indexes.
2. **Explicit `BEGIN` transactions** still return `ErrConflict` on a lost conflict; autocommit statements retry.
3. **Memory limit** does not bound one open transaction's staged rows and commit record, internal B+tree nodes, or the
   256-row chunk a cold point read decodes.
4. **Result shape.** Live snapshots, Sambandha aggregates and path queries return `map[string]any` per row, so they
   allocate per row. The typed live snapshot does not.
5. **Joins outside the tuple pipeline** (outer joins, USING/NATURAL, subqueries, views, recursive CTEs, non-binary
   collations) still build a map per row.
6. **Known test failure:** `TestParityEdgeBattery` (`LIKE` on blob values) differs from SQLite, before and after the
   latest changes.

## Reproduce

```bash
go test -run '^$' -bench 'BenchmarkCore' -benchmem -benchtime=200ms .
go test -run '^$' -bench 'Benchmark(Log|Events|Workflow|Jobs|Sec|Temporal|Branch|View|Sync|Live|Advisor|Cache|AutoIndex|Search|KV|UpdateVersioned|Import|Export|Change|Heavy)' -benchmem -benchtime=100ms .
go test -run '^$' -bench 'BenchmarkScale|BenchmarkSpill' -benchmem -benchtime=200x .
go test -run '^$' -bench . -benchmem -benchtime=200ms ./cluster ./shard ./graph ./lsm ./columnar ./server/httpapi ./internal/geo ./internal/btree
go test -run '^$' -bench . -benchmem -benchtime=1000x ./sambandha
cd benchmark && go test -run '^$' -bench 'SQLite' -benchmem -benchtime=500ms .
cd benchmark && go test -run '^$' -bench 'Sambandha|SQLiteTraditional' -benchmem -benchtime=300x .
cd benchmark && BENCH_SCALES=10000,100000 go test -run '^$' -bench BenchmarkScale -benchmem -benchtime=1s .
```
