#!/bin/sh
set -eu

scope=${1:-symbols}

case "$scope" in
symbols)
	 rg -n --glob '*.go' 'type (SQL|.*SQL|.*Index|.*Resolver|.*Projection|.*Arrangement)|func (New|Create|Build|Refresh|Resolve|Borrow|Prefer|Execute|Plan|choose|select|join|Join|Index|Projection|Arrangement|Subscribe|Snapshot|Batch|Atomic)' hat/hatSql
	 ;;
index)
	 rg -n --glob '*.go' 'Index|index|Posting|posting|Bitmap|bitmap|row.?id|RowID|candidate|selectivity|cardinality|generation' hat/hatSql
	 ;;
query)
	 rg -n --glob '*.go' 'ExecuteSQL|executeSQL|sqlQuery|JOIN|join|GROUP BY|group|ORDER BY|order|LIMIT|limit|WHERE|where|Explain|explain|Stats|stats|SourceVersion' hat/hatSql
	 ;;
typed)
	 rg -n --glob '*.go' 'TypedTable|Arrangement|MVCC|Snapshot|Change|Compact|Patch|Projection' hat/hatSql
	 ;;
secondary)
	 rg -n -C 8 --glob '*.go' 'SecondaryIndexedSourceResolver|ResolveSQLSecondaryIndexedSource|secondaryIndexed|secondary index|posting intersection|posting union' hat/hatSql
	 ;;
stats)
	 rg -n -C 8 --glob '*.go' 'AdaptivePlanner|IndexValueEstimator|JSONIndexStats|cardinality|histogram|distinct|statistics|Stats' hat/hatSql
	 ;;
transaction)
	 rg -n -C 8 --glob '*.go' 'Atomic|atomic|transaction|Transaction|rollback|BATCH' hat/hatSql
	 ;;
result)
	 rg -n -C 8 --glob '*.go' 'ResultCache|result cache|SQLQueryResultCache|QueryResultCache' hat/hatSql
	 ;;
subscription)
	 rg -n -C 8 --glob '*.go' 'SUBSCRIBE|Subscribe|subscription|Subscription|AS OF|UP TO|PROGRESS|Progress' hat/hatSql
	 ;;
join)
	 rg -n -C 10 --glob '*.go' 'join order|JoinOrder|join plan|JoinPlan|multi.?way|hash join|HashJoin|execute.*join|join.*execute|sql.*join' hat/hatSql
	 ;;
async)
	 rg -n -C 8 --glob '*.go' 'async insert|AsyncInsert|asyncInsert|insert queue|InsertQueue|flush|Flush|group commit|GroupCommit' hat/hatSql
	 ;;
asof)
	 rg -n -C 8 --glob '*.go' 'AS OF|ASOF|AsOf|UP TO|UPTO|watermark|Watermark|frontier|Frontier' hat/hatSql
	 ;;
projection)
	 rg -n -C 8 --glob '*.go' 'ProjectionAdvisor|projection advisor|projection selection|choose.*projection|projection.*choose|MaterializedView|IncrementalProjection' hat/hatSql
	 ;;
constraint)
	 rg -n -C 8 --glob '*.go' 'unique|Unique|constraint|Constraint|primary key|PrimaryKey|check constraint|CheckConstraint' hat/hatSql
	 ;;
*)
	 printf '%s\n' 'usage: inspect-sql-surface.sh [symbols|index|query|typed|secondary|stats|transaction|result|subscription|join|async|asof|projection|constraint]' >&2
	 exit 2
	 ;;
esac
