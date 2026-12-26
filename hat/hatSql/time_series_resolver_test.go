package hatSql

import (
	"context"
	"errors"
	"testing"
	"time"
)

type timeSeriesDualResolver struct {
	row        Row
	resolveErr error
	streamErr  error
}

func (r timeSeriesDualResolver) ResolveSQLSource(string, string) ([]Row, error) {
	if r.resolveErr != nil {
		return nil, r.resolveErr
	}
	return []Row{r.row}, nil
}

func (r timeSeriesDualResolver) StreamSQLSource(_ context.Context, _, _ string, visit func(Row) error) error {
	if err := visit(r.row); err != nil {
		return err
	}
	return r.streamErr
}

// A source may support both interfaces while only one read succeeds.
func TestQueryTimeSeriesResolverErrors(t *testing.T) {
	const query = "FROM CACHE('measurements') AS measurement SELECT measurement.at, measurement.value"
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	options := TimeSeriesOptions{TimeField: "at", ValueField: "value", Start: start, End: start.Add(time.Hour), Interval: time.Hour}
	row := Row{"at": start.Format(time.RFC3339), "value": 2.0}
	t.Run("lateStreamError", func(t *testing.T) {
		r := timeSeriesDualResolver{row: row, streamErr: errors.New("late stream failure")}
		got, err := QueryTimeSeries(context.Background(), query, r, nil, QueryOptions{}, options)
		if err != nil || len(got.Buckets) != 1 || got.Buckets[0].Count != 1 || got.Buckets[0].Sum != 2 {
			t.Fatalf("expected one materialized observation, got %+v, %v", got, err)
		}
	})
	t.Run("resolveError", func(t *testing.T) {
		r := timeSeriesDualResolver{row: row, resolveErr: errors.New("source unavailable")}
		got, err := QueryTimeSeries(context.Background(), query, r, nil, QueryOptions{}, options)
		if !errors.Is(err, r.resolveErr) || got.Buckets != nil || got.Rolling != nil {
			t.Fatalf("expected original source error and no output, got %+v, %v", got, err)
		}
	})
}
