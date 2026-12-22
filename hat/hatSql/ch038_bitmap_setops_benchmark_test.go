package hatSql

import (
	"os"
	"reflect"
	"testing"
)

type ch038BitmapWorkload struct {
	shape     string
	operation string
	left      SQLBitmap
	right     SQLBitmap
}

var ch038BitmapSetOpsSink SQLBitmap

func ch038BitmapWorkloads() []ch038BitmapWorkload {
	shapes := []struct {
		name        string
		leftValues  []uint32
		rightValues []uint32
	}{
		{
			name:        "dense-dense-overlap",
			leftValues:  ch038BitmapRange(0, 8192),
			rightValues: ch038BitmapRange(4096, 12288),
		},
		{
			name:       "sparse-sparse-overlap-disjoint",
			leftValues: ch038BitmapSparseRange(0, 128, 257),
			rightValues: append(
				ch038BitmapSparseRange(1<<20, 64, 257),
				ch038BitmapSparseRange(64*257, 64, 257)...,
			),
		},
		{
			name:        "mixed-sparse-dense",
			leftValues:  ch038BitmapSparseRange(0, 256, 97),
			rightValues: ch038BitmapRange(0, 8192),
		},
	}

	workloads := make([]ch038BitmapWorkload, 0, len(shapes)*3)
	for _, shape := range shapes {
		left, right := NewSQLBitmap(), NewSQLBitmap()
		left.Add(shape.leftValues...)
		right.Add(shape.rightValues...)
		for _, operation := range []string{"BITMAP_OR", "BITMAP_AND", "BITMAP_XOR"} {
			workloads = append(workloads, ch038BitmapWorkload{
				shape:     shape.name,
				operation: operation,
				left:      left,
				right:     right,
			})
		}
	}
	return workloads
}

func ch038BitmapRange(start, end uint32) []uint32 {
	values := make([]uint32, 0, end-start)
	for value := start; value < end; value++ {
		values = append(values, value)
	}
	return values
}

func ch038BitmapSparseRange(start uint32, count int, step uint32) []uint32 {
	values := make([]uint32, count)
	for index := range values {
		values[index] = start + uint32(index)*step
	}
	return values
}

func sqlCombineBitmapsBaseline(operation string, left, right SQLBitmap) SQLBitmap {
	leftValues := left.Values()
	rightValues := right.Values()
	result := NewSQLBitmap()
	switch operation {
	case "BITMAP_OR":
		result.Add(leftValues...)
		result.Add(rightValues...)
	case "BITMAP_AND":
		membership := right
		if len(leftValues) > len(rightValues) {
			leftValues, rightValues = rightValues, leftValues
			membership = left
		}
		for _, value := range leftValues {
			if membership.Contains(value) {
				result.Add(value)
			}
		}
	case "BITMAP_XOR":
		for _, value := range leftValues {
			if !right.Contains(value) {
				result.Add(value)
			}
		}
		for _, value := range rightValues {
			if !left.Contains(value) {
				result.Add(value)
			}
		}
	}
	return result
}

func TestCH038BitmapSetOpsBenchmarkParity(t *testing.T) {
	for _, workload := range ch038BitmapWorkloads() {
		t.Run(workload.shape+"/"+workload.operation, func(t *testing.T) {
			leftBefore, rightBefore := workload.left.Values(), workload.right.Values()
			baseline := sqlCombineBitmapsBaseline(workload.operation, workload.left, workload.right)
			got := sqlCombineBitmaps(workload.operation, workload.left, workload.right)
			if !reflect.DeepEqual(got.Values(), baseline.Values()) {
				t.Fatalf("candidate result differs from frozen baseline")
			}

			const mutation = ^uint32(0)
			got.Add(mutation)
			if workload.left.Contains(mutation) || workload.right.Contains(mutation) {
				t.Fatalf("result mutation changed an input bitmap")
			}
			if !reflect.DeepEqual(workload.left.Values(), leftBefore) {
				t.Fatalf("left input changed during set operation")
			}
			if !reflect.DeepEqual(workload.right.Values(), rightBefore) {
				t.Fatalf("right input changed during set operation")
			}
		})
	}

	t.Run("uint32-container-boundaries", func(t *testing.T) {
		const (
			highStart uint32 = ^uint32(0) - 8191
			highCount        = 8192
			mutation  uint32 = highStart - 1
		)
		highValues := make([]uint32, highCount)
		for index := range highValues {
			highValues[index] = highStart + uint32(index)
		}

		left, right := NewSQLBitmap(), NewSQLBitmap()
		left.Add(highValues...)
		right.Add(0, 1, 65535, 65536, 1<<31, ^uint32(0)-4096, ^uint32(0))
		leftBefore, rightBefore := left.Values(), right.Values()

		for _, operation := range []string{"BITMAP_OR", "BITMAP_AND", "BITMAP_XOR"} {
			t.Run(operation, func(t *testing.T) {
				baseline := sqlCombineBitmapsBaseline(operation, left, right)
				got := sqlCombineBitmaps(operation, left, right)
				if !reflect.DeepEqual(got.Values(), baseline.Values()) {
					t.Fatalf("candidate result differs from frozen baseline")
				}

				got.Add(mutation)
				if left.Contains(mutation) || right.Contains(mutation) {
					t.Fatalf("result mutation changed an input bitmap")
				}
				if !reflect.DeepEqual(left.Values(), leftBefore) {
					t.Fatalf("left input changed during set operation")
				}
				if !reflect.DeepEqual(right.Values(), rightBefore) {
					t.Fatalf("right input changed during set operation")
				}
			})
		}
	})
}

func BenchmarkCH038BitmapSetOps(b *testing.B) {
	shape := os.Getenv("HATRIE_CH038_SHAPE")
	operation := os.Getenv("HATRIE_CH038_OPERATION")
	arm := os.Getenv("HATRIE_CH038_ARM")
	var selected *ch038BitmapWorkload
	for _, workload := range ch038BitmapWorkloads() {
		if workload.shape == shape && workload.operation == operation {
			selected = &workload
			break
		}
	}
	if selected == nil {
		b.Fatalf("unknown CH-038 workload shape=%q operation=%q", shape, operation)
	}

	if arm != "baseline" && arm != "candidate" {
		b.Fatalf("unknown CH-038 benchmark arm %q", arm)
	}

	b.ReportAllocs()
	b.ResetTimer()
	var result SQLBitmap
	switch arm {
	case "baseline":
		for index := 0; index < b.N; index++ {
			result = sqlCombineBitmapsBaseline(operation, selected.left, selected.right)
		}
	case "candidate":
		for index := 0; index < b.N; index++ {
			result = sqlCombineBitmaps(operation, selected.left, selected.right)
		}
	}
	b.StopTimer()
	ch038BitmapSetOpsSink = result
}
