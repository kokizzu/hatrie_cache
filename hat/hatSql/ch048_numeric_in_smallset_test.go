package hatSql

import (
	"encoding/binary"
	"fmt"
	"math"
	"testing"
)

func TestCH048NumericINSmallSetParity(t *testing.T) {
	for uniqueValues := 1; uniqueValues <= 6; uniqueValues++ {
		values := make([]interface{}, 0, uniqueValues+1)
		for value := 0; value < uniqueValues; value++ {
			values = append(values, int64(value))
		}
		values = append(values, int64(uniqueValues/2))

		data := make([]byte, (uniqueValues+2)*8)
		for row := 0; row < uniqueValues+2; row++ {
			binary.LittleEndian.PutUint64(data[row*8:], uint64(int64(row-1)))
		}
		kernel, ok := newSQLColumnarNumericINPredicateKernel(ColumnarNumericColumn{
			Kind: ColumnarNumericInt64,
			Data: data,
			Rows: uniqueValues + 2,
		}, values)
		if !ok {
			t.Fatalf("integer kernel rejected %d unique values", uniqueValues)
		}
		for row := 0; row < uniqueValues+2; row++ {
			value := int64(row - 1)
			want := value >= 0 && value < int64(uniqueValues)
			if got := kernel.matches(row); got != want {
				t.Errorf("unique=%d row=%d value=%d matched=%v, want %v", uniqueValues, row, value, got, want)
			}
		}
	}

	floatData := make([]byte, 6*8)
	floatValues := []float64{math.Copysign(0, -1), 1.5, 3.5}
	rowValues := []float64{0, math.Copysign(0, -1), 1.5, 3.5, 2.5, math.NaN()}
	for row, value := range rowValues {
		binary.LittleEndian.PutUint64(floatData[row*8:], math.Float64bits(value))
	}
	floatKernel, ok := newSQLColumnarNumericINPredicateKernel(ColumnarNumericColumn{
		Kind: ColumnarNumericFloat64,
		Data: floatData,
		Rows: len(rowValues),
	}, []interface{}{floatValues[0], floatValues[1], floatValues[2]})
	if !ok {
		t.Fatal("float kernel rejected finite values including signed zero")
	}
	wantFloat := []bool{true, true, true, true, false, false}
	for row, want := range wantFloat {
		if got := floatKernel.matches(row); got != want {
			t.Errorf("float row=%d matched=%v, want %v", row, got, want)
		}
	}
}

var ch048NumericINMatcherSink bool

func BenchmarkCH048NumericINPredicateMatcher(b *testing.B) {
	for _, setSize := range []int{1, 2, 3, 4, 8, 16, 32} {
		values := make([]interface{}, setSize)
		for index := range values {
			values[index] = int64(index)
		}
		for _, position := range []string{"first", "middle", "last", "miss"} {
			if setSize == 1 && (position == "middle" || position == "last") {
				continue
			}
			if setSize == 2 && position == "middle" {
				continue
			}
			rowValue := int64(-1)
			switch position {
			case "first":
				rowValue = 0
			case "middle":
				rowValue = int64(setSize / 2)
			case "last":
				rowValue = int64(setSize - 1)
			}
			var data [8]byte
			binary.LittleEndian.PutUint64(data[:], uint64(rowValue))
			kernel, ok := newSQLColumnarNumericINPredicateKernel(ColumnarNumericColumn{
				Kind: ColumnarNumericInt64,
				Data: data[:],
				Rows: 1,
			}, values)
			if !ok {
				b.Fatalf("kernel rejected set size %d", setSize)
			}
			b.Run(fmt.Sprintf("set=%d/%s", setSize, position), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for iteration := 0; iteration < b.N; iteration++ {
					ch048NumericINMatcherSink = kernel.matches(0)
				}
			})
		}
	}
}
