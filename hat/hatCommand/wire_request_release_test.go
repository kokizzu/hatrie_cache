package hatCommand

import (
	"strconv"
	"testing"
)

func TestWireRequestReleaseClearsNestedBatchReferences(t *testing.T) {
	message, err := cacheCommandRequestToPooledProto(Request{
		Batch: []Request{{Command: "child", Value: "payload"}},
	})
	if err != nil {
		t.Fatalf("encode nested request: %v", err)
	}
	children := message.Batch
	if len(children) != 1 || children[0] == nil {
		t.Fatalf("expected one encoded child, got %#v", children)
	}
	child := children[0]
	releaseCommandRequestProto(message)
	if children[0] != nil {
		t.Fatal("released parent retained its child pointer")
	}
	if child.Command != "" || child.Value != "" {
		t.Fatalf("released child retained fields: command=%q value=%q", child.Command, child.Value)
	}
}

func BenchmarkWireRequestReleaseChildCleanup(b *testing.B) {
	for _, childCount := range []int{0, 4, 16} {
		b.Run(strconv.Itoa(childCount), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				message := acquireCommandRequestProto()
				children := message.Batch[:0]
				for childIndex := 0; childIndex < childCount; childIndex++ {
					children = append(children, acquireCommandRequestProto())
				}
				message.Batch = children
				releaseCommandRequestProto(message)
			}
		})
	}
}
