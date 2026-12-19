package pathway_test

import (
	"context"
	"fmt"
	"time"

	"github.com/rizkymiff/pathway"
)

func ExampleNew() {
	p := pathway.New(pathway.WithDrainTimeout(5 * time.Second))

	raw := pathway.FromSlice(p, "numbers", []int{1, 2, 3, 4, 5, 6})
	evens := pathway.Filter(raw, "evens", func(_ context.Context, n int) (bool, error) {
		return n%2 == 0, nil
	})
	scaled := pathway.Map(evens, "scale", func(_ context.Context, n int) (int, error) {
		return n * 10, nil
	})
	batched := pathway.Batch(scaled, "batch", 2, 0)

	batches, err := pathway.Collect(context.Background(), batched)
	if err != nil {
		panic(err)
	}
	fmt.Println(batches)
	// Output:
	// [[20 40] [60]]
}
