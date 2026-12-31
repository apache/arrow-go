package utils

import (
	"bytes"
	"testing"
)

func TestUnpack32DefaultAllocationsDoNotScaleWithGroups(t *testing.T) {
	const nbits = 4

	measure := func(groups int) float64 {
		input := bytes.Repeat([]byte{0xAB, 0xCD}, groups*8)
		out := make([]uint32, groups*32)
		reader := bytes.NewReader(input)
		var packed [128]byte

		return testing.AllocsPerRun(20, func() {
			reader.Reset(input)
			n, err := unpack32Default(reader, out, nbits, &packed)
			if err != nil {
				t.Fatal(err)
			}
			if n != len(out) {
				t.Fatalf("unpacked %d values, want %d", n, len(out))
			}
		})
	}

	oneGroup := measure(1)
	fourGroups := measure(4)

	t.Logf("allocations: 1 group = %.1f, 4 groups = %.1f", oneGroup, fourGroups)

	if fourGroups > oneGroup {
		t.Fatalf(
			"allocations scale with groups: 1 group = %.1f, 4 groups = %.1f",
			oneGroup, fourGroups,
		)
	}
}
