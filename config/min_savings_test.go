package config

import "testing"

func TestMinSavingsPercentDefaultAndClamp(t *testing.T) {
	if got := DefaultConfig().MinSavingsPercent; got != DefaultMinSavingsPercent {
		t.Errorf("default = %d, want %d", got, DefaultMinSavingsPercent)
	}
	for in, want := range map[int]int{-5: 0, 0: 0, 25: 25, 150: MaxMinSavingsPercent} {
		c := DefaultConfig()
		c.MinSavingsPercent = in
		c.Normalize()
		if c.MinSavingsPercent != want {
			t.Errorf("Normalize(%d) = %d, want %d", in, c.MinSavingsPercent, want)
		}
	}
}
