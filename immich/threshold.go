package immich

import "math"

// ScaledRate records the scan-time rate and cutoff in MiB/min. A zero cutoff
// means missing metadata prevented evaluation.
type ScaledRate struct {
	Rate   float64
	Cutoff float64
}

func evaluateScaledRate(a Asset, fullHD float64) ScaledRate {
	w, h := a.ExifInfo.ExifImageWidth, a.ExifInfo.ExifImageHeight
	size, duration := a.GetSize(), a.DurationSeconds()
	if w <= 0 || h <= 0 || size <= 0 || duration <= 0 || math.IsNaN(duration) || math.IsInf(duration, 0) {
		return ScaledRate{}
	}
	rate := float64(size) / (1024 * 1024) * 60 / duration
	ratio := float64(w) * float64(h) / (1920 * 1080)
	cutoff := fullHD * math.Max(0.25, math.Pow(ratio, 0.75))
	if math.IsInf(rate, 0) || math.IsInf(cutoff, 0) {
		return ScaledRate{}
	}
	return ScaledRate{Rate: rate, Cutoff: cutoff}
}
