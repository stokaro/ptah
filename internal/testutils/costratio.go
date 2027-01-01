package testutils

import "time"

// CostRatio reports how many times as long one run of whole takes as one run
// of parts. Give both the same amount of work, in one input and split into many
// small ones: the ratio stays near one where the cost grows with the input, and
// reaches the number of parts where it grows with the input's square. It is for
// work that neither allocates nor calls anything a test could count.
//
// Each side is the fastest of several runs, which keeps a busy machine out of
// the answer: it slows both sides, and no run is held to a duration.
func CostRatio(whole, parts func()) float64 {
	const runs = 5
	fastest := [2]time.Duration{1<<63 - 1, 1<<63 - 1}
	for range runs {
		for side, run := range [2]func(){whole, parts} {
			start := time.Now()
			run()
			fastest[side] = min(fastest[side], time.Since(start))
		}
	}
	return float64(fastest[0]) / float64(max(fastest[1], 1))
}
