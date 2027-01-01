package testutils

import "time"

// CostRatio reports how many times as long one run of many takes as one run of
// few. It is for a cost that neither allocates nor calls anything a test could
// count, such as a scan over a list for each entry of another one. Let both runs
// do the same work on the same input but for that cost, which many pays often
// and few seldom: the ratio is then near one where the cost is small, and far
// above it where the cost is not.
//
// A run is measured by the processor time of this process where the platform
// tells it precisely, which leaves out the time a busy machine makes it wait,
// and by the clock elsewhere. Other goroutines of the process count, so call it
// from a test that is not parallel.
//
// It is an estimate all the same. Each side is the fastest of its runs, four at
// the least. While the ratio is not below limit, both sides run again, up to
// twenty times each, because a slow run is as likely the machine's doing as the
// code's. A ratio of three times limit is reported without that, so a test does
// not run out of time before it fails. A caller chooses limit well apart from
// the ratios with and without the cost.
func CostRatio(limit float64, many, few func()) float64 {
	const atLeast, atMost, beyondDoubt = 2, 10, 3
	slowest := time.Duration(1<<63 - 1)
	fastestMany, fastestFew := slowest, slowest
	ratio := limit
	unsettled := func() bool { return ratio >= limit && ratio < beyondDoubt*limit }
	for round := 0; round < atLeast || unsettled() && round < atMost; round++ {
		// The sides take turns in going first, so what comes around in step with
		// the runs does not keep hitting one side.
		fastestMany = min(fastestMany, spentBy(many))
		fastestFew = min(fastestFew, spentBy(few), spentBy(few))
		fastestMany = min(fastestMany, spentBy(many))
		ratio = float64(fastestMany) / float64(max(fastestFew, 1))
	}
	return ratio
}

func spentBy(run func()) time.Duration {
	start := processTime()
	run()
	return processTime() - start
}
