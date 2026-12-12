//go:build race

package linearizability

// raceEnabled builds the node binary with the race detector too, when the
// tests themselves run with -race.
const raceEnabled = true
