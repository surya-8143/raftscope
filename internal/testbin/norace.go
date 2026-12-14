//go:build !race

package testbin

// RaceEnabled builds the binary with the race detector too, when the
// tests themselves run with -race.
const RaceEnabled = false
