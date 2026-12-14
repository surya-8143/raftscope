package gateway

import (
	"strings"
	"testing"
	"testing/fstest"

	"github.com/surya-8143/raftscope/scenarios"
)

func TestShippedScenarios(t *testing.T) {
	sc, err := loadScenarios(scenarios.FS)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"1-leader-crash", "2-minority-partition", "3-figure-8", "4-prevote", "5-wiped-node"}
	if len(sc) != len(want) {
		t.Fatalf("%d scenarios, want %d", len(sc), len(want))
	}
	for _, name := range want {
		s, ok := sc[name]
		if !ok {
			t.Fatalf("no scenario %s", name)
		}
		if s.Description == "" || s.Steps[0].Action != "reset" {
			t.Errorf("%s: needs a description and to start with a reset", name)
		}
		for i, st := range s.Steps {
			if st.Action == "say" && st.Say == "" {
				t.Errorf("%s step %d: a say step without narration", name, i+1)
			}
		}
	}
}

func TestScenarioCheck(t *testing.T) {
	for _, tc := range []struct{ name, json, err string }{
		{"ok", `{"title":"t","steps":[{"action":"pick","node":"follower","as":"f"},{"action":"kill","node":"$f"},{"action":"mark","as":"m"},{"action":"expect","mark":"m","term_changed":false}]}`, ""},
		{"no title", `{"steps":[{"say":"x"}]}`, "title"},
		{"no steps", `{"title":"t","steps":[]}`, "title and steps"},
		{"unknown field", `{"title":"t","steps":[{"action":"kill","nodes":"n1"}]}`, "unknown field"},
		{"unknown action", `{"title":"t","steps":[{"action":"explode"}]}`, "unknown action"},
		{"unknown condition", `{"title":"t","steps":[{"action":"wait","until":"rain"}]}`, "unknown wait condition"},
		{"unbound", `{"title":"t","steps":[{"action":"kill","node":"$x"}]}`, "before a step binds it"},
		{"unbound in a group", `{"title":"t","steps":[{"action":"partition","groups":[["$x"],["others"]]}]}`, "before a step binds it"},
		{"bad node", `{"title":"t","steps":[{"action":"kill","node":"nobody"}]}`, "bad node reference"},
		{"mark before made", `{"title":"t","steps":[{"action":"expect","mark":"m","leader_changed":true}]}`, "before a step makes it"},
		{"mark is not a node", `{"title":"t","steps":[{"action":"mark","as":"m"},{"action":"kill","node":"$m"}]}`, "before a step binds it"},
		{"put without a key", `{"title":"t","steps":[{"action":"put","value":"v"}]}`, "needs a key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadScenarios(fstest.MapFS{"s.json": {Data: []byte(tc.json)}})
			switch {
			case tc.err == "" && err != nil:
				t.Fatalf("unexpected error: %v", err)
			case tc.err != "" && (err == nil || !strings.Contains(err.Error(), tc.err)):
				t.Fatalf("error %v, want one about %q", err, tc.err)
			}
		})
	}
}
