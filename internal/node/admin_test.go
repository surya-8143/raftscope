package node

import (
	"strings"
	"testing"
	"unicode"

	adminv1 "github.com/surya-8143/raftscope/gen/admin/v1"
	"github.com/surya-8143/raftscope/internal/events"
)

// TestEventTypesMatchProto: the wire enum mirrors events.Type by number.
func TestEventTypesMatchProto(t *testing.T) {
	for ty := events.Type(1); int(ty) < events.NumTypes; ty++ {
		var snake strings.Builder
		for i, r := range ty.String() {
			if unicode.IsUpper(r) && i > 0 {
				snake.WriteByte('_')
			}
			snake.WriteRune(unicode.ToUpper(r))
		}
		want := "EVENT_TYPE_" + snake.String()
		if got := adminv1.EventType(ty).String(); got != want {
			t.Errorf("events.%v is %s on the wire, want %s", ty, got, want)
		}
	}
	if int(adminv1.EventType_EVENT_TYPE_OVERFLOW) != events.NumTypes-1 {
		t.Error("the proto enum has values events does not")
	}
}
