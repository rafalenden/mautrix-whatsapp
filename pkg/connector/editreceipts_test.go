package connector

import (
	"testing"

	"maunium.net/go/mautrix/bridgev2/database"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

func TestNoteEdit(t *testing.T) {
	msg := &database.Message{Metadata: &waid.MessageMetadata{}}
	noteEdit(msg, "3EB0AAAA")
	noteEdit(msg, "3EB0AAAA")
	noteEdit(msg, "3EB0BBBB")
	meta := msg.Metadata.(*waid.MessageMetadata)
	if len(meta.Edits) != 2 {
		t.Fatalf("expected each edit once, got %v", meta.Edits)
	}
	if !isEditOf(msg.Metadata, "3EB0BBBB") || isEditOf(msg.Metadata, "3EB0") || isEditOf(nil, "3EB0AAAA") {
		t.Fatal("an edit is one whose whole ID the message lists")
	}
	// A message with no metadata of this kind is left alone.
	noteEdit(&database.Message{}, "3EB0AAAA")
}

func TestEditIDPattern(t *testing.T) {
	if got := editIDPattern("3EB0AAAA"); got != `%"3EB0AAAA"%` {
		t.Fatalf("unexpected pattern %q", got)
	}
	for _, id := range []string{"", "3EB0%", "A_B", `A"B`, `A\B`} {
		if got := editIDPattern(id); got != "" {
			t.Fatalf("%q must not be searched for, got %q", id, got)
		}
	}
}
