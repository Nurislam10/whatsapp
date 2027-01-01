package main

import (
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
)

// buildQuote looks the quoted message up in messages.db; with an explicit
// sender it needs no WhatsApp connection.
func TestBuildQuote(t *testing.T) {
	store, err := NewMessageStoreAt(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	chat := types.JID{User: "120363000000000000", Server: types.GroupServer}
	if err := store.StoreChat(chat.String(), "ЕСЕП", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := store.StoreMessage("ABC123", chat.String(), "77001234567", "СЧЕТ: test", time.Now(), false,
		"", "", "", nil, nil, nil, 0); err != nil {
		t.Fatal(err)
	}

	q, err := buildQuote(nil, store, chat, "ABC123", "77001234567@s.whatsapp.net")
	if err != nil {
		t.Fatal(err)
	}
	ci := contextFor(q)
	if ci.GetStanzaID() != "ABC123" || ci.GetParticipant() != "77001234567@s.whatsapp.net" ||
		ci.GetQuotedMessage().GetConversation() != "СЧЕТ: test" {
		t.Fatalf("unexpected context: %+v", ci)
	}

	if _, err := buildQuote(nil, store, chat, "MISSING", "x@s.whatsapp.net"); err == nil {
		t.Fatal("expected an error for a message that is not in the chat")
	}
	if _, err := buildQuote(nil, nil, chat, "ABC123", ""); err == nil {
		t.Fatal("expected an error without a message store")
	}
	if contextFor(nil) != nil {
		t.Fatal("no quote should give no context")
	}
}
