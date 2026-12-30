package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	waLog "go.mau.fi/whatsmeow/util/log"
)

// These tests run without WhatsApp: connecting fails (no network), which is
// fine, they check the manager's own logic and the API shape.
func TestManagerAPI(t *testing.T) {
	dir := t.TempDir()
	m := &Manager{dir: dir, sessions: map[string]*Session{}, log: waLog.Noop}
	h := m.routes()

	do := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	if rec := do("POST", "/sessions", `{"name":""}`); rec.Code != 400 {
		t.Fatalf("empty name: want 400, got %d", rec.Code)
	}
	rec := do("POST", "/sessions", `{"name":"Тест нөмір"}`)
	if rec.Code != 201 {
		t.Fatalf("create: want 201, got %d %s", rec.Code, rec.Body)
	}
	var v map[string]interface{}
	json.Unmarshal(rec.Body.Bytes(), &v)
	id, _ := v["connection_id"].(string)
	if id == "" || v["name"] != "Тест нөмір" {
		t.Fatalf("bad create response: %v", v)
	}
	if _, err := os.Stat(filepath.Join(dir, id, "messages.db")); err != nil {
		t.Fatalf("messages.db not created: %v", err)
	}
	var infos []SessionInfo
	data, _ := os.ReadFile(filepath.Join(dir, "sessions.json"))
	json.Unmarshal(data, &infos)
	if len(infos) != 1 || infos[0].ID != id {
		t.Fatalf("sessions.json: %s", data)
	}

	// No QR yet (no network): 404. With a code: a PNG.
	if rec := do("GET", "/sessions/"+id+"/qr.png", ""); rec.Code != 404 {
		t.Fatalf("qr without code: want 404, got %d", rec.Code)
	}
	s := m.get(id)
	s.mu.Lock()
	s.qrCode = "2@test-code,abc,def,ghi"
	s.qrExpires = time.Now().Add(20 * time.Second)
	s.mu.Unlock()
	rec = do("GET", "/sessions/"+id+"/qr.png", "")
	if rec.Code != 200 || rec.Header().Get("Content-Type") != "image/png" ||
		!bytes.HasPrefix(rec.Body.Bytes(), []byte("\x89PNG")) {
		t.Fatalf("qr: got %d %s", rec.Code, rec.Header().Get("Content-Type"))
	}
	rec = do("GET", "/sessions/"+id, "")
	json.Unmarshal(rec.Body.Bytes(), &v)
	if v["qr_available"] != true {
		t.Fatalf("qr_available should be true: %v", v)
	}

	if rec := do("GET", "/sessions/nope", ""); rec.Code != 404 {
		t.Fatalf("unknown id: want 404, got %d", rec.Code)
	}

	// Delete keeps the files in a renamed folder and empties the registry.
	rec = do("DELETE", "/sessions/"+id, "")
	if rec.Code != 200 {
		t.Fatalf("delete: %d %s", rec.Code, rec.Body)
	}
	json.Unmarshal(rec.Body.Bytes(), &v)
	kept, _ := v["kept_files_in"].(string)
	if _, err := os.Stat(filepath.Join(kept, "messages.db")); err != nil {
		t.Fatalf("files not kept: %v", err)
	}
	data, _ = os.ReadFile(filepath.Join(dir, "sessions.json"))
	if string(bytes.TrimSpace(data)) != "[]" {
		t.Fatalf("registry not emptied: %s", data)
	}
	rec = do("GET", "/sessions", "")
	if rec.Code != 200 || string(bytes.TrimSpace(rec.Body.Bytes())) != "[]" {
		t.Fatalf("list after delete: %s", rec.Body)
	}
}

func TestMessageStoreAtSeparatesNumbers(t *testing.T) {
	a, err := NewMessageStoreAt(filepath.Join(t.TempDir(), "a"))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := NewMessageStoreAt(filepath.Join(t.TempDir(), "b"))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	a.StoreChat("1@s.whatsapp.net", "A", time.Now())
	if err := a.StoreMessage("m1", "1@s.whatsapp.net", "1", "hi", time.Now(), false, "", "", "", nil, nil, nil, 0); err != nil {
		t.Fatal(err)
	}
	var n int
	b.db.QueryRow("SELECT COUNT(*) FROM messages").Scan(&n)
	if n != 0 {
		t.Fatalf("store b sees %d messages of store a", n)
	}
}

var _ = http.StatusOK
