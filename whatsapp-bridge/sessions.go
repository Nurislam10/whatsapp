package main

// Multi-number manager ("--sessions DIR").
//
// One process holds any number of extra WhatsApp numbers. Each number is a
// session with its own folder DIR/<id>/ (whatsapp.db with the login, and
// messages.db in the same layout as the main bridge), so numbers never mix
// and the gateway reads every folder the same way. The main number keeps
// running in the old single-number mode and is not touched by this code.
//
// A number is added by scanning a QR code: the API returns the code as text
// and as a PNG picture, the gateway shows it on a web page. The local API
// listens on 127.0.0.1 only; the gateway puts its own keys in front of it.

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"rsc.io/qr"
)

// SessionInfo is what sessions.json keeps about a number.
type SessionInfo struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

// Session is one extra WhatsApp number.
type Session struct {
	mu   sync.Mutex
	info SessionInfo
	dir  string
	mgr  *Manager
	log  waLog.Logger

	container *sqlstore.Container
	client    *whatsmeow.Client
	store     *MessageStore

	state       string // needs_qr, qr_timeout, passkey_confirm, paired, connected, disconnected, logged_out, ...
	stateDetail string
	qrCode      string
	qrExpires   time.Time
	pairCancel  context.CancelFunc
	stop        chan struct{}
	closed      bool
}

// Manager holds all sessions and the registry file.
type Manager struct {
	mu       sync.Mutex
	dir      string
	sessions map[string]*Session
	log      waLog.Logger
}

func runManager(dir string, port int) {
	logger := waLog.Stdout("Sessions", "INFO", true)
	if err := os.MkdirAll(dir, 0755); err != nil {
		logger.Errorf("cannot create %s: %v", dir, err)
		os.Exit(1)
	}
	m := &Manager{dir: dir, sessions: map[string]*Session{}, log: logger}
	infos, err := m.readRegistry()
	if err != nil {
		logger.Errorf("cannot read sessions.json: %v", err)
		os.Exit(1)
	}
	for _, info := range infos {
		s, err := m.openSession(info)
		if err != nil {
			logger.Errorf("session %s failed to open: %v", info.ID, err)
			continue
		}
		m.sessions[info.ID] = s
		s.start()
	}
	logger.Infof("manager started with %d number(s), API on 127.0.0.1:%d", len(m.sessions), port)

	srv := &http.Server{Addr: fmt.Sprintf("127.0.0.1:%d", port), Handler: m.routes(),
		ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Errorf("API server error: %v", err)
			os.Exit(1)
		}
	}()

	exit := make(chan os.Signal, 1)
	signal.Notify(exit, syscall.SIGINT, syscall.SIGTERM)
	<-exit
	logger.Infof("stopping")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
	m.mu.Lock()
	for _, s := range m.sessions {
		s.close()
	}
	m.mu.Unlock()
}

// ---------- registry ----------

func (m *Manager) registryPath() string { return filepath.Join(m.dir, "sessions.json") }

func (m *Manager) readRegistry() ([]SessionInfo, error) {
	data, err := os.ReadFile(m.registryPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var infos []SessionInfo
	if err := json.Unmarshal(data, &infos); err != nil {
		return nil, err
	}
	return infos, nil
}

// writeRegistry must be called with m.mu held.
func (m *Manager) writeRegistry() error {
	infos := make([]SessionInfo, 0, len(m.sessions))
	for _, s := range m.sessions {
		infos = append(infos, s.info)
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].CreatedAt.Before(infos[j].CreatedAt) })
	data, err := json.MarshalIndent(infos, "", "  ")
	if err != nil {
		return err
	}
	tmp := m.registryPath() + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return err
	}
	return os.Rename(tmp, m.registryPath())
}

func newSessionID() string {
	b := make([]byte, 4)
	rand.Read(b)
	return "wa-" + hex.EncodeToString(b)
}

// ---------- session lifecycle ----------

func (m *Manager) openSession(info SessionInfo) (*Session, error) {
	dir := filepath.Join(m.dir, info.ID)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	logger := waLog.Stdout(info.ID, "INFO", true)
	container, err := sqlstore.New(context.Background(), "sqlite3",
		"file:"+filepath.Join(dir, "whatsapp.db")+"?_foreign_keys=on", waLog.Stdout(info.ID+"/db", "WARN", true))
	if err != nil {
		return nil, fmt.Errorf("login database: %w", err)
	}
	store, err := NewMessageStoreAt(dir)
	if err != nil {
		container.Close()
		return nil, err
	}
	s := &Session{info: info, dir: dir, mgr: m, log: logger, container: container, store: store,
		stop: make(chan struct{})}
	if err := s.newClient(); err != nil {
		store.Close()
		container.Close()
		return nil, err
	}
	go s.heartbeat()
	return s, nil
}

// newClient makes a whatsmeow client on the stored login, or on a fresh device
// when there is none (or the old one was logged out).
func (s *Session) newClient() error {
	device, err := s.container.GetFirstDevice(context.Background())
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if device == nil || errors.Is(err, sql.ErrNoRows) {
		device = s.container.NewDevice()
	}
	cli := whatsmeow.NewClient(device, s.log)
	cli.EnableAutoReconnect = true
	cli.AddEventHandler(func(evt interface{}) { s.handleEvent(cli, evt) })
	s.client = cli
	return nil
}

func (s *Session) setState(state, detail string) {
	s.state, s.stateDetail = state, detail
	s.store.SetStatus("state", state)
	if detail != "" {
		s.store.SetStatus("state_detail", detail)
	}
}

func (s *Session) handleEvent(cli *whatsmeow.Client, evt interface{}) {
	switch v := evt.(type) {
	case *events.Message:
		handleMessage(cli, s.store, v, s.log)
		return
	case *events.HistorySync:
		handleHistorySync(cli, s.store, v, s.log)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.client != cli || s.closed {
		return // event from a replaced client
	}
	switch v := evt.(type) {
	case *events.PairSuccess:
		s.qrCode = ""
		s.setState("paired", v.ID.User)
	case *events.Connected:
		s.qrCode = ""
		s.setState("connected", "")
		s.store.SetStatus("last_connected_at", time.Now().UTC().Format(time.RFC3339))
		if cli.Store.ID != nil {
			s.store.SetStatus("phone", cli.Store.ID.User)
		}
	case *events.Disconnected:
		if s.state == "connected" {
			s.setState("disconnected", "")
			s.store.IncStatus("disconnects")
		}
	case *events.KeepAliveTimeout:
		s.setState("keepalive_timeout", fmt.Sprintf("errors: %d", v.ErrorCount))
	case *events.KeepAliveRestored:
		s.setState("connected", "")
	case *events.StreamReplaced:
		s.setState("stream_replaced", "this number was opened in another place")
	case *events.TemporaryBan:
		s.setState("temporary_ban", v.String())
	case *events.ConnectFailure:
		s.setState("connect_failure", fmt.Sprintf("%v %s", v.Reason, v.Message))
	case *events.ClientOutdated:
		s.setState("client_outdated", "whatsmeow must be updated")
	case *events.UndecryptableMessage:
		s.store.IncStatus("undecryptable")
	case *events.LoggedOut:
		// The phone removed this linked device. A new QR is needed; it is
		// made only when someone asks for it (POST .../pair).
		s.setState("logged_out", "the linked device was removed on the phone")
	}
}

func (s *Session) heartbeat() {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		s.mu.Lock()
		if !s.closed {
			if s.client != nil && s.client.IsConnected() {
				s.store.SetStatus("connected_now", "1")
			} else {
				s.store.SetStatus("connected_now", "0")
			}
			s.store.SetStatus("heartbeat", time.Now().UTC().Format(time.RFC3339))
		}
		s.mu.Unlock()
		select {
		case <-s.stop:
			return
		case <-t.C:
		}
	}
}

// start connects a logged-in number, or starts pairing for a new one.
func (s *Session) start() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.client.Store.ID == nil {
		s.startPairingLocked()
		return
	}
	s.setState("connecting", "")
	go s.connectWithRetry(s.client)
}

func (s *Session) connectWithRetry(cli *whatsmeow.Client) {
	for attempt := 0; ; attempt++ {
		err := cli.Connect()
		if err == nil || errors.Is(err, whatsmeow.ErrAlreadyConnected) {
			return
		}
		s.mu.Lock()
		if s.closed || s.client != cli {
			s.mu.Unlock()
			return
		}
		s.setState("connect_failure", err.Error())
		s.mu.Unlock()
		wait := time.Duration(min(30*(attempt+1), 300)) * time.Second
		select {
		case <-s.stop:
			return
		case <-time.After(wait):
		}
	}
}

// startPairingLocked shows a new QR code on a fresh device. Caller holds s.mu.
// It is only called when the number has no valid login (new, logged out,
// QR timed out or failed), so no working login is ever thrown away.
func (s *Session) startPairingLocked() {
	if s.pairCancel != nil {
		s.pairCancel()
		s.pairCancel = nil
	}
	old := s.client
	if old != nil && old.Store.ID != nil {
		// A login the phone already removed: drop it so a new device is made.
		if err := old.Store.Delete(context.Background()); err != nil {
			s.log.Warnf("could not delete old device: %v", err)
		}
	}
	// A whatsmeow client is not reused for a second pairing: make a new one.
	if err := s.newClient(); err != nil {
		s.setState("pair_error", err.Error())
		return
	}
	if old != nil {
		// Outside the lock: Disconnect waits for the old client's event
		// handlers, which may be waiting for s.mu.
		go old.Disconnect()
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.pairCancel = cancel
	cli := s.client
	qrChan, err := cli.GetQRChannel(ctx)
	if err != nil {
		s.setState("pair_error", err.Error())
		return
	}
	if err := cli.Connect(); err != nil {
		s.setState("pair_error", err.Error())
		return
	}
	s.setState("needs_qr", "")
	go s.watchPairing(cli, qrChan)
}

func (s *Session) watchPairing(cli *whatsmeow.Client, qrChan <-chan whatsmeow.QRChannelItem) {
	for evt := range qrChan {
		s.mu.Lock()
		if s.client != cli || s.closed {
			s.mu.Unlock()
			return
		}
		switch evt.Event {
		case whatsmeow.QRChannelEventCode:
			s.qrCode = evt.Code
			s.qrExpires = time.Now().Add(evt.Timeout)
			s.setState("needs_qr", "")
		case whatsmeow.QRChannelSuccess.Event:
			s.qrCode = ""
			s.setState("paired", "")
		case whatsmeow.QRChannelTimeout.Event:
			s.qrCode = ""
			s.setState("qr_timeout", "nobody scanned the QR code in time")
			go cli.Disconnect()
		case whatsmeow.QRChannelEventPasskeyResponse:
			s.setState("passkey_confirm", "WhatsApp asks to confirm the sign-in")
		case whatsmeow.QRChannelEventPasskeyRequest:
			s.setState("passkey_request", "WhatsApp asks for a passkey on the phone")
		case whatsmeow.QRChannelEventError:
			s.qrCode = ""
			detail := "pairing failed"
			if evt.Error != nil {
				detail = evt.Error.Error()
			}
			s.setState("pair_error", detail)
		default:
			s.qrCode = ""
			s.setState("pair_error", evt.Event)
		}
		s.mu.Unlock()
	}
}

func (s *Session) close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	close(s.stop)
	if s.pairCancel != nil {
		s.pairCancel()
	}
	cli := s.client
	s.mu.Unlock()
	if cli != nil {
		cli.Disconnect() // outside the lock, see startPairingLocked
	}
	s.mu.Lock()
	s.store.Close()
	s.container.Close()
	s.mu.Unlock()
}

// view is the JSON the API returns for a number. Call with s.mu held.
func (s *Session) view() map[string]interface{} {
	out := map[string]interface{}{
		"connection_id": s.info.ID,
		"name":          s.info.Name,
		"created_at":    s.info.CreatedAt.UTC().Format(time.RFC3339),
		"state":         s.state,
		"state_detail":  s.stateDetail,
		"store_dir":     s.dir,
		"connected":     s.client != nil && s.client.IsConnected(),
		"logged_in":     s.client != nil && s.client.IsLoggedIn(),
		"qr_available":  s.qrCode != "" && time.Now().Before(s.qrExpires),
	}
	if s.client != nil && s.client.Store.ID != nil {
		out["phone"] = s.client.Store.ID.User
		out["push_name"] = s.client.Store.PushName
	}
	if s.qrCode != "" {
		out["qr_expires_at"] = s.qrExpires.UTC().Format(time.RFC3339)
	}
	return out
}

// ---------- HTTP API (127.0.0.1 only) ----------

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func apiError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]interface{}{"success": false, "message": msg})
}

func (m *Manager) get(id string) *Session {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sessions[id]
}

func (m *Manager) routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /sessions", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		list := make([]*Session, 0, len(m.sessions))
		for _, s := range m.sessions {
			list = append(list, s)
		}
		m.mu.Unlock()
		sort.Slice(list, func(i, j int) bool { return list[i].info.CreatedAt.Before(list[j].info.CreatedAt) })
		out := make([]map[string]interface{}, 0, len(list))
		for _, s := range list {
			s.mu.Lock()
			out = append(out, s.view())
			s.mu.Unlock()
		}
		writeJSON(w, 200, out)
	})

	mux.HandleFunc("POST /sessions", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Name string `json:"name"`
		}
		json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req)
		name := strings.TrimSpace(req.Name)
		if name == "" || len([]rune(name)) > 60 {
			apiError(w, 400, "name is required (up to 60 characters)")
			return
		}
		m.mu.Lock()
		if len(m.sessions) >= 50 {
			m.mu.Unlock()
			apiError(w, 400, "too many numbers (50)")
			return
		}
		info := SessionInfo{ID: newSessionID(), Name: name, CreatedAt: time.Now().UTC()}
		for m.sessions[info.ID] != nil {
			info.ID = newSessionID()
		}
		s, err := m.openSession(info)
		if err != nil {
			m.mu.Unlock()
			apiError(w, 500, err.Error())
			return
		}
		m.sessions[info.ID] = s
		if err := m.writeRegistry(); err != nil {
			delete(m.sessions, info.ID)
			m.mu.Unlock()
			s.close()
			apiError(w, 500, "could not save sessions.json: "+err.Error())
			return
		}
		m.mu.Unlock()
		s.start()
		s.mu.Lock()
		v := s.view()
		s.mu.Unlock()
		m.log.Infof("added number %s (%s)", info.ID, info.Name)
		writeJSON(w, 201, v)
	})

	mux.HandleFunc("GET /sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		s := m.get(r.PathValue("id"))
		if s == nil {
			apiError(w, 404, "no such number")
			return
		}
		s.mu.Lock()
		v := s.view()
		s.mu.Unlock()
		writeJSON(w, 200, v)
	})

	mux.HandleFunc("GET /sessions/{id}/qr.png", func(w http.ResponseWriter, r *http.Request) {
		s := m.get(r.PathValue("id"))
		if s == nil {
			apiError(w, 404, "no such number")
			return
		}
		s.mu.Lock()
		code, exp := s.qrCode, s.qrExpires
		s.mu.Unlock()
		if code == "" || time.Now().After(exp) {
			apiError(w, 404, "no QR code right now")
			return
		}
		c, err := qr.Encode(code, qr.M)
		if err != nil {
			apiError(w, 500, err.Error())
			return
		}
		c.Scale = 8
		w.Header().Set("Content-Type", "image/png")
		w.Header().Set("Cache-Control", "no-store")
		w.Write(c.PNG())
	})

	// pair: show a new QR code (after a timeout, a logout or an error), or
	// reconnect a logged-in number that is not connected.
	mux.HandleFunc("POST /sessions/{id}/pair", func(w http.ResponseWriter, r *http.Request) {
		s := m.get(r.PathValue("id"))
		if s == nil {
			apiError(w, 404, "no such number")
			return
		}
		s.mu.Lock()
		if s.client.IsLoggedIn() && s.client.IsConnected() {
			v := s.view()
			s.mu.Unlock()
			writeJSON(w, 200, v)
			return
		}
		if s.client.Store.ID != nil && s.state != "logged_out" {
			s.setState("connecting", "")
			go s.connectWithRetry(s.client)
		} else {
			s.startPairingLocked()
		}
		v := s.view()
		s.mu.Unlock()
		writeJSON(w, 200, v)
	})

	mux.HandleFunc("POST /sessions/{id}/passkey-confirm", func(w http.ResponseWriter, r *http.Request) {
		s := m.get(r.PathValue("id"))
		if s == nil {
			apiError(w, 404, "no such number")
			return
		}
		s.mu.Lock()
		cli := s.client
		s.mu.Unlock()
		if err := cli.SendPasskeyConfirmation(r.Context()); err != nil {
			apiError(w, 400, err.Error())
			return
		}
		writeJSON(w, 200, map[string]interface{}{"success": true})
	})

	// delete: log the linked device out of WhatsApp and remove the number from
	// the manager. Its folder is kept (renamed), so chats can be restored.
	mux.HandleFunc("DELETE /sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		m.mu.Lock()
		s := m.sessions[id]
		if s == nil {
			m.mu.Unlock()
			apiError(w, 404, "no such number")
			return
		}
		delete(m.sessions, id)
		err := m.writeRegistry()
		m.mu.Unlock()
		if err != nil {
			apiError(w, 500, "could not save sessions.json: "+err.Error())
			return
		}
		s.mu.Lock()
		cli := s.client
		s.mu.Unlock()
		if cli.IsLoggedIn() {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			if err := cli.Logout(ctx); err != nil {
				s.log.Warnf("logout failed: %v", err)
			}
			cancel()
		}
		s.close()
		trash := s.dir + ".deleted-" + time.Now().UTC().Format("20060102-150405")
		if err := os.Rename(s.dir, trash); err != nil {
			m.log.Warnf("could not move %s: %v", s.dir, err)
			trash = s.dir
		}
		m.log.Infof("removed number %s; its files are in %s", id, trash)
		writeJSON(w, 200, map[string]interface{}{"success": true, "kept_files_in": trash})
	})

	mux.HandleFunc("POST /sessions/{id}/send", func(w http.ResponseWriter, r *http.Request) {
		s := m.get(r.PathValue("id"))
		if s == nil {
			apiError(w, 404, "no such number")
			return
		}
		var req SendMessageRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil ||
			req.Recipient == "" || req.Message == "" {
			apiError(w, 400, "recipient and message are required")
			return
		}
		if req.ReplyTo != "" {
			apiError(w, 400, "reply_to is not supported for extra numbers yet")
			return
		}
		// Files are not sent through the manager: only text.
		s.mu.Lock()
		cli := s.client
		s.mu.Unlock()
		ok, msg := sendWhatsAppMessage(cli, req.Recipient, req.Message, "")
		status := 200
		if !ok {
			status = 500
		}
		writeJSON(w, status, SendMessageResponse{Success: ok, Message: msg})
	})

	mux.HandleFunc("POST /sessions/{id}/download", func(w http.ResponseWriter, r *http.Request) {
		s := m.get(r.PathValue("id"))
		if s == nil {
			apiError(w, 404, "no such number")
			return
		}
		var req DownloadMediaRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil ||
			req.MessageID == "" || req.ChatJID == "" {
			apiError(w, 400, "message_id and chat_jid are required")
			return
		}
		s.mu.Lock()
		cli, store := s.client, s.store
		s.mu.Unlock()
		ok, mediaType, filename, path, err := downloadMedia(cli, store, req.MessageID, req.ChatJID)
		if !ok || err != nil {
			msg := "unknown error"
			if err != nil {
				msg = err.Error()
			}
			apiError(w, 500, "failed to download media: "+msg)
			return
		}
		writeJSON(w, 200, DownloadMediaResponse{Success: true, Message: "downloaded " + mediaType,
			Filename: filename, Path: path})
	})

	return mux
}
