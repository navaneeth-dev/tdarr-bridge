package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func startBridge(t *testing.T) (string, func()) {
	t.Helper()
	cfg := mustConfig(t)
	ln, err := net.Listen("tcp", cfg.listenAddr)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- serve(ctx, ln, cfg) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-stopped:
			if err != nil {
				t.Errorf("bridge: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("bridge did not stop")
		}
	})
	t.Cleanup(stop)
	return "http://" + ln.Addr().String(), stop
}

func request(t *testing.T, method, url, body string, want int) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if method == http.MethodPost {
		req.SetBasicAuth("tdarr", webhookPassword)
		req.Header.Set("Content-Type", "application/json")
	}
	client := http.Client{Timeout: 3 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != want {
		t.Fatalf("%s %s returned %d, want %d", method, url, resp.StatusCode, want)
	}
}

func fakeTdarr(t *testing.T, key string, unavailable *atomic.Bool) <-chan []byte {
	t.Helper()
	calls := make(chan []byte, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.RequestURI() != "/prefix/api/v2/scan-files" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("unexpected Tdarr request: %s %s, type %q", r.Method, r.URL, r.Header.Get("Content-Type"))
		}
		if r.Header.Get("x-api-key") != key || (key == "" && r.Header.Values("x-api-key") != nil) || r.Header.Get("Authorization") != "" {
			t.Error("incorrect outbound credentials")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		if unavailable.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			w.WriteHeader(http.StatusOK)
		}
		select {
		case calls <- body:
		default:
			t.Error("unexpected burst of Tdarr requests")
		}
	}))
	t.Cleanup(srv.Close)
	configure(t, srv.URL+"/prefix/")
	if key != "" {
		t.Setenv("TDARR_API_KEY_FILE", credentialFile(t, key+"\n"))
	}
	return calls
}

func expectScan(t *testing.T, calls <-chan []byte, library string, paths ...string) {
	t.Helper()
	select {
	case body := <-calls:
		var payload map[string]map[string]map[string]json.RawMessage
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Fatal(err)
		}
		scan := payload["data"]["scanConfig"]
		var got []string
		if err := json.Unmarshal(scan["arrayOrPath"], &got); err != nil {
			t.Fatalf("invalid scan %s: %v", body, err)
		}
		slices.Sort(got)
		slices.Sort(paths)
		if len(scan) != 3 || string(scan["dbID"]) != `"`+library+`"` || string(scan["mode"]) != `"scanFolderWatcher"` || !slices.Equal(got, paths) {
			t.Fatalf("got %s, want %s: %v", body, library, paths)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for scan of %v", paths)
	}
}

func TestBridgeConnectEvents(t *testing.T) {
	calls := fakeTdarr(t, "example-key", new(atomic.Bool))
	base, _ := startBridge(t)
	request(t, "GET", base+"/healthz", "", 200)
	url := base + "/api/events"
	request(t, "GET", url, "", 405)
	request(t, "POST", url, `{"eventType":"Test","series":{"path":"C:\\example"}}`, 200)
	request(t, "POST", url, `{"eventType":"Grab","movie":{"folderPath":"/incoming/movies/Film"}}`, 200)
	request(t, "POST", url, `{
		"eventType":"Download","isUpgrade":true,"movie":{"folderPath":"/incoming/movies/Film"},
		"movieFile":{"path":"/incoming/movies/Film/new.mkv","sourcePath":"/incoming/movies/unwanted.mkv"},
		"deletedFiles":[{"path":"/incoming/movies/Film/old.mkv"},{"path":"/incoming/movies/Film/old.mkv"}]
	}`, 202)
	expectScan(t, calls, "movies", "/media/movies/Film/old.mkv", "/media/movies/Film/new.mkv")
	request(t, "POST", url, `{
		"eventType":"Download","series":{"path":"/incoming/tv/Show"},
		"episodeFiles":[{"path":"/incoming/tv/Show/1.mkv"},{"relativePath":"2.mkv"}]
	}`, 202)
	expectScan(t, calls, "shows", "/media/tv/Show/1.mkv", "/media/tv/Show/2.mkv")
	request(t, "POST", url, `{"eventType":"Rename","renamedEpisodeFiles":[
		{"previousPath":"/incoming/tv/Show/1.mkv","path":"/incoming/tv/Show/first.mkv"}
	]}`, 202)
	expectScan(t, calls, "shows", "/media/tv/Show/1.mkv", "/media/tv/Show/first.mkv")
}

func TestOutageAcrossRestart(t *testing.T) {
	var outage atomic.Bool
	outage.Store(true)
	calls := fakeTdarr(t, "", &outage)
	base, stop := startBridge(t)
	request(t, "POST", base+"/api/events", `{
		"eventType":"MovieFileDelete","movieFile":{"path":"/incoming/movies/Film.mkv"}
	}`, 202)
	expectScan(t, calls, "movies", "/media/movies/Film.mkv")
	stop()

	base, _ = startBridge(t)
	request(t, "GET", base+"/healthz", "", 200)
	expectScan(t, calls, "movies", "/media/movies/Film.mkv")
	outage.Store(false)
	expectScan(t, calls, "movies", "/media/movies/Film.mkv")
}

func TestTdarrTimeout(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer srv.Close()
	defer close(release)
	configure(t, srv.URL)
	client := newTdarr(mustConfig(t))
	client.client.Timeout = 100 * time.Millisecond
	err := client.scan(t.Context(), "movies", []string{"/media/movies/Title.mkv"})
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected a timeout for an unresponsive Tdarr, got %v", err)
	}
}

func TestTdarrRejectsRedirects(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v2/scan-files" {
			t.Error("followed redirect with API key")
			return
		}
		http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	configure(t, srv.URL)
	t.Setenv("TDARR_API_KEY_FILE", credentialFile(t, "example-key"))
	err := newTdarr(mustConfig(t)).scan(t.Context(), "movies", []string{"/media/movies/Title.mkv"})
	if err == nil || !strings.Contains(err.Error(), "307") {
		t.Fatalf("expected HTTP 307 failure, got %v", err)
	}
}
