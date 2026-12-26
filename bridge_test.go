package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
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

type tdarrCall struct {
	endpoint string
	body     []byte
}

type receiver struct {
	calls      chan tdarrCall
	failForget atomic.Bool
	failScan   atomic.Bool
}

func fakeTdarr(t *testing.T, key string) *receiver {
	t.Helper()
	fake := &receiver{calls: make(chan tdarrCall, 8)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		endpoint := r.URL.RequestURI()
		if r.Method != "POST" || r.Header.Get("Content-Type") != "application/json" {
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
		var fail bool
		switch endpoint {
		case "/prefix/api/v2/cruddb":
			fail = fake.failForget.Load()
		case "/prefix/api/v2/scan-files":
			fail = fake.failScan.Load()
		default:
			t.Errorf("unexpected endpoint: %s", endpoint)
		}
		if fail {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			// Tdarr returns an empty HTTP 200 after removeOne.
			w.WriteHeader(http.StatusOK)
		}
		select {
		case fake.calls <- tdarrCall{endpoint, body}:
		default:
			t.Error("unexpected burst of Tdarr requests")
		}
	}))
	t.Cleanup(srv.Close)
	configure(t, srv.URL+"/prefix/")
	if key != "" {
		t.Setenv("TDARR_API_KEY_FILE", credentialFile(t, key+"\n"))
	}
	return fake
}

func (f *receiver) next(t *testing.T, endpoint string) []byte {
	t.Helper()
	select {
	case call := <-f.calls:
		if call.endpoint != "/prefix/api/v2/"+endpoint {
			t.Fatalf("got %s: %s, want %s", call.endpoint, call.body, endpoint)
		}
		return call.body
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", endpoint)
		return nil
	}
}

func (f *receiver) expectForget(t *testing.T, path string) {
	t.Helper()
	body := f.next(t, "cruddb")
	want := map[string]map[string]string{"data": {"collection": "FileJSONDB", "mode": "removeOne", "docID": path}}
	var got map[string]map[string]string
	if err := json.Unmarshal(body, &got); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %s, want removal of only %s", body, path)
	}
}

func (f *receiver) expectScan(t *testing.T, library string, paths ...string) {
	t.Helper()
	body := f.next(t, "scan-files")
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
}

func TestBridgeConnectEvents(t *testing.T) {
	fake := fakeTdarr(t, "example-key")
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
	fake.expectForget(t, "/media/movies/Film/old.mkv")
	fake.expectScan(t, "movies", "/media/movies/Film/old.mkv", "/media/movies/Film/new.mkv")
	request(t, "POST", url, `{
		"eventType":"Download","series":{"path":"/incoming/tv/Show"},
		"episodeFiles":[{"path":"/incoming/tv/Show/1.mkv"},{"relativePath":"2.mkv"}]
	}`, 202)
	fake.expectScan(t, "shows", "/media/tv/Show/1.mkv", "/media/tv/Show/2.mkv")
	request(t, "POST", url, `{"eventType":"Rename","renamedEpisodeFiles":[
		{"previousPath":"/incoming/tv/Show/3.mkv","path":"/incoming/tv/Show/third.mkv"}
	]}`, 202)
	fake.expectForget(t, "/media/tv/Show/3.mkv")
	fake.expectScan(t, "shows", "/media/tv/Show/3.mkv", "/media/tv/Show/third.mkv")
	request(t, "POST", url, `{
		"eventType":"Download","isUpgrade":true,"movieFile":{"path":"/incoming/movies/Reused.mkv"},
		"deletedFiles":[{"path":"/incoming/movies/Reused.mkv"}]
	}`, 202)
	fake.expectScan(t, "movies", "/media/movies/Reused.mkv")
}

func TestOutageAcrossRestart(t *testing.T) {
	fake := fakeTdarr(t, "")
	fake.failForget.Store(true)
	base, stop := startBridge(t)
	request(t, "POST", base+"/api/events", `{
		"eventType":"MovieFileDelete","movieFile":{"path":"/incoming/movies/Film.mkv"}
	}`, 202)
	const path = "/media/movies/Film.mkv"
	fake.expectForget(t, path)
	stop()

	// The missed cleanup must survive restart and retry until Tdarr accepts it.
	base, stop = startBridge(t)
	request(t, "GET", base+"/healthz", "", 200)
	fake.expectForget(t, path)
	fake.failScan.Store(true)
	fake.failForget.Store(false)
	fake.expectForget(t, path)
	fake.expectScan(t, "movies", path)
	stop()

	// Once removeOne succeeds, replay only the rescan, never the removal.
	fake.failScan.Store(false)
	startBridge(t)
	fake.expectScan(t, "movies", path)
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
