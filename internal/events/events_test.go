package events

import (
	"reflect"
	"strings"
	"testing"
)

func TestInvalidMappings(t *testing.T) {
	for name, mappings := range map[string][]Mapping{
		"empty":                 nil,
		"missing library":       {{"/in", "/out", " "}},
		"invalid library":       {{"/in", "/out", "id\nnext"}},
		"relative source":       {{"in", "/out", "a"}},
		"relative target":       {{"/in", "out", "a"}},
		"source traversal":      {{"/a/../in", "/out", "a"}},
		"target traversal":      {{"/in", "/out/../a", "a"}},
		"mixed separators":      {{"/in", `/out\..\a`, "a"}},
		"filesystem root":       {{"/.", "/out", "a"}},
		"ambiguous after clean": {{"/in/./shows", "/out", "a"}, {"/in//shows/", "/other", "b"}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := New(mappings); err == nil {
				t.Fatal("accepted invalid mapping")
			}
		})
	}
}

func testMapper(t *testing.T) *Mapper {
	t.Helper()
	m, err := New([]Mapping{
		{Source: "/incoming/shows/", Target: "/media/shows/", Library: "tv"},
		{Source: "/incoming/movies", Target: "/media/movies", Library: "film"},
		{Source: "/incoming/shows/kids", Target: "/media/kids", Library: "kids"},
		{Source: "/alternate", Target: "/media/shows", Library: "tv"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestConnectFiles(t *testing.T) {
	m := testMapper(t)
	for _, tc := range []struct {
		name string
		body string
		want Changes
	}{
		{"episode import", `{
			"eventType":"Download","isUpgrade":false,"series":{"path":"/incoming/shows/Example"},
			"episodeFile":{"path":"/incoming/shows/Example/Part 1.mkv","relativePath":"Part 1.mkv",
				"sourcePath":"/incoming/shows/not-imported.mkv"},"episodes":[{"episodeNumber":1}]}`,
			Changes{"tv": {"/media/shows/Example/Part 1.mkv": Scan}}},
		{"Sonarr import complete", `{
			"eventType":"Download","series":{"path":"/incoming/shows/Example"},
			"sourcePath":"/incoming/shows/source","destinationPath":"/incoming/shows/Example/Season 1",
			"episodeFiles":[{"relativePath":"Season 1/One.mkv"},{"relativePath":"Season 1/Two.mkv"},
				{"path":"/alternate/Example/Season 1/One.mkv"},{"path":"/other/One.mkv"}]}`,
			Changes{"tv": {"/media/shows/Example/Season 1/One.mkv": Scan, "/media/shows/Example/Season 1/Two.mkv": Scan}}},
		{"episode upgrade replaces multiple files", `{
			"eventType":"Download","isUpgrade":true,"series":{"path":"/incoming/shows/Example"},
			"episodeFile":{"relativePath":"Combined.mkv"},"deletedFiles":[
				{"path":"/incoming/shows/Example/One.mkv","recycleBinPath":"/incoming/shows/trash/One.mkv"},
				{"relativePath":"Two.mkv"},{"relativePath":"Combined.mkv"}]}`,
			Changes{"tv": {"/media/shows/Example/Combined.mkv": Scan, "/media/shows/Example/One.mkv": Forget, "/media/shows/Example/Two.mkv": Forget}}},
		{"movie import", `{
			"eventType":"Download","isUpgrade":false,"movie":{"folderPath":"/incoming/movies/Example"},
			"movieFile":{"relativePath":"Film.mkv"}}`,
			Changes{"film": {"/media/movies/Example/Film.mkv": Scan}}},
		{"Radarr upgrade", `{
			"eventType":"Download","isUpgrade":true,"movie":{"folderPath":"/incoming/movies/Example"},
			"movieFile":{"path":"/incoming/movies/Example/New.mkv","sourcePath":"/incoming/movies/temp.mkv"},
			"deletedFiles":[{"relativePath":"Old.mkv"}]}`,
			Changes{"film": {"/media/movies/Example/New.mkv": Scan, "/media/movies/Example/Old.mkv": Forget}}},
		{"movie path variant", `{
			"eventType":"Upgrade","movie":{"path":"/incoming/movies/Example"},
			"movieFiles":[{"relativePath":"New.mkv"},{"relativePath":"Extra.mkv"}],
			"deletedFiles":[{"relativePath":"Old.mkv"}]}`,
			Changes{"film": {"/media/movies/Example/New.mkv": Scan, "/media/movies/Example/Extra.mkv": Scan, "/media/movies/Example/Old.mkv": Forget}}},
		{"episode file delete", `{
			"eventType":"EpisodeFileDelete","deleteReason":"Upgrade",
			"episodeFile":{"path":"/incoming/shows/kids/Example/Episode.mkv"}}`,
			Changes{"kids": {"/media/kids/Example/Episode.mkv": Forget}}},
		{"movie file delete", `{
			"eventType":"MovieFileDelete","movie":{"folderPath":"/incoming/movies/Example"},
			"movieFile":{"relativePath":"Movie.mkv"}}`,
			Changes{"film": {"/media/movies/Example/Movie.mkv": Forget}}},
		{"series deletion with files", `{
			"eventType":"SeriesDelete","series":{"path":"/incoming/shows/Example"},
			"episodeFiles":[{"relativePath":"One.mkv"},{"relativePath":"Two.mkv"}],"deletedFiles":true}`,
			Changes{"tv": {"/media/shows/Example/One.mkv": Forget, "/media/shows/Example/Two.mkv": Forget}}},
		{"movie deletion with file", `{
			"eventType":"MovieDelete","movie":{"folderPath":"/incoming/movies/Example",
				"filePath":"/incoming/movies/Example/Feature.mkv"},"deletedFiles":true}`,
			Changes{"film": {"/media/movies/Example/Feature.mkv": Forget}}},
		{"renamed episodes across roots", `{
			"eventType":"Rename","series":{"path":"/incoming/shows/kids/Example"},
			"renamedEpisodeFiles":[{"path":"/incoming/shows/kids/Example/Episode.mkv",
				"previousPath":"/incoming/shows/Example/Episode.mkv","previousRelativePath":"Episode.mkv"},
				{"relativePath":"New.mkv","previousRelativePath":"Old.mkv"}]}`,
			Changes{"kids": {"/media/kids/Example/Episode.mkv": Scan, "/media/kids/Example/New.mkv": Scan, "/media/kids/Example/Old.mkv": Forget},
				"tv": {"/media/shows/Example/Episode.mkv": Forget}}},
		{"renamed movie", `{
			"eventType":"Rename","movie":{"folderPath":"/incoming/movies/Example"},
			"renamedMovieFiles":[{"relativePath":"Feature.mkv","previousRelativePath":"Before.mkv"}]}`,
			Changes{"film": {"/media/movies/Example/Feature.mkv": Scan, "/media/movies/Example/Before.mkv": Forget}}},
		{"rename chain keeps each new path", `{
			"eventType":"Rename","renamedEpisodeFiles":[
				{"previousPath":"/incoming/shows/B.mkv","path":"/incoming/shows/C.mkv"},
				{"previousPath":"/incoming/shows/A.mkv","path":"/incoming/shows/B.mkv"}]}`,
			Changes{"tv": {"/media/shows/A.mkv": Forget, "/media/shows/B.mkv": Scan, "/media/shows/C.mkv": Scan}}},
		{"only safe exact paths", `{
			"eventType":"Download","series":{"path":"/incoming/shows/Example"},"episodeFiles":[
				{"path":"/incoming/shows2/Other.mkv","relativePath":"Wrong.mkv"},
				{"path":"/incoming/shows/../movies/Bad.mkv"},{"relativePath":"../Other.mkv"},
				{"relativePath":"/incoming/movies/Other.mkv"},{"relativePath":"..\\Other.mkv"},
				{"path":"/incoming/shows/Bad\u0000.mkv"},{"path":"/incoming/shows/kids"},
				{"path":"/incoming/shows//kids2/./One..mkv"}]}`,
			Changes{"tv": {"/media/shows/kids2/One..mkv": Scan}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := m.Translate([]byte(tc.body))
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Translate = %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}

func TestIgnoredEvents(t *testing.T) {
	m := testMapper(t)
	for name, body := range map[string]string{
		"Sonarr test":                      `{"eventType":"Test","series":{"path":"C:\\testpath"}}`,
		"Radarr test":                      `{"eventType":"Test","movie":{"folderPath":"C:\\testpath"}}`,
		"grab":                             `{"eventType":"Grab","movie":{"filePath":"/incoming/movies/File.mkv"}}`,
		"unknown":                          `{"eventType":"Future","episodeFile":{"path":"/incoming/shows/File.mkv"}}`,
		"series folder only":               `{"eventType":"SeriesDelete","series":{"path":"/incoming/shows/Example"},"deletedFiles":true}`,
		"movie folder only":                `{"eventType":"MovieDelete","movie":{"folderPath":"/incoming/movies/Example"},"deletedFiles":false}`,
		"no file path":                     `{"eventType":"Download","series":{"path":"/incoming/shows/Example"},"episodeFile":{"sourcePath":"/incoming/shows/Temp.mkv"}}`,
		"unmapped old and new":             `{"eventType":"Rename","movie":{"folderPath":"/incoming/movies/Example"},"renamedMovieFiles":[{"path":"/elsewhere/File.mkv","relativePath":"File.mkv","previousPath":"/elsewhere/Old.mkv","previousRelativePath":"Old.mkv"}]}`,
		"no relative base":                 `{"eventType":"MovieFileDelete","movieFile":{"relativePath":"Movie.mkv"}}`,
		"unsafe base":                      `{"eventType":"Download","series":{"path":"/other/../incoming/shows"},"episodeFile":{"relativePath":"File.mkv"}}`,
		"explicit directory":               `{"eventType":"Download","movieFile":{"path":"/incoming/movies/Example/"}}`,
		"oversize common base":             `{"eventType":"Download","series":{"path":"/incoming/shows/` + strings.Repeat("a/", 2048) + `"},"episodeFiles":[{"relativePath":"Example.mkv"}]}`,
		"explicit movie path outside root": `{"eventType":"MovieFileDelete","movie":{"folderPath":"/incoming/movies/Example","filePath":"/elsewhere/Film.mkv"},"movieFile":{"relativePath":"Film.mkv"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			got, err := m.Translate([]byte(body))
			if err != nil || len(got) != 0 {
				t.Fatalf("Translate = %v, %v; want no scans or error", got, err)
			}
		})
	}
}

func TestPathLimits(t *testing.T) {
	m := testMapper(t)
	overlong := strings.Repeat("a", 4096)
	payload := `{"eventType":"Download","episodeFiles":[
		{"path":"/incoming/shows/` + overlong + `"},
		{"path":"/alternate/` + strings.Repeat("b", 4084) + `"},
		{"path":"/incoming/shows/Good.mkv"}
	]}`
	got, err := m.Translate([]byte(payload))
	if err != nil || !reflect.DeepEqual(got, Changes{"tv": {"/media/shows/Good.mkv": Scan}}) {
		t.Fatalf("invalid paths interfered with valid scans: %v, %v", got, err)
	}

	many := `{"eventType":"Download","episodeFiles":[` + strings.Repeat(`{"relativePath":"a"},`, 4096) + `{"path":"/incoming/shows/Last.mkv"}]}`
	if scans, err := m.Translate([]byte(many)); err == nil || len(scans) > 0 {
		t.Fatalf("oversized batch partially translated: %v, %v", scans, err)
	}
}

func TestInvalidPayload(t *testing.T) {
	m := testMapper(t)
	for _, body := range []string{`null`, `{}`, `{"eventType":"Test"} {}`, `{"eventType":"Download","episodeFiles":[{"path":42}]}`} {
		if _, err := m.Translate([]byte(body)); err == nil {
			t.Errorf("accepted malformed webhook %s", body)
		}
	}
}
