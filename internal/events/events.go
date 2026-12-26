// Package events translates Sonarr and Radarr Connect webhooks into targeted
// Tdarr scans. All paths belong to remote services, not the local filesystem.
package events

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"strings"
)

type mediaFile struct {
	Path                 string `json:"path"`
	RelativePath         string `json:"relativePath"`
	PreviousPath         string `json:"previousPath"`
	PreviousRelativePath string `json:"previousRelativePath"`
}

type change struct {
	Series struct {
		Path string `json:"path"`
	} `json:"series"`
	Movie struct {
		FolderPath string `json:"folderPath"`
		Path       string `json:"path"`
		FilePath   string `json:"filePath"`
	} `json:"movie"`
	EpisodeFile         mediaFile    `json:"episodeFile"`
	MovieFile           mediaFile    `json:"movieFile"`
	EpisodeFiles        []mediaFile  `json:"episodeFiles"`
	MovieFiles          []mediaFile  `json:"movieFiles"`
	RenamedEpisodeFiles []mediaFile  `json:"renamedEpisodeFiles"`
	RenamedMovieFiles   []mediaFile  `json:"renamedMovieFiles"`
	DeletedFiles        deletedFiles `json:"deletedFiles"`
}

// Connect sends a boolean on title deletion, but a list of replaced files
// on import. Only the list identifies paths, regardless of isUpgrade.
type deletedFiles []mediaFile

func (d *deletedFiles) UnmarshalJSON(data []byte) error {
	if bytes.Equal(data, []byte("true")) || bytes.Equal(data, []byte("false")) {
		*d = nil
		return nil
	}
	return json.Unmarshal(data, (*[]mediaFile)(d))
}

var errInvalid = errors.New("invalid Connect webhook")

type Action uint8

const (
	Scan Action = iota
	Forget
)

// Changes groups exact target paths by library. A replacement can reuse a
// deleted file's path; in that case only the fresh scan is safe.
type Changes map[string]map[string]Action

// Translate returns only explicit library file paths, never titles' folders,
// download-client source paths, recycle bin paths or common import directories.
func (m *Mapper) Translate(payload []byte) (Changes, error) {
	var header struct {
		EventType string `json:"eventType"`
	}
	if json.Unmarshal(payload, &header) != nil || strings.TrimSpace(header.EventType) == "" {
		return nil, errInvalid
	}

	var episodes, movies bool
	action := Scan
	switch header.EventType {
	case "Download", "Upgrade", "Rename":
		episodes, movies = true, true
	case "SeriesDelete", "EpisodeFileDelete":
		episodes, action = true, Forget
	case "MovieDelete", "MovieFileDelete":
		movies, action = true, Forget
	default:
		// Test, Grab, and notifications unrelated to library file changes.
		return nil, nil
	}

	var e change
	if json.Unmarshal(payload, &e) != nil {
		return nil, errInvalid
	}
	// A short relative path can expand into two long absolute paths on rename.
	// Reject oversized batches as a unit, before constructing the mapped paths.
	const maxFiles = 4096
	if len(e.EpisodeFiles)+len(e.MovieFiles)+len(e.RenamedEpisodeFiles)+len(e.RenamedMovieFiles)+len(e.DeletedFiles) > maxFiles {
		return nil, errInvalid
	}
	var result Changes
	add := func(p string, op Action) {
		if p == "" {
			return
		}
		library, target := m.destination(p)
		if library == "" {
			return
		}
		if result == nil {
			result = make(Changes)
		}
		paths := result[library]
		if paths == nil {
			paths = make(map[string]Action)
			result[library] = paths
		}
		if _, exists := paths[target]; !exists || op == Scan {
			paths[target] = op
		}
	}
	files := func(base string, op Action, items ...mediaFile) {
		for _, f := range items {
			add(filePath(base, f.Path, f.RelativePath), op)
			if header.EventType == "Rename" {
				add(filePath(base, f.PreviousPath, f.PreviousRelativePath), Forget)
			}
		}
	}
	var series, movie string
	if episodes {
		series = absolute(e.Series.Path)
		files(series, action, e.EpisodeFile)
		files(series, action, e.EpisodeFiles...)
		if header.EventType == "Rename" {
			files(series, action, e.RenamedEpisodeFiles...)
		}
	}
	if movies {
		movie = absolute(cmp.Or(e.Movie.FolderPath, e.Movie.Path))
		if len(e.MovieFiles) == 0 && len(e.RenamedMovieFiles) == 0 {
			e.MovieFile.Path = cmp.Or(e.MovieFile.Path, e.Movie.FilePath)
		}
		files(movie, action, e.MovieFile)
		files(movie, action, e.MovieFiles...)
		if header.EventType == "Rename" {
			files(movie, action, e.RenamedMovieFiles...)
		}
	}
	if header.EventType != "Rename" && len(e.DeletedFiles) > 0 {
		base := cmp.Or(series, movie)
		if series != "" && movie != "" {
			base = "" // Ambiguous parent: only absolute deleted paths are usable.
		}
		files(base, Forget, e.DeletedFiles...)
	}
	return result, nil
}
