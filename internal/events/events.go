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

// Translate returns only explicit library file paths, never titles' folders,
// download-client source paths, recycle bin paths or common import directories.
func (m *Mapper) Translate(payload []byte) (map[string][]string, error) {
	var header struct {
		EventType string `json:"eventType"`
	}
	if json.Unmarshal(payload, &header) != nil || strings.TrimSpace(header.EventType) == "" {
		return nil, errInvalid
	}

	var episodes, movies bool
	switch header.EventType {
	case "Download", "Upgrade", "Rename":
		episodes, movies = true, true
	case "SeriesDelete", "EpisodeFileDelete":
		episodes = true
	case "MovieDelete", "MovieFileDelete":
		movies = true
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
	type scan struct{ library, target string }
	var result map[string][]string
	seen := make(map[scan]bool)
	add := func(p string) {
		if p == "" {
			return
		}
		library, target := m.destination(p)
		key := scan{library, target}
		if library == "" || seen[key] {
			return
		}
		seen[key] = true
		if result == nil {
			result = make(map[string][]string)
		}
		result[library] = append(result[library], target)
	}
	files := func(base string, items ...mediaFile) {
		for _, f := range items {
			add(filePath(base, f.Path, f.RelativePath))
			if header.EventType == "Rename" {
				add(filePath(base, f.PreviousPath, f.PreviousRelativePath))
			}
		}
	}
	var series, movie string
	if episodes {
		series = absolute(e.Series.Path)
		files(series, e.EpisodeFile)
		files(series, e.EpisodeFiles...)
		if header.EventType == "Rename" {
			files(series, e.RenamedEpisodeFiles...)
		}
	}
	if movies {
		movie = absolute(cmp.Or(e.Movie.FolderPath, e.Movie.Path))
		if len(e.MovieFiles) == 0 && len(e.RenamedMovieFiles) == 0 {
			e.MovieFile.Path = cmp.Or(e.MovieFile.Path, e.Movie.FilePath)
		}
		files(movie, e.MovieFile)
		files(movie, e.MovieFiles...)
		if header.EventType == "Rename" {
			files(movie, e.RenamedMovieFiles...)
		}
	}
	if header.EventType != "Rename" && len(e.DeletedFiles) > 0 {
		base := cmp.Or(series, movie)
		if series != "" && movie != "" {
			base = "" // Ambiguous parent: only absolute deleted paths are usable.
		}
		files(base, e.DeletedFiles...)
	}
	return result, nil
}
