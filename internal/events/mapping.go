package events

import (
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"unicode"
)

// The Linux pathname limit includes a terminating NUL.
const maxPathBytes = 4095

// Mapping identifies the same library subtree as seen by Connect and Tdarr.
type Mapping struct {
	Source  string `json:"source"`
	Target  string `json:"target"`
	Library string `json:"library"`
}

type Mapper struct {
	roots []Mapping
}

func New(mappings []Mapping) (*Mapper, error) {
	if len(mappings) == 0 {
		return nil, errors.New("at least one library mapping is required")
	}
	roots := slices.Clone(mappings)
	for i := range roots {
		r := &roots[i]
		r.Source = absolute(r.Source)
		r.Target = absolute(r.Target)
		if r.Source == "" || r.Target == "" {
			return nil, fmt.Errorf("mapping %d requires absolute, non-root source and target directories without traversal", i+1)
		}
		if r.Library == "" || strings.TrimSpace(r.Library) != r.Library || strings.IndexFunc(r.Library, unicode.IsControl) >= 0 {
			return nil, fmt.Errorf("mapping %d has an invalid library ID", i+1)
		}
	}
	// Descending lexical order puts any descendant before its parent.
	slices.SortFunc(roots, func(a, b Mapping) int { return strings.Compare(b.Source, a.Source) })
	for i := 1; i < len(roots); i++ {
		if roots[i-1].Source == roots[i].Source {
			return nil, errors.New("duplicate mapping source directory")
		}
	}
	return &Mapper{roots: roots}, nil
}

// Reject traversal before cleaning: even a path ending inside a mapped root
// must not get there by backing out of a different root.
func absolute(p string) string {
	if len(p) > maxPathBytes || !path.IsAbs(p) || strings.ContainsRune(p, '\\') || strings.IndexFunc(p, unicode.IsControl) >= 0 {
		return ""
	}
	for part := range strings.SplitSeq(p, "/") {
		if part == ".." {
			return ""
		}
	}
	p = path.Clean(p)
	if p == "/" {
		return ""
	}
	return p
}

func filePath(base, full, relative string) string {
	// Never reinterpret an unmapped or invalid full path as a relative one.
	p := full
	if p == "" {
		if base == "" || relative == "" || path.IsAbs(relative) {
			return ""
		}
		// A single shared folder can otherwise expand a bounded request into
		// arbitrarily large paths for every relative file in a season.
		if len(base)+1+len(relative) > maxPathBytes {
			return ""
		}
		p = base + "/" + relative
	}
	if strings.HasSuffix(p, "/") || path.Base(p) == "." {
		return ""
	}
	return absolute(p)
}

func (m *Mapper) destination(p string) (library, target string) {
	for _, r := range m.roots {
		// Never ask Tdarr to scan an entire mapped root, even a nested one.
		if p == r.Source {
			break
		}
		if suffix, ok := strings.CutPrefix(p, r.Source); ok && strings.HasPrefix(suffix, "/") {
			if len(r.Target)+len(suffix) > maxPathBytes {
				break
			}
			return r.Library, r.Target + suffix
		}
	}
	return "", ""
}
