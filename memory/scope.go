package memory

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net/url"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"unicode"

	"github.com/cockroachdb/pebble"
)

// GlobalScope holds memories visible from every scope: preferences and
// conventions that apply everywhere.
const GlobalScope = "global"

const maxScopeLen = 512

// ValidateScope checks that scope is "global" or "<kind>:<value>", with kind
// lowercase letters, digits and hyphens starting with a letter, and value
// non-empty with no control characters. It returns the scope trimmed of
// surrounding space. What a kind means is up to the host; ProjectScope makes
// "project" scopes.
func ValidateScope(scope string) (string, error) {
	scope = strings.TrimSpace(scope)
	if scope == GlobalScope {
		return scope, nil
	}
	kind, value, ok := strings.Cut(scope, ":")
	if !ok || value == "" {
		return "", fmt.Errorf("scope %q is not \"global\" or <kind>:<value>", scope)
	}
	for i, r := range kind {
		if !(r >= 'a' && r <= 'z' || i > 0 && (r >= '0' && r <= '9' || r == '-')) {
			return "", fmt.Errorf("scope %q: kind must be lowercase letters, digits and hyphens, starting with a letter", scope)
		}
	}
	if kind == "" {
		return "", fmt.Errorf("scope %q has no kind", scope)
	}
	if strings.ContainsFunc(value, unicode.IsControl) {
		return "", fmt.Errorf("scope %q contains control characters", scope)
	}
	if len(scope) > maxScopeLen {
		return "", fmt.Errorf("scope is longer than %d bytes", maxScopeLen)
	}
	return scope, nil
}

// InScope returns a Db on the same database whose calls see and change only
// memories in scope and in global, and store new memories in scope.
func (d *Db) InScope(scope string) (*Db, error) {
	scope, err := ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	return &Db{path: d.path, scope: scope}, nil
}

// AllScopes returns a Db on the same database whose calls see memories in
// every scope, for a host's own views such as a memory browser; Remember
// stores in global. It is not for the model's tools, which should see only
// the session's project and global.
func (d *Db) AllScopes() *Db { return &Db{path: d.path, scope: GlobalScope, all: true} }

// Scope is the scope the Db's calls run in: where Remember stores.
func (d *Db) Scope() string { return d.scope }

// ScopeCount is a scope and how many memories it holds.
type ScopeCount struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
}

// Scopes lists every scope that holds memories, global first and the rest
// by name, whatever the Db's own scope.
func (d *Db) Scopes() ([]ScopeCount, error) {
	var out []ScopeCount
	_, err := d.View(func(s *Store) (string, error) {
		var err error
		out, err = s.Scopes()
		return "", err
	})
	return out, err
}

// Scopes lists every scope that holds memories, global first and the rest
// by name, from the search index's per-scope document counts.
func (s *Store) Scopes() ([]ScopeCount, error) {
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: docCountPrefix, UpperBound: prefixEnd(docCountPrefix)})
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var out []ScopeCount
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()[len(docCountPrefix):]
		if len(key) != 8 || len(iter.Value()) != 8 {
			return nil, fmt.Errorf("corrupt document count %q", iter.Key())
		}
		name, err := s.scopeName(binary.BigEndian.Uint64(key))
		if err != nil {
			return nil, err
		}
		out = append(out, ScopeCount{Name: name, Count: int(binary.BigEndian.Uint64(iter.Value()))})
	}
	slices.SortFunc(out, func(a, b ScopeCount) int {
		if (a.Name == GlobalScope) != (b.Name == GlobalScope) {
			if a.Name == GlobalScope {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out, iter.Error()
}

// Move puts a memory in another scope, keeping its id, text, topics and
// creation time, and returns the scope it was in. It is for the host, not
// the model: it reaches memories in every scope. The move is stamped with
// the time, so that when stores are merged the latest move wins.
func (d *Db) Move(id ID, scope string) (string, error) {
	scope, err := ValidateScope(scope)
	if err != nil {
		return "", err
	}
	return d.With(func(s *Store) (string, error) {
		m, err := s.get(id)
		if err != nil {
			return "", err
		}
		if m == nil {
			return "", fmt.Errorf("there is no memory #%s", id)
		}
		from := m.Scope
		if from != scope {
			err = s.move(m, scope, max(now().Unix(), m.moved+1))
		}
		return from, err
	})
}

// move puts m in scope, recording moved as when it happened.
func (s *Store) move(m *Memory, scope string, moved int64) error {
	batch := s.db.NewBatch()
	defer batch.Close()
	if err := s.removeMemory(batch, m); err != nil {
		return err
	}
	num, err := s.scopeNumberFor(batch, scope)
	if err != nil {
		return err
	}
	if err = s.putMemory(batch, memoryRecord{ID: m.ID, Text: m.Text, Created: m.Created, Scope: num, Moved: moved}, m.Topics); err != nil {
		return err
	}
	if err = batch.Commit(pebble.Sync); err != nil {
		return err
	}
	s.learnScope(scope, num)
	return nil
}

func scopeNameKey(name string) []byte { return concat(scopeNamePrefix, []byte(name)) }
func scopeNumKey(num uint64) []byte   { return concat(scopeNumPrefix, uint64Bytes(num)) }

// setScope makes name the session scope, looking up its number, or with
// all, makes every scope visible. A scope with no memories yet may have no
// number; it gets one when its first memory is stored.
func (s *Store) setScope(name string, all bool) error {
	s.scope, s.scopeNum, s.scopeKnown, s.all, s.allScopes = name, 0, name == GlobalScope, all, nil
	if all {
		s.allScopes = []uint64{0}
		iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: scopeNumPrefix, UpperBound: prefixEnd(scopeNumPrefix)})
		if err != nil {
			return err
		}
		defer iter.Close()
		for iter.First(); iter.Valid(); iter.Next() {
			if key := iter.Key()[len(scopeNumPrefix):]; len(key) == 8 {
				s.allScopes = append(s.allScopes, binary.BigEndian.Uint64(key))
			}
		}
		return iter.Error()
	}
	if s.scopeKnown {
		return nil
	}
	num, found, err := s.lookupScope(name)
	if err != nil {
		return err
	}
	s.scopeNum, s.scopeKnown = num, found
	return nil
}

// learnScope notes a scope number just written, so later reads in this
// Store see it.
func (s *Store) learnScope(name string, num uint64) {
	if name == s.scope {
		s.scopeNum, s.scopeKnown = num, true
	}
	if s.all && !slices.Contains(s.allScopes, num) {
		s.allScopes = append(s.allScopes, num)
	}
}

func (s *Store) lookupScope(name string) (uint64, bool, error) {
	value, closer, err := s.db.Get(scopeNameKey(name))
	if errors.Is(err, pebble.ErrNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	defer closer.Close()
	if len(value) != 8 {
		return 0, false, fmt.Errorf("corrupt scope node %q", name)
	}
	return binary.BigEndian.Uint64(value), true, nil
}

// visibleScopes are global and, once it has a number, the session scope; or
// every scope in an AllScopes session.
func (s *Store) visibleScopes() []uint64 {
	if s.all {
		return s.allScopes
	}
	if s.scopeKnown && s.scopeNum != 0 {
		return []uint64{0, s.scopeNum}
	}
	return []uint64{0}
}

func (s *Store) visible(scope uint64) bool {
	return s.all || scope == 0 || s.scopeKnown && scope == s.scopeNum
}

// scopeNumberFor returns a scope's number, adding a scope node in batch if
// it has none.
func (s *Store) scopeNumberFor(batch *pebble.Batch, name string) (uint64, error) {
	if name == GlobalScope {
		return 0, nil
	}
	if name == s.scope && s.scopeKnown {
		return s.scopeNum, nil
	}
	num, found, err := s.lookupScope(name)
	if err != nil || found {
		return num, err
	}
	if num, err = s.getUint(nextScopeKey); err != nil {
		return 0, err
	}
	num = max(num, 1)
	for key, value := range map[string][]byte{
		string(scopeNameKey(name)): uint64Bytes(num),
		string(scopeNumKey(num)):   []byte(name),
		string(nextScopeKey):       uint64Bytes(num + 1),
	} {
		if err = batch.Set([]byte(key), value, nil); err != nil {
			return 0, err
		}
	}
	return num, nil
}

// scopeName returns the name of a scope number.
func (s *Store) scopeName(num uint64) (string, error) {
	switch {
	case num == 0:
		return GlobalScope, nil
	case s.scopeKnown && num == s.scopeNum:
		return s.scope, nil
	}
	value, closer, err := s.db.Get(scopeNumKey(num))
	if errors.Is(err, pebble.ErrNotFound) {
		return "", fmt.Errorf("scope #%d has no name", num)
	}
	if err != nil {
		return "", err
	}
	defer closer.Close()
	return string(value), nil
}

// ProjectScope returns the standard scope for the project containing dir:
// "project:" and the git origin remote as lowercase host/path, so that every
// clone of a repository shares one scope; without a remote, the repository
// root's absolute path; outside a repository, dir's absolute path.
//
//	git@github.com:ddombrow/malachi.git -> project:github.com/ddombrow/malachi
func ProjectScope(dir string) (string, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	root := dir
	if out, err := git(dir, "rev-parse", "--show-toplevel"); err == nil && out != "" {
		root = out
		if remote, err := git(dir, "remote", "get-url", "origin"); err == nil {
			if value := normalizeRemote(remote, root); value != "" {
				return ValidateScope("project:" + value)
			}
		}
	}
	return ValidateScope("project:" + root)
}

func git(dir string, args ...string) (string, error) {
	out, err := exec.Command("git", append([]string{"-C", dir}, args...)...).Output()
	return strings.TrimSpace(string(out)), err
}

// normalizeRemote turns a git remote URL into host/path, lowercase, without
// scheme, user, port or ".git". A local remote becomes its absolute path,
// case kept, resolved against the repository root if relative.
func normalizeRemote(remote, root string) string {
	remote = strings.TrimSpace(remote)
	if remote == "" {
		return ""
	}
	var host, path string
	if strings.Contains(remote, "://") {
		u, err := url.Parse(remote)
		if err != nil {
			return ""
		}
		if u.Scheme == "file" {
			return localRemote(u.Path, root)
		}
		host, path = u.Hostname(), u.Path
	} else if before, after, ok := strings.Cut(remote, ":"); ok && !strings.Contains(before, "/") {
		// scp-like syntax: [user@]host:path
		host, path = before[strings.LastIndex(before, "@")+1:], after
	} else {
		return localRemote(remote, root)
	}
	path = strings.TrimSuffix(strings.Trim(path, "/"), ".git")
	if host == "" || path == "" {
		return ""
	}
	return strings.ToLower(host + "/" + path)
}

func localRemote(path, root string) string {
	if !filepath.IsAbs(path) {
		path = filepath.Join(root, path)
	}
	return strings.TrimSuffix(filepath.Clean(path), ".git")
}
