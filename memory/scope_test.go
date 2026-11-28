package memory

import (
	"fmt"
	"maps"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func inScope(t *testing.T, db *Db, scope string) *Db {
	t.Helper()
	scoped, err := db.InScope(scope)
	if err != nil {
		t.Fatal(err)
	}
	return scoped
}

func mustCall(t *testing.T, db *Db, tool string, args map[string]any) string {
	t.Helper()
	out, err := db.Call(tool, args)
	if err != nil {
		t.Fatalf("%s %v in %s: %v", tool, args, db.Scope(), err)
	}
	return out
}

// rememberIn stores a memory through the tool and returns its id.
func rememberIn(t *testing.T, db *Db, args map[string]any) (ID, string) {
	t.Helper()
	out := mustCall(t, db, "remember", args)
	raw, _, _ := strings.Cut(strings.TrimPrefix(out, "Remembered #"), ".")
	raw, _, _ = strings.Cut(raw, " ")
	id, err := ParseID(raw)
	if err != nil {
		t.Fatalf("remember = %q: %v", out, err)
	}
	return id, out
}

func fixClock(t *testing.T) {
	old := now
	t.Cleanup(func() { now = old })
	clock := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC).Unix()
	now = func() time.Time { clock++; return time.Unix(clock, 0) }
}

// recallLines replaces each memory's id with its name in ids, so expected
// output can be written out.
func recallLines(t *testing.T, db *Db, args map[string]any, ids map[ID]string) string {
	t.Helper()
	out := mustCall(t, db, "recall", args)
	for id, name := range ids {
		out = strings.ReplaceAll(out, "#"+id.String(), "#"+name)
	}
	return out
}

func TestScopeVisibility(t *testing.T) {
	fixClock(t)
	global := testDB(t)
	a, b := inScope(t, global, "project:a"), inScope(t, global, "project:b")

	ids := map[ID]string{}
	add := func(db *Db, name string, args map[string]any, want string) ID {
		t.Helper()
		id, out := rememberIn(t, db, args)
		if want = strings.ReplaceAll(want, "ID", id.String()); out != want {
			t.Fatalf("remember %s = %q, want %q", name, out, want)
		}
		ids[id] = name
		return id
	}
	add(a, "A1", map[string]any{"text": "A uses Postgres", "topics": []any{"db"}}, "Remembered #ID.")
	g1 := add(a, "G1", map[string]any{"text": "Prefers short commit subjects", "topics": []any{"git"}, "global": true}, "Remembered #ID (global).")
	b1 := add(b, "B1", map[string]any{"text": "B uses SQLite", "topics": []any{"db"}}, "Remembered #ID.")
	add(global, "G2", map[string]any{"text": "Uses fish", "global": true}, "Remembered #ID.")

	for _, c := range []struct {
		db   *Db
		args map[string]any
		want string
	}{
		{a, map[string]any{}, "#G2 (2026-01-01, global) Uses fish\n#G1 (2026-01-01, global) [git] Prefers short commit subjects\n#A1 (2026-01-01) [db] A uses Postgres"},
		{b, map[string]any{}, "#G2 (2026-01-01, global) Uses fish\n#B1 (2026-01-01) [db] B uses SQLite\n#G1 (2026-01-01, global) [git] Prefers short commit subjects"},
		{global, map[string]any{}, "#G2 (2026-01-01) Uses fish\n#G1 (2026-01-01) [git] Prefers short commit subjects"},
		{global.AllScopes(), map[string]any{}, "#G2 (2026-01-01) Uses fish\n#B1 (2026-01-01, project:b) [db] B uses SQLite\n#G1 (2026-01-01) [git] Prefers short commit subjects\n#A1 (2026-01-01, project:a) [db] A uses Postgres"},
		{a, map[string]any{"query": "uses"}, "#G2 (2026-01-01, global) Uses fish\n#A1 (2026-01-01) [db] A uses Postgres"},
		{a, map[string]any{"topic": "db"}, "#A1 (2026-01-01) [db] A uses Postgres"},
		{b, map[string]any{"topic": "db"}, "#B1 (2026-01-01) [db] B uses SQLite"},
		{global, map[string]any{"topic": "db"}, "No memories found."},
		{global, map[string]any{"query": "postgres sqlite"}, "No memories found."},
		{global.AllScopes(), map[string]any{"topic": "db"}, "#B1 (2026-01-01, project:b) [db] B uses SQLite\n#A1 (2026-01-01, project:a) [db] A uses Postgres"},
		{a, map[string]any{"limit": 1}, "#G2 (2026-01-01, global) Uses fish"},
	} {
		if got := recallLines(t, c.db, c.args, ids); got != c.want {
			t.Errorf("recall %v in %s =\n%s\nwant\n%s", c.args, c.db.Scope(), got, c.want)
		}
	}
	for _, c := range []struct {
		db        *Db
		relatedTo string
		want      string
	}{
		{a, "", "db (1)\ngit (1)"},
		{global, "", "git (1)"},
		{global.AllScopes(), "", "db (2)\ngit (1)"},
		{b, "db", "db (1)"},
		{global, "db", "No topics."},
	} {
		if got := mustCall(t, c.db, "topics", map[string]any{"related_to": c.relatedTo}); got != c.want {
			t.Errorf("topics %q in %s = %q, want %q", c.relatedTo, c.db.Scope(), got, c.want)
		}
	}
	scopes, err := a.Scopes()
	if err != nil || fmt.Sprint(scopes) != "[{global 2} {project:a 1} {project:b 1}]" {
		t.Fatalf("scopes = %v, %v", scopes, err)
	}

	// Another project's memory can't be forgotten, even by its id.
	if _, err := a.Call("forget", map[string]any{"id": b1.String()}); err == nil || err.Error() != "There is no memory #"+b1.String()+"." {
		t.Fatalf("forget another scope's memory: %v", err)
	}
	if got := recallLines(t, b, map[string]any{"topic": "db"}, ids); got != "#B1 (2026-01-01) [db] B uses SQLite" {
		t.Fatalf("b lost B1: %q", got)
	}
	// A global memory can be forgotten from any project.
	mustCall(t, a, "forget", map[string]any{"id": g1.String()})
	if got := recallLines(t, b, map[string]any{}, ids); strings.Contains(got, "G1") {
		t.Fatalf("global G1 survived: %q", got)
	}
	// A scope with no memories yet sees global.
	if got := recallLines(t, inScope(t, global, "project:new"), map[string]any{}, ids); got != "#G2 (2026-01-01, global) Uses fish" {
		t.Fatalf("new scope recall = %q", got)
	}
	// An AllScopes session stores in global.
	if _, out := rememberIn(t, global.AllScopes(), map[string]any{"text": "typed in the panel"}); !strings.HasSuffix(out, ".") || strings.Contains(out, "global") {
		t.Fatalf("remember in AllScopes = %q", out)
	}
	if got := mustCall(t, global, "recall", map[string]any{"query": "panel"}); !strings.Contains(got, "typed in the panel") {
		t.Fatalf("global recall = %q", got)
	}
}

// fillScopes remembers and forgets at random across scopes, as each scope's
// own session would.
func fillScopes(t *testing.T, db *Db, scopes []string, r *rand.Rand, n int) {
	t.Helper()
	defer func(old func() time.Time) { now = old }(now)
	var ids []ID
	for i := 0; i < n; i++ {
		created := int64(1_700_000_000 + r.Intn(5)*86400)
		now = func() time.Time { return time.Unix(created, 0) }
		var topics []string
		for j := r.Intn(3); j > 0; j-- {
			topics = append(topics, indexVocab[r.Intn(len(indexVocab))])
		}
		withStore(t, inScope(t, db, scopes[r.Intn(len(scopes))]), func(s *Store) {
			remember := s.Remember
			if r.Intn(4) == 0 {
				remember = s.RememberGlobal
			}
			id, err := remember(randomWords(r, 1+r.Intn(12)), topics)
			if err != nil {
				t.Fatal(err)
			}
			ids = append(ids, id)
			if r.Intn(4) == 0 {
				if _, err := s.Forget(ids[r.Intn(len(ids))]); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// In every scope, search matches a scan of the visible memories, and recent
// and topic recall are those memories newest first; every memory is in
// exactly one scope; the index equals a rebuilt one.
func TestScopedViewsMatchScan(t *testing.T) {
	scopes := []string{GlobalScope, "project:x", "project:y", "client:z"}
	for seed := int64(1); seed <= 20; seed++ {
		r := rand.New(rand.NewSource(seed))
		db := testDB(t)
		fillScopes(t, db, scopes, r, r.Intn(80))
		var everything int
		withStore(t, db.AllScopes(), func(s *Store) {
			all, err := s.allMemories()
			if err != nil {
				t.Fatal(err)
			}
			everything = len(all)
			visible, err := s.Memories()
			if err != nil || len(visible) != everything {
				t.Fatalf("AllScopes sees %d of %d memories (%v)", len(visible), everything, err)
			}
		})
		total := 0
		for _, scope := range append(scopes, "*all") {
			session := db.AllScopes()
			if scope != "*all" {
				session = inScope(t, db, scope)
			}
			withStore(t, session, func(s *Store) {
				visible, err := s.Memories()
				if err != nil {
					t.Fatal(err)
				}
				for _, m := range visible {
					if scope != "*all" && m.Scope != scope && m.Scope != GlobalScope {
						t.Fatalf("%s sees %s from %s", scope, m.ID, m.Scope)
					}
					if m.Scope == scope {
						total++
					}
				}
				for q := 0; q < 10; q++ {
					checkMatchesScan(t, s, randomWords(r, 1+r.Intn(3)), 1+r.Intn(20))
				}
				newestFirst := func(limit int, keep func(Memory) bool) (ids []ID) {
					for i := len(visible) - 1; i >= 0 && len(ids) < limit; i-- {
						if keep(visible[i]) {
							ids = append(ids, visible[i].ID)
						}
					}
					return ids
				}
				ids := func(found []Memory, err error) (out []ID) {
					if err != nil {
						t.Fatal(err)
					}
					for _, m := range found {
						out = append(out, m.ID)
					}
					return out
				}
				if got, want := ids(s.Recent(maxLimit)), newestFirst(maxLimit, func(Memory) bool { return true }); !slices.Equal(got, want) {
					t.Fatalf("recent in %s = %v, want %v", scope, got, want)
				}
				topic := normalizeTopic(indexVocab[r.Intn(len(indexVocab))])
				if got, want := ids(s.About(topic, 5)), newestFirst(5, func(m Memory) bool { return slices.Contains(m.Topics, topic) }); !slices.Equal(got, want) {
					t.Fatalf("about %q in %s = %v, want %v", topic, scope, got, want)
				}
			})
		}
		if total != everything {
			t.Fatalf("scopes hold %d memories in all, store has %d", total, everything)
		}
		withStore(t, db, func(s *Store) {
			incremental := dumpIndex(t, s)
			if err := s.rebuildIndex(); err != nil {
				t.Fatal(err)
			}
			if rebuilt := dumpIndex(t, s); !maps.Equal(incremental, rebuilt) {
				t.Fatalf("seed %d: rebuilt index differs: %d keys incremental, %d rebuilt", seed, len(incremental), len(rebuilt))
			}
		})
	}
}

func TestMove(t *testing.T) {
	fixClock(t)
	global := testDB(t)
	a := inScope(t, global, "project:a")
	misfiled, _ := rememberIn(t, global, map[string]any{"text": "Belongs to project a really", "topics": []any{"misfiled", "db"}})
	rememberIn(t, global, map[string]any{"text": "Truly global", "topics": []any{"db"}})

	from, err := global.Move(misfiled, "project:a")
	if err != nil || from != GlobalScope {
		t.Fatalf("move = %q, %v", from, err)
	}
	if got := mustCall(t, global, "recall", map[string]any{"query": "project"}); got != "No memories found." {
		t.Fatalf("global still finds the moved memory: %q", got)
	}
	if got := mustCall(t, global, "topics", nil); got != "db (1)" {
		t.Fatalf("global topics = %q", got)
	}
	if got := recallLines(t, a, map[string]any{"topic": "misfiled"}, map[ID]string{misfiled: "M"}); got != "#M (2026-01-01) [misfiled, db] Belongs to project a really" {
		t.Fatalf("a recall = %q", got)
	}
	if got := mustCall(t, a, "topics", nil); got != "db (2)\nmisfiled (1)" {
		t.Fatalf("a topics = %q", got)
	}
	// Moving again is a no-op that reports where it is.
	if from, err = global.Move(misfiled, " project:a "); err != nil || from != "project:a" {
		t.Fatalf("second move = %q, %v", from, err)
	}
	if _, err = global.Move(ID{15: 9}, "project:a"); err == nil {
		t.Fatal("moving a missing memory succeeded")
	}
	if _, err = global.Move(misfiled, "Project:a"); err == nil {
		t.Fatal("moving to an invalid scope succeeded")
	}
	if _, err = a.Move(misfiled, GlobalScope); err != nil {
		t.Fatal(err)
	}
	withStore(t, global, func(s *Store) {
		m, _ := s.Get(misfiled)
		if m == nil || m.Scope != GlobalScope || !slices.Equal(m.Topics, []string{"misfiled", "db"}) {
			t.Fatalf("after moving back: %+v", m)
		}
		if gone, _ := s.hasTombstone(misfiled); gone {
			t.Fatal("a move left a tombstone")
		}
		incremental := dumpIndex(t, s)
		if err := s.rebuildIndex(); err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(incremental, dumpIndex(t, s)) {
			t.Fatal("index after moves differs from a rebuild")
		}
	})
}

func importString(t *testing.T, db *Db, stream string) (int, int) {
	t.Helper()
	added, deleted, err := db.Import(strings.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	return added, deleted
}

// Scopes travel by name: a store that numbers them differently still puts
// each memory in the same scope, and re-exports the same stream.
func TestSyncCarriesScopes(t *testing.T) {
	fixClock(t)
	src := testDB(t)
	rememberIn(t, inScope(t, src, "project:b"), map[string]any{"text": "first in b", "topics": []any{"x"}})
	rememberIn(t, inScope(t, src, "project:a"), map[string]any{"text": "in a"})
	rememberIn(t, src, map[string]any{"text": "global one"})
	stream := exportString(t, src)
	if !strings.Contains(stream, `"scope":"project:a"`) || strings.Contains(stream, `"scope":"global"`) || strings.Contains(stream, `"scope":1`) {
		t.Fatalf("stream = %s", stream)
	}

	dst := testDB(t)
	rememberIn(t, inScope(t, dst, "project:a"), map[string]any{"text": "dst numbers a first"})
	if added, _ := importString(t, dst, stream); added != 3 {
		t.Fatalf("added %d, want 3", added)
	}
	if got := mustCall(t, inScope(t, dst, "project:b"), "recall", map[string]any{"topic": "x"}); !strings.Contains(got, "first in b") {
		t.Fatalf("project:b in dst = %q", got)
	}
	if got := mustCall(t, inScope(t, dst, "project:a"), "recall", nil); !strings.Contains(got, "in a") || strings.Contains(got, "first in b") {
		t.Fatalf("project:a in dst = %q", got)
	}
	// Importing into a scoped Db still writes every scope.
	again := testDB(t)
	importString(t, inScope(t, again, "project:zzz"), stream)
	if got := exportString(t, again); got != stream {
		t.Fatalf("re-export differs:\n got: %s\nwant: %s", got, stream)
	}
	// A v1.0.0 stream has no scopes: everything is global.
	old := `{"memory":{"id":"01M8J7EZY86MB5WPS0T9TE1RW7","text":"from 1.0","topics":["go"],"created":1700000000}}` + "\n"
	importString(t, dst, old)
	if got := mustCall(t, dst, "recall", map[string]any{"query": "1.0"}); !strings.Contains(got, "from 1.0") {
		t.Fatalf("v1.0.0 stream not global: %q", got)
	}
	if _, _, err := dst.Import(strings.NewReader(`{"memory":{"id":"01M8J7EZY86MB5WPS0T9TE1RW8","text":"bad","created":1,"scope":"Nope"}}`)); err == nil {
		t.Fatal("imported a memory with an invalid scope")
	}
}

// Two stores that move the same memory to different scopes converge on the
// later move in either merge order, and a stale stream doesn't undo it.
func TestMergedMovesConverge(t *testing.T) {
	fixClock(t)
	base := testDB(t)
	id, _ := rememberIn(t, base, map[string]any{"text": "where does this go", "topics": []any{"t"}})
	shared := exportString(t, base)
	a, b := testDB(t), testDB(t)
	importString(t, a, shared)
	importString(t, b, shared)
	if _, err := a.Move(id, "project:a"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Move(id, "project:b"); err != nil { // later: fixClock ticks
		t.Fatal(err)
	}
	ab, ba := testDB(t), testDB(t)
	importString(t, ab, exportString(t, a))
	importString(t, ab, exportString(t, b))
	importString(t, ba, exportString(t, b))
	if added, _ := importString(t, ba, exportString(t, a)); added != 0 {
		t.Fatalf("an older move counted as a change: %d", added)
	}
	if x, y := exportString(t, ab), exportString(t, ba); x != y {
		t.Fatalf("merge orders differ:\nab: %s\nba: %s", x, y)
	}
	withStore(t, ab.AllScopes(), func(s *Store) {
		if m, _ := s.Get(id); m == nil || m.Scope != "project:b" {
			t.Fatalf("merged scope = %+v, want project:b", m)
		}
	})
	importString(t, ab, shared) // from before both moves
	withStore(t, ab.AllScopes(), func(s *Store) {
		if m, _ := s.Get(id); m == nil || m.Scope != "project:b" {
			t.Fatalf("stale stream moved it back: %+v", m)
		}
	})
	// Moves in the same second break the tie by scope name, the same way in
	// both stores.
	withStore(t, a, func(s *Store) {
		m, _ := s.get(id)
		if err := s.move(m, "project:c", 99); err != nil {
			t.Fatal(err)
		}
	})
	withStore(t, b, func(s *Store) {
		m, _ := s.get(id)
		if err := s.move(m, "project:d", 99); err != nil {
			t.Fatal(err)
		}
	})
	importString(t, a, exportString(t, b))
	importString(t, b, exportString(t, a))
	if x, y := exportString(t, a), exportString(t, b); x != y || !strings.Contains(x, "project:d") {
		t.Fatalf("tie did not converge on project:d:\na: %s\nb: %s", x, y)
	}
}

// testdata/v4.pebble was written by the v4 server (v1.0.0, commit b1555a9):
// six memories, the third forgotten. Opening it keeps every id and the
// tombstone, and puts the memories in global.
func TestMigrateV4Fixture(t *testing.T) {
	path := filepath.Join(t.TempDir(), "memory.pebble")
	if err := os.CopyFS(path, os.DirFS("testdata/v4.pebble")); err != nil {
		t.Fatal(err)
	}
	if v := rawSchemaVersion(t, path); v != "4" {
		t.Fatalf("fixture schema = %s", v)
	}
	global, err := NewDb(path)
	if err != nil {
		t.Fatal(err)
	}
	if v := rawSchemaVersion(t, path); v != fmt.Sprint(schemaVersion) {
		t.Fatalf("schema after migration = %s", v)
	}
	if backups, _ := filepath.Glob(path + ".v4-backup-*"); len(backups) != 1 {
		t.Fatalf("backups = %v", backups)
	}
	names := map[ID]string{}
	var want []ID
	for i, raw := range strings.Fields("01M8J7EZY86MB5WPS0T9TE1RW7 01M8J7EZY86MB5WPS0T9TE1RW8 01M8J7EZY86MB5WPS0T9TE1RW9 01M8J7EZY86MB5WPS0T9TE1RWA 01M8J7F0XGNC8DK8TS8QEM5RG0 01M8J7F0XGNC8DK8TS8QEM5RG1") {
		id, err := ParseID(raw)
		if err != nil {
			t.Fatal(err)
		}
		names[id] = fmt.Sprint(i + 1)
		if i != 2 {
			want = append(want, id)
		}
	}
	project := inScope(t, global, "project:x")
	if got := recallLines(t, project, map[string]any{"topic": "ci"}, names); got != "#6 (2026-11-28, global) [git, ci] Uses plain git\n#2 (2026-11-28, global) [ci/cd, ci] CI runs on GitHub Actions" {
		t.Fatalf("recall ci = %q", got)
	}
	if got := mustCall(t, global, "topics", nil); got != "ci (2)\ngo (2)\nci/cd (1)\ngit (1)\nnaming (1)\ntesting (1)" {
		t.Fatalf("topics = %q", got)
	}
	if got := recallLines(t, global, map[string]any{"query": "café straße"}, names); !strings.HasPrefix(got, "#5 ") {
		t.Fatalf("search = %q", got)
	}
	if got := liveIDs(t, global); !slices.Equal(got, want) {
		t.Fatalf("ids = %v, want %v", got, want)
	}
	withStore(t, global, func(s *Store) {
		third, _ := ParseID("01M8J7EZY86MB5WPS0T9TE1RW9")
		if gone, err := s.hasTombstone(third); err != nil || !gone {
			t.Fatalf("tombstone lost: %v, %v", gone, err)
		}
		checkMatchesScan(t, s, "tests git ci", 10)
	})
	rememberIn(t, project, map[string]any{"text": "after migration"})
	if got := mustCall(t, global, "recall", map[string]any{"query": "after migration"}); got != "No memories found." {
		t.Fatalf("global sees a project memory: %q", got)
	}
}

func TestValidateScope(t *testing.T) {
	for in, want := range map[string]string{
		"global":                                "global",
		" project:github.com/ddombrow/malachi ": "project:github.com/ddombrow/malachi",
		"client-2:Acme Corp":                    "client-2:Acme Corp",
		"project:/home/me/Code/x":               "project:/home/me/Code/x",
		"project:a:b":                           "project:a:b",
	} {
		if got, err := ValidateScope(in); err != nil || got != want {
			t.Errorf("ValidateScope(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, in := range []string{"", "Global", "project", "project:", ":x", "Project:x", "2d:x", "my_kind:x", "project:a\x00b", "project:" + strings.Repeat("x", maxScopeLen)} {
		if got, err := ValidateScope(in); err == nil {
			t.Errorf("ValidateScope(%q) = %q, want an error", in, got)
		}
	}
	if _, err := testDB(t).InScope("nope"); err == nil {
		t.Error("InScope accepted an invalid scope")
	}
}

func TestNormalizeRemote(t *testing.T) {
	for remote, want := range map[string]string{
		"git@github.com:ddombrow/malachi.git":                 "github.com/ddombrow/malachi",
		"https://github.com/ddombrow/malachi":                 "github.com/ddombrow/malachi",
		"https://user:token@GitHub.com/DDombrow/Malachi.git/": "github.com/ddombrow/malachi",
		"ssh://git@gitlab.example.com:2222/team/sub/repo.git": "gitlab.example.com/team/sub/repo",
		"github.com:ddombrow/malachi":                         "github.com/ddombrow/malachi",
		"file:///srv/git/Repo.git":                            "/srv/git/Repo",
		"/srv/git/Repo.git":                                   "/srv/git/Repo",
		"../upstream":                                         "/work/upstream",
		"":                                                    "",
	} {
		if got := normalizeRemote(remote, "/work/clone"); got != want {
			t.Errorf("normalizeRemote(%q) = %q, want %q", remote, got, want)
		}
	}
}

func TestProjectScope(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) {
		t.Helper()
		if out, err := exec.Command("git", append([]string{"-C", root}, args...)...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	sub := filepath.Join(root, "a", "b")
	if err = os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if got, err := ProjectScope(sub); err != nil || got != "project:"+sub {
		t.Fatalf("outside a repository = %q, %v", got, err)
	}
	run("init", "-q")
	if got, err := ProjectScope(sub); err != nil || got != "project:"+root {
		t.Fatalf("without a remote = %q, %v", got, err)
	}
	run("remote", "add", "origin", "git@github.com:DDombrow/malachi.git")
	if got, err := ProjectScope(sub); err != nil || got != "project:github.com/ddombrow/malachi" {
		t.Fatalf("with a remote = %q, %v", got, err)
	}
}
