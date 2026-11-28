package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ddombrow/malachi-memory/memory"
)

func TestBackupFlag(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "malachi-memory")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	db, err := memory.NewDb(dir + "/memory.pebble")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Call("remember", map[string]any{"text": "flag backup"}); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(bin, "--db", dir+"/memory.pebble", "--backup", dir+"/copy").CombinedOutput(); err != nil {
		t.Fatalf("backup: %v\n%s", err, out)
	}
	copyDb, err := memory.NewDb(dir + "/copy")
	if err != nil {
		t.Fatal(err)
	}
	if out, err := copyDb.Call("recall", nil); err != nil || out == "No memories found." {
		t.Fatalf("copy recall = %q, %v", out, err)
	}
}

func TestScopeAndMoveFlags(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "malachi-memory")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	path := dir + "/memory.pebble"
	serve := func(env, input string) string {
		t.Helper()
		cmd := exec.Command(bin, "--db", path)
		cmd.Env = append(os.Environ(), env)
		cmd.Stdin = strings.NewReader(input)
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("serve with %s: %v", env, err)
		}
		return string(out)
	}
	remember := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"remember","arguments":{"text":"scoped by env"}}}` + "\n"
	recall := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"recall","arguments":{}}}` + "\n"
	reply := serve("MEMORY_SCOPE=project:a", remember)
	_, rest, _ := strings.Cut(reply, "Remembered #")
	id, _, _ := strings.Cut(rest, ".")
	if out := serve("MEMORY_SCOPE=", recall); !strings.Contains(out, "No memories found.") {
		t.Fatalf("global sees project:a: %s", out)
	}
	if out := serve("MEMORY_SCOPE=project:a", recall); !strings.Contains(out, "scoped by env") {
		t.Fatalf("project:a lost its memory: %s", out)
	}
	if out, err := exec.Command(bin, "--db", path, "--move", id, "--scope", "global").CombinedOutput(); err != nil || !strings.Contains(string(out), "moved #"+id+" from project:a to global") {
		t.Fatalf("move %s: %v\n%s", id, err, out)
	}
	if out := serve("MEMORY_SCOPE=", recall); !strings.Contains(out, "scoped by env") {
		t.Fatalf("global after move: %s", out)
	}
	for _, args := range [][]string{{"--scope", "Bad Scope"}, {"--move", id}, {"--move", "nope", "--scope", "global"}, {"--move", id, "--scope", "global", "--export"}} {
		if out, err := exec.Command(bin, append([]string{"--db", path}, args...)...).CombinedOutput(); err == nil {
			t.Fatalf("%v accepted: %s", args, out)
		}
	}
}
