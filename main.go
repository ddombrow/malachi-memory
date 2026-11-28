package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/ddombrow/malachi-memory/memory"
)

func main() {
	dbPath := os.Getenv("MEMORY_DB_PATH")
	scope := os.Getenv("MEMORY_SCOPE")
	flag.StringVar(&dbPath, "db", dbPath, "path to Pebble database (or MEMORY_DB_PATH)")
	flag.StringVar(&scope, "scope", scope, `session scope (or MEMORY_SCOPE): "global" (the default), <kind>:<value>, or "auto" for this directory's project; with --move, the scope to move to`)
	version := flag.Bool("version", false, "print version")
	backup := flag.String("backup", "", "write a consistent copy of the database to this new directory and exit")
	export := flag.Bool("export", false, "write every memory and tombstone to stdout as a sync stream and exit")
	importFrom := flag.Bool("import", false, "merge a sync stream from stdin into the database and exit")
	move := flag.String("move", "", "move the memory with this id to --scope and exit")
	flag.Parse()
	modes := 0
	for _, on := range []bool{*backup != "", *export, *importFrom, *move != ""} {
		if on {
			modes++
		}
	}
	if modes > 1 {
		fmt.Fprintln(os.Stderr, "malachi-memory: choose one of --backup, --export, --import or --move")
		os.Exit(2)
	}
	if *version {
		fmt.Println("malachi-memory " + memory.Version)
		return
	}
	if dbPath == "" {
		fmt.Fprintln(os.Stderr, "malachi-memory: no database: pass --db <path> or set MEMORY_DB_PATH")
		os.Exit(2)
	}
	if scope == "auto" {
		dir, err := os.Getwd()
		if err == nil {
			scope, err = memory.ProjectScope(dir)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "malachi-memory: derive project scope: %v\n", err)
			os.Exit(1)
		}
	}
	var moveID memory.ID
	if *move != "" {
		var err error
		if moveID, err = memory.ParseID(*move); err != nil {
			fmt.Fprintf(os.Stderr, "malachi-memory: --move: %v\n", err)
			os.Exit(2)
		}
		if scope == "" {
			fmt.Fprintln(os.Stderr, "malachi-memory: --move needs --scope <scope> to move the memory to")
			os.Exit(2)
		}
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		fmt.Fprintf(os.Stderr, "malachi-memory: create database directory: %v\n", err)
		os.Exit(1)
	}
	db, err := memory.NewDb(dbPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "malachi-memory: open %s: %v\n", dbPath, err)
		os.Exit(1)
	}
	if *move != "" {
		from, err := db.Move(moveID, scope)
		if err != nil {
			fmt.Fprintf(os.Stderr, "malachi-memory: move #%s: %v\n", moveID, err)
			os.Exit(1)
		}
		fmt.Fprintf(os.Stderr, "malachi-memory: moved #%s from %s to %s\n", moveID, from, scope)
		return
	}
	if *export {
		if err := db.Export(os.Stdout); err != nil {
			fmt.Fprintf(os.Stderr, "malachi-memory: export: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if *importFrom {
		added, deleted, err := db.Import(os.Stdin)
		if err != nil {
			fmt.Fprintf(os.Stderr, "malachi-memory: import: %v\n", err)
			os.Exit(1)
		}
		fmt.Fprintf(os.Stderr, "malachi-memory: imported %d memories, %d deleted\n", added, deleted)
		return
	}
	if *backup != "" {
		if err := db.Backup(*backup); err != nil {
			fmt.Fprintf(os.Stderr, "malachi-memory: backup to %s: %v\n", *backup, err)
			os.Exit(1)
		}
		fmt.Fprintf(os.Stderr, "malachi-memory: backed up %s to %s\n", dbPath, *backup)
		return
	}
	if scope != "" {
		if db, err = db.InScope(scope); err != nil {
			fmt.Fprintf(os.Stderr, "malachi-memory: %v\n", err)
			os.Exit(2)
		}
	}
	if err := memory.Serve(db, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "malachi-memory: serve MCP input: %v\n", err)
		os.Exit(1)
	}
}
