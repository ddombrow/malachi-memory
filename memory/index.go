package memory

import (
	"container/heap"
	"encoding/binary"
	"fmt"
	"math"
	"strings"

	"github.com/cockroachdb/pebble"
)

// The search index is an inverted index derived from memory nodes and their
// topics. It can be deleted and rebuilt at any time; see rebuildIndex.
//
//	p/<term>\x00<id>    posting: uvarint tf, uvarint doc length, varint created, uvarint scope#
//	d/<scope#>          number of memories in a scope, if any (uint64)
//	meta/index-version  version of the tokenizer and posting format (uint64)
//
// Search counts only the memories a session can see, so BM25's document
// count and document frequencies are those of the visible scopes, and a large
// other scope does not change a session's rankings.
//
// A memory's terms are tokenize(text + " " + topics), as BM25 scores them.
// Terms are letters and digits only, so \x00 ends a term unambiguously.
// Memories are never edited, so forget re-tokenizes a memory to find its
// postings instead of storing its term list.

// indexVersion changes whenever tokenize or the posting format changes; a
// read-write open that finds another version rebuilds the index.
const indexVersion = 3

var (
	postingPrefix   = []byte("p/")
	docCountPrefix  = []byte("d/")
	indexVersionKey = []byte("meta/index-version")

	// legacyDocCountKey is index v1 and v2's single document count.
	legacyDocCountKey = []byte("meta/doc-count")
)

func docCountKey(scope uint64) []byte { return concat(docCountPrefix, uint64Bytes(scope)) }

func termPrefix(term string) []byte { return concat(postingPrefix, []byte(term), []byte{0}) }
func postingKey(term string, id ID) []byte {
	return concat(termPrefix(term), id[:])
}

// memoryTerms returns the term frequencies and document length (in terms)
// BM25 uses for a memory.
func memoryTerms(text string, topics []string) (map[string]int, int) {
	words := tokenize(text + " " + strings.Join(topics, " "))
	tf := make(map[string]int, len(words))
	for _, w := range words {
		tf[w]++
	}
	return tf, len(words)
}

// indexMemory adds a memory's postings to batch. It does not change the
// document count.
func indexMemory(batch *pebble.Batch, m memoryRecord, topics []string) error {
	tf, length := memoryTerms(m.Text, topics)
	for term, count := range tf {
		value := binary.AppendUvarint(nil, uint64(count))
		value = binary.AppendUvarint(value, uint64(length))
		value = binary.AppendVarint(value, m.Created)
		value = binary.AppendUvarint(value, m.Scope)
		if err := batch.Set(postingKey(term, m.ID), value, nil); err != nil {
			return err
		}
	}
	return nil
}

func unindexMemory(batch *pebble.Batch, m *Memory) error {
	tf, _ := memoryTerms(m.Text, m.Topics)
	for term := range tf {
		if err := batch.Delete(postingKey(term, m.ID), nil); err != nil {
			return err
		}
	}
	return nil
}

// addDocCount adjusts a scope's document count in batch by delta, deleting
// it at zero as a rebuild would leave it.
func (s *Store) addDocCount(batch *pebble.Batch, scope uint64, delta int) error {
	key := docCountKey(scope)
	n, err := s.getUint(key)
	if err != nil {
		return err
	}
	if delta < 0 && n <= uint64(-delta) {
		return batch.Delete(key, nil)
	}
	return batch.Set(key, uint64Bytes(uint64(int64(n)+int64(delta))), nil)
}

// writeIndex replaces the whole index in batch with postings for memories,
// and stamps the index and schema versions.
func writeIndex(batch *pebble.Batch, memories []Memory) error {
	for _, prefix := range [][]byte{postingPrefix, docCountPrefix} {
		if err := batch.DeleteRange(prefix, prefixEnd(prefix), nil); err != nil {
			return err
		}
	}
	if err := batch.Delete(legacyDocCountKey, nil); err != nil {
		return err
	}
	counts := map[string]uint64{}
	for _, m := range memories {
		if err := indexMemory(batch, memoryRecord{ID: m.ID, Text: m.Text, Created: m.Created, Scope: m.scope}, m.Topics); err != nil {
			return err
		}
		counts[string(docCountKey(m.scope))]++
	}
	counts[string(indexVersionKey)] = indexVersion
	counts[string(schemaVersionKey)] = schemaVersion
	for key, value := range counts {
		if err := batch.Set([]byte(key), uint64Bytes(value), nil); err != nil {
			return err
		}
	}
	return nil
}

// rebuildIndex rebuilds the index from the graph in one batch. It changes
// nothing else, so it needs no backup.
func (s *Store) rebuildIndex() error {
	memories, err := s.allMemories()
	if err != nil {
		return err
	}
	batch := s.db.NewBatch()
	defer batch.Close()
	if err = writeIndex(batch, memories); err != nil {
		return err
	}
	return batch.Commit(pebble.Sync)
}

// checkIndex rebuilds an index of another version, or reports that a
// read-write open is needed to.
func (s *Store) checkIndex(readOnly bool) error {
	v, err := s.getUint(indexVersionKey)
	if err != nil || v == indexVersion {
		return err
	}
	if readOnly {
		return errNeedsMigration
	}
	return s.rebuildIndex()
}

// posting is one memory in a term's posting list.
type posting struct {
	id      ID
	tf      int
	length  int
	created int64
	scope   uint64
}

// postings returns a term's postings in the visible scopes.
func (s *Store) postings(term string) ([]posting, error) {
	prefix := termPrefix(term)
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: prefixEnd(prefix)})
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var out []posting
	for iter.First(); iter.Valid(); iter.Next() {
		key, value := iter.Key(), iter.Value()
		if len(key) != len(prefix)+len(ID{}) {
			continue
		}
		var id ID
		copy(id[:], key[len(prefix):])
		tf, n1 := binary.Uvarint(value)
		length, n2 := binary.Uvarint(value[max(n1, 0):])
		created, n3 := binary.Varint(value[max(n1+n2, 0):])
		scope, n4 := binary.Uvarint(value[max(n1+n2+n3, 0):])
		if n1 <= 0 || n2 <= 0 || n3 <= 0 || n4 <= 0 {
			return nil, fmt.Errorf("corrupt posting %q", key)
		}
		if !s.visible(scope) {
			continue
		}
		out = append(out, posting{id, int(tf), int(length), created, scope})
	}
	return out, iter.Error()
}

// Search ranks visible memories by BM25 over their text and topics, reading
// only the posting lists of the query's terms. Scores and ordering match a
// scan of every visible memory exactly (see scanSearch in the tests): each
// memory's score sums the same terms in the same order, so even float
// rounding agrees.
func (s *Store) Search(query string, limit int) ([]Memory, error) {
	terms := tokenize(query)
	if len(terms) == 0 || limit <= 0 {
		return nil, nil
	}
	var n uint64
	for _, scope := range s.visibleScopes() {
		count, err := s.getUint(docCountKey(scope))
		if err != nil {
			return nil, err
		}
		n += count
	}
	var err error
	lists := map[string][]posting{}
	scores := map[ID]*searchHit{}
	for _, term := range terms {
		list, ok := lists[term]
		if !ok {
			if list, err = s.postings(term); err != nil {
				return nil, err
			}
			lists[term] = list
		}
		df := float64(len(list))
		idf := math.Log(1 + (float64(n)-df+0.5)/(df+0.5))
		for _, p := range list {
			h := scores[p.id]
			if h == nil {
				h = &searchHit{id: p.id, created: p.created}
				scores[p.id] = h
			}
			tf := float64(p.tf)
			h.score += idf * tf * 2.2 / (tf + 1.2*(0.25+0.75*float64(p.length)/80))
		}
	}

	// Keep the best limit hits in a min-heap whose root is the worst kept.
	top := &hitHeap{}
	for _, h := range scores {
		if h.score <= 0 {
			continue
		}
		if top.Len() < limit {
			heap.Push(top, *h)
		} else if better(*h, (*top)[0]) {
			(*top)[0] = *h
			heap.Fix(top, 0)
		}
	}
	out := make([]Memory, top.Len())
	for i := len(out) - 1; i >= 0; i-- {
		h := heap.Pop(top).(searchHit)
		m, err := s.Get(h.id)
		if err != nil {
			return nil, err
		}
		if m == nil {
			return nil, fmt.Errorf("search index is out of date: memory #%d is missing", h.id)
		}
		out[i] = *m
	}
	return out, nil
}

type searchHit struct {
	id      ID
	created int64
	score   float64
}

// better orders hits by score, then newest, then highest id.
func better(a, b searchHit) bool {
	if a.score != b.score {
		return a.score > b.score
	}
	if a.created != b.created {
		return a.created > b.created
	}
	return b.id.Less(a.id)
}

type hitHeap []searchHit

func (h hitHeap) Len() int           { return len(h) }
func (h hitHeap) Less(i, j int) bool { return better(h[j], h[i]) }
func (h hitHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *hitHeap) Push(x any)        { *h = append(*h, x.(searchHit)) }
func (h *hitHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}
