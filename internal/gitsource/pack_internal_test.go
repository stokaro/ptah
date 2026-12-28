package gitsource

// White-box testing required: the public fetch path exposes neither the decoded size budget nor individual Git delta headers.

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/format/packfile"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/storage/memory"

	"ptah.run/internal/sourcecontent"
)

func TestInspectPack_ChargesInflatedBytesAcrossAttempts(t *testing.T) {
	c := qt.New(t)
	s := memory.NewStorage()
	blob := new(plumbing.MemoryObject)
	blob.SetType(plumbing.BlobObject)
	_, err := blob.Write(bytes.Repeat([]byte("a"), 4096))
	c.Assert(err, qt.IsNil)
	hash, err := s.SetEncodedObject(blob)
	c.Assert(err, qt.IsNil)
	var buf bytes.Buffer
	_, err = packfile.NewEncoder(&buf, s, false).Encode([]plumbing.Hash{hash}, 0)
	c.Assert(err, qt.IsNil)
	left := int64(4500)
	data, err := inspectPack(t.Context(), bytes.NewReader(buf.Bytes()), &left)
	c.Assert(err, qt.IsNil)
	c.Assert(data, qt.DeepEquals, buf.Bytes())
	c.Assert(left, qt.Equals, int64(404))
	_, err = inspectPack(t.Context(), bytes.NewReader(data), &left)
	c.Assert(err, qt.ErrorIs, ErrTooLarge)
}

func TestChargeDelta(t *testing.T) {
	c := qt.New(t)
	left := int64(128)
	c.Assert(chargeDelta([]byte{1, 128, 1}, &left), qt.IsNil)
	c.Assert(left, qt.Equals, int64(0))
	c.Assert(chargeDelta([]byte{1, 1}, &left), qt.ErrorIs, ErrTooLarge)
}

func TestRead_CountsDirectoriesAndHonorsCancellation(t *testing.T) {
	c := qt.New(t)
	s := memory.NewStorage()
	store := func(tree *object.Tree) plumbing.Hash {
		obj := s.NewEncodedObject()
		c.Assert(tree.Encode(obj), qt.IsNil)
		hash, err := s.SetEncodedObject(obj)
		c.Assert(err, qt.IsNil)
		return hash
	}
	empty := store(&object.Tree{})
	tree := &object.Tree{}
	for i := range sourcecontent.MaxFiles + 1 {
		tree.Entries = append(tree.Entries, object.TreeEntry{Name: fmt.Sprintf("dir%05d", i), Mode: filemode.Dir, Hash: empty})
	}
	obj := s.NewEncodedObject()
	c.Assert((&object.Commit{TreeHash: store(tree), Message: "test"}).Encode(obj), qt.IsNil)
	hash, err := s.SetEncodedObject(obj)
	c.Assert(err, qt.IsNil)
	commit, err := object.GetCommit(s, hash)
	c.Assert(err, qt.IsNil)
	_, err = read(t.Context(), s, commit, "", Directory)
	c.Assert(err, qt.ErrorIs, ErrTooLarge)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = read(ctx, s, commit, "", Directory)
	c.Assert(err, qt.ErrorIs, context.Canceled)
}
