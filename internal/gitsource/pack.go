package gitsource

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/format/packfile"
)

const (
	maxDecodedBytes = 128 << 20
	maxPackObjects  = 100000
)

// inspectPack retains only the transport-bounded pack. Check the inflated
// sizes before go-git builds in-memory objects. A storage callback would
// arrive after allocation, and a delta header counts its instructions alone.
func inspectPack(ctx context.Context, limited io.Reader, left *int64) ([]byte, error) {
	var raw bytes.Buffer
	scanner := packfile.NewScanner(io.TeeReader(limited, &raw))
	_, count, err := scanner.Header()
	if err != nil {
		return nil, err
	}
	if count > maxPackObjects {
		return nil, fmt.Errorf("%w: more than %d objects in a Git pack", ErrTooLarge, maxPackObjects)
	}
	for range count {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := inspectObject(ctx, scanner, left); err != nil {
			return nil, err
		}
	}
	if _, err := scanner.Checksum(); err != nil {
		return nil, err
	}
	return raw.Bytes(), ctx.Err()
}

func inspectObject(ctx context.Context, scanner *packfile.Scanner, left *int64) error {
	header, err := scanner.NextObjectHeader()
	if err != nil {
		return err
	}
	if header.Length < 0 || header.Length > *left {
		return fmt.Errorf("%w: decoded Git objects exceed %d bytes", ErrTooLarge, maxDecodedBytes)
	}
	*left -= header.Length
	prefix := objectPrefix{ctx: ctx}
	n, _, err := scanner.NextObject(&prefix)
	if err != nil {
		return err
	}
	if n != header.Length {
		return errors.New("invalid Git object length")
	}
	if header.Type == plumbing.OFSDeltaObject || header.Type == plumbing.REFDeltaObject {
		return chargeDelta(prefix.data[:prefix.n], left)
	}
	return nil
}

// The first two integers in a Git delta are the base and result sizes.
// Account for the result in addition to the instruction stream.
func chargeDelta(prefix []byte, left *int64) error {
	_, n := binary.Uvarint(prefix)
	if n <= 0 {
		return errors.New("invalid Git delta base size")
	}
	size, n := binary.Uvarint(prefix[n:])
	if n <= 0 {
		return errors.New("invalid Git delta result size")
	}
	if size > uint64(*left) { // #nosec G115 -- the remaining budget is nonnegative.
		return fmt.Errorf("%w: Git delta exceeds the remaining decoded object budget", ErrTooLarge)
	}
	*left -= int64(size) // #nosec G115 -- bounded by the remaining int64 budget above.
	return nil
}

type objectPrefix struct {
	ctx  context.Context
	data [2 * binary.MaxVarintLen64]byte
	n    int
}

func (p *objectPrefix) Write(chunk []byte) (int, error) {
	if err := p.ctx.Err(); err != nil {
		return 0, err
	}
	p.n += copy(p.data[p.n:], chunk)
	return len(chunk), nil
}
