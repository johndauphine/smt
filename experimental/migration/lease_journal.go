package migration

import (
	"context"
	"fmt"
	"path/filepath"
	"time"

	"github.com/google/uuid"
)

type LeaseJournal interface {
	Reserve(context.Context, string, string) (LeaseReservation, error)
}

type LeaseReservation interface {
	// Complete clears the durable marker only after verified cleanup.
	Complete(context.Context, bool) error
}

type FileLeaseJournal struct{ path string }

func NewFileLeaseJournal(path string) (*FileLeaseJournal, error) {
	root, err := openPrivateRoot(path, true)
	if err != nil {
		return nil, err
	}
	_ = root.Close()
	return &FileLeaseJournal{filepath.Clean(path)}, nil
}

type fileReservation struct{ path, name, token string }

func (j *FileLeaseJournal) Reserve(ctx context.Context, key, lease string) (LeaseReservation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !digestHex(key) || !runIDPattern.MatchString(lease) {
		return nil, fmt.Errorf("invalid durable lease identity")
	}
	root, err := openPrivateRoot(j.path, false)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	name := "slot-" + key + ".lease"
	token := lease + " " + uuid.NewString() + " " + time.Now().UTC().Format(time.RFC3339Nano) + "\n"
	if err := savePrivate(root, name, []byte(token)); err != nil {
		return nil, fmt.Errorf("lease is already reserved or quarantined")
	}
	if err := syncEvidenceDir(root, "."); err != nil {
		return nil, err
	}
	return &fileReservation{j.path, name, token}, nil
}

func (r *fileReservation) Complete(ctx context.Context, clean bool) error {
	if !clean {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := openPrivateRoot(r.path, false)
	if err != nil {
		return err
	}
	defer root.Close()
	raw, err := loadPrivate(root, r.name, 4096)
	if err != nil || string(raw) != r.token {
		return fmt.Errorf("durable lease ownership changed")
	}
	if err := root.Remove(r.name); err != nil {
		return err
	}
	if err := syncEvidenceDir(root, "."); err != nil {
		_ = savePrivate(root, r.name, []byte(r.token))
		return err
	}
	return nil
}

// Keep the public API explicit about needing an OS-backed journal when
// using the supplied native factory. A crash leaves the lease file intact.
var _ LeaseJournal = (*FileLeaseJournal)(nil)
