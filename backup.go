package db

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// BackupOptions controls an online backup.
type BackupOptions struct {
	// MaxBytesPerSecond limits how fast the backup reads records, counted as
	// key plus value bytes. Zero means no limit. The limit keeps a large
	// backup from taking the disk and CPU that live reads and writes need.
	MaxBytesPerSecond int64
	// Progress, when set, is called from the copying goroutine with the
	// record bytes read so far, about once per MiB and once at the end.
	Progress func(bytesRead int64)
}

// BackupWithOptions is Backup with a read-rate limit and progress reports.
// Like Backup, it works from a snapshot, so writers continue, and it writes
// a compact copy into dir, which must not exist or must be empty. ctx
// cancels the copy, which is then removed. The copy is durable when it
// returns: its files and directories are synced.
func (db *DB) BackupWithOptions(ctx context.Context, dir string, o BackupOptions) error {
	return db.backup(ctx, dir, newCopyPacer(o))
}

// copyPacer meters the records a backup reads.
type copyPacer struct {
	rate     int64
	progress func(int64)
	started  time.Time
	read     int64
	reported int64
}

const copyPaceStep = 1 << 20

func newCopyPacer(o BackupOptions) *copyPacer {
	if o.MaxBytesPerSecond <= 0 && o.Progress == nil {
		return nil
	}
	return &copyPacer{rate: o.MaxBytesPerSecond, progress: o.Progress, started: time.Now()}
}

// add counts one record and, once per step, reports progress and waits
// until the read rate is back under the limit.
func (p *copyPacer) add(ctx context.Context, n int) error {
	if p == nil {
		return nil
	}
	p.read += int64(n)
	if p.read-p.reported < copyPaceStep {
		return nil
	}
	p.reported = p.read
	if p.progress != nil {
		p.progress(p.read)
	}
	return p.wait(ctx)
}

func (p *copyPacer) wait(ctx context.Context) error {
	if p.rate <= 0 {
		return ctx.Err()
	}
	due := time.Duration(float64(p.read) / float64(p.rate) * float64(time.Second))
	ahead := due - time.Since(p.started)
	if ahead <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(ahead)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (p *copyPacer) done() {
	if p != nil && p.progress != nil && p.read != p.reported {
		p.reported = p.read
		p.progress(p.read)
	}
}

// syncTree syncs every regular file and directory under dir, then dir's
// parent, so a finished copy and its directory entries survive a crash.
func syncTree(dir string) error {
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && !d.Type().IsRegular() {
			return nil
		}
		return syncPath(path)
	})
	if err != nil {
		return err
	}
	return syncPath(filepath.Dir(dir))
}

func syncPath(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
